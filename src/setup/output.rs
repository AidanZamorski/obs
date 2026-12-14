//! Stream and sink lifecycle. Namespace factories run on a single bounded
//! background worker thread (one formatter per distinct static namespace).

use metrique_writer::{
    AnyEntrySink, BoxEntry, BoxEntrySink, Entry, EntryIoStream,
    sink::{BackgroundQueueBuilder, BackgroundQueueJoinHandle},
};
use metrique_writer_core::sink::FlushWait;
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, SyncSender, TrySendError},
    },
    task::{Context, Poll, Waker},
};

const MUX_CAPACITY: usize = 4096;

#[derive(Clone, Default)]
pub(super) struct Trace {
    #[cfg(feature = "dial9")]
    pub handle: Option<dial9::Dial9Handle>,
}

struct Notify {
    state: Mutex<(bool, Option<Waker>)>,
}

impl Notify {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((false, None)),
        })
    }

    fn signal(&self) {
        let mut guard = self.state.lock();
        guard.0 = true;
        if let Some(waker) = guard.1.take() {
            waker.wake();
        }
    }
}

struct WaitNotify(Arc<Notify>);

impl Future for WaitNotify {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut guard = self.0.state.lock();
        if guard.0 {
            Poll::Ready(())
        } else {
            guard.1 = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

enum MuxMsg {
    Entry(Option<&'static str>, BoxEntry),
    Flush(Arc<Notify>),
}

/// Single bounded background thread multiplexing all static namespaces.
struct MuxSender {
    tx: Mutex<Option<SyncSender<MuxMsg>>>,
}

impl MuxSender {
    fn send(&self, namespace: Option<&'static str>, entry: BoxEntry) {
        let guard = self.tx.lock();
        if let Some(tx) = guard.as_ref()
            && let Err(TrySendError::Full(_)) = tx.try_send(MuxMsg::Entry(namespace, entry))
        {
            tracing::warn!("obs metrics queue full; dropping entry");
        }
    }

    fn flush_async(&self) -> FlushWait {
        let notify = Notify::new();
        let sent = {
            let guard = self.tx.lock();
            guard
                .as_ref()
                .is_some_and(|tx| tx.send(MuxMsg::Flush(notify.clone())).is_ok())
        };
        if sent {
            FlushWait::from_future(WaitNotify(notify))
        } else {
            FlushWait::ready()
        }
    }

    fn close(&self) {
        self.tx.lock().take();
    }
}

struct DefaultMuxSink(Arc<MuxSender>);

impl AnyEntrySink for DefaultMuxSink {
    fn append_any(&self, entry: impl Entry + Send + 'static) {
        self.0.send(None, BoxEntry::new(entry));
    }

    fn flush_async(&self) -> FlushWait {
        self.0.flush_async()
    }
}

struct MuxQueue {
    sender: Arc<MuxSender>,
    worker: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl MuxQueue {
    fn start<S: EntryIoStream + Send + 'static>(
        default_ns: &'static str,
        factory: Box<dyn Fn(&'static str) -> S + Send>,
        trace: &Trace,
    ) -> Self {
        let (tx, rx) = mpsc::sync_channel::<MuxMsg>(MUX_CAPACITY);
        let trace = trace.clone();
        let worker = std::thread::spawn(move || {
            let mut default = wrap_stream(factory(default_ns), &trace);
            let mut extra: HashMap<&'static str, BoxedStream> = HashMap::new();
            while let Ok(msg) = rx.recv() {
                match msg {
                    MuxMsg::Entry(ns, entry) => {
                        let stream = match ns {
                            None => &mut default,
                            Some(ns) if ns == default_ns => &mut default,
                            Some(ns) => extra
                                .entry(ns)
                                .or_insert_with(|| wrap_stream(factory(ns), &trace)),
                        };
                        if let Err(err) = stream.write_entry(&entry) {
                            tracing::warn!(%err, "metrics stream write failed");
                        }
                    }
                    MuxMsg::Flush(notify) => {
                        let _ = default.flush_stream();
                        for stream in extra.values_mut() {
                            let _ = stream.flush_stream();
                        }
                        notify.signal();
                    }
                }
            }
            let _ = default.flush_stream();
            for stream in extra.values_mut() {
                let _ = stream.flush_stream();
            }
        });
        Self {
            sender: Arc::new(MuxSender {
                tx: Mutex::new(Some(tx)),
            }),
            worker: Mutex::new(Some(worker)),
        }
    }

    fn shutdown(&self) {
        self.sender.close();
        if let Some(worker) = self.worker.lock().take()
            && worker.join().is_err()
        {
            tracing::error!("obs metrics worker panicked");
        }
    }
}

trait DynStream: Send {
    fn write_entry(&mut self, entry: &BoxEntry) -> Result<(), metrique_writer::IoStreamError>;
    fn flush_stream(&mut self) -> std::io::Result<()>;
}

struct TypedStream<S>(S);

impl<S: EntryIoStream + Send> DynStream for TypedStream<S> {
    fn write_entry(&mut self, entry: &BoxEntry) -> Result<(), metrique_writer::IoStreamError> {
        self.0.next(entry)
    }
    fn flush_stream(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

type BoxedStream = Box<dyn DynStream>;

fn wrap_stream<S: EntryIoStream + Send + 'static>(stream: S, _trace: &Trace) -> BoxedStream {
    #[cfg(feature = "dial9")]
    if let Some(handle) = &_trace.handle {
        return Box::new(TypedStream(dial9_metrique::Dial9Stream::tee(
            handle,
            Materialize(stream),
        )));
    }
    Box::new(TypedStream(stream))
}

struct FixedDestination {
    sink: BoxEntrySink,
    worker: Mutex<Option<BackgroundQueueJoinHandle>>,
}

impl FixedDestination {
    fn stream(stream: impl EntryIoStream + Send + 'static, _trace: &Trace) -> Self {
        #[cfg(feature = "dial9")]
        if let Some(handle) = &_trace.handle {
            return Self::queued(dial9_metrique::Dial9Stream::tee(
                handle,
                Materialize(stream),
            ));
        }
        Self::queued(stream)
    }

    fn queued(stream: impl EntryIoStream + Send + 'static) -> Self {
        let (sink, worker) = BackgroundQueueBuilder::new().build_boxed(stream);
        Self {
            sink,
            worker: Mutex::new(Some(worker)),
        }
    }

    fn shutdown(&self) {
        let worker = self.worker.lock().take();
        if let Some(worker) = worker {
            worker.shut_down();
        } else {
            futures_executor::block_on(AnyEntrySink::flush_async(&self.sink));
        }
    }
}

#[cfg(feature = "dial9")]
struct Materialize<S>(S);

#[cfg(feature = "dial9")]
impl<S: EntryIoStream> EntryIoStream for Materialize<S> {
    fn next(
        &mut self,
        entry: &impl metrique_writer::Entry,
    ) -> Result<(), metrique_writer::IoStreamError> {
        self.0
            .next(&crate::metrics::sink_impl::Enriched::<_, true> {
                entry,
                fields: Default::default(),
            })
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

enum Config {
    Stream(Box<dyn FnOnce(&Trace) -> FixedDestination + Send>),
    Boxed {
        sink: BoxEntrySink,
        ignore_namespace_checks: bool,
    },
    Mux(Box<dyn FnOnce(&Trace) -> MuxQueue + Send>),
}

/// Configure a namespace-aware stream factory (running on a single bounded background
/// worker thread). A single existing stream or boxed sink may also be passed directly to
/// [`super::Builder::metrics_sink`] when all records share one namespace.
///
/// EMF fixes its namespace at formatter construction. Use [`Self::by_namespace`],
/// [`Self::emf_stdout`], or [`Self::emf_stdout_with_dimensions`] whenever routes or
/// [`crate::ObsSink::namespace`] emit into distinct namespaces.
///
/// ```no_run
/// # #[cfg(feature = "emf")] {
/// use obs::setup::{Builder, MetricsSinkConfig};
/// let guard = Builder::new("Catalog")
///     .metrics_sink(MetricsSinkConfig::emf_stdout("Catalog"))
///     .install()?;
/// # }
/// # Ok::<(), obs::setup::SetupError>(())
/// ```
pub struct MetricsSinkConfig(Config);

impl MetricsSinkConfig {
    /// Construct a namespace-multiplexed sink driven by a single background worker thread.
    /// The default namespace stream is created on startup and additional static namespaces
    /// are initialized lazily on first use.
    pub fn by_namespace<S: EntryIoStream + Send + 'static>(
        default_namespace: &'static str,
        factory: impl Fn(&'static str) -> S + Send + 'static,
    ) -> Self {
        Self(Config::Mux(Box::new(move |trace| {
            MuxQueue::start(default_namespace, Box::new(factory), trace)
        })))
    }

    /// Write validated CloudWatch EMF to stdout with empty default dimensions (`vec![vec![]]`).
    #[cfg(feature = "emf")]
    pub fn emf_stdout(default_namespace: &'static str) -> Self {
        Self::emf_stdout_with_dimensions(default_namespace, vec![vec![]])
    }

    /// Write validated CloudWatch EMF to stdout with explicit default dimension sets.
    #[cfg(feature = "emf")]
    pub fn emf_stdout_with_dimensions(
        default_namespace: &'static str,
        default_dimensions: Vec<Vec<String>>,
    ) -> Self {
        use metrique_writer::FormatExt;
        Self::by_namespace(default_namespace, move |ns| {
            metrique::emf::Emf::all_validations(ns.into(), default_dimensions.clone())
                .output_to(std::io::stdout())
        })
    }

    pub(super) fn supports_namespaces(&self) -> bool {
        matches!(
            self.0,
            Config::Mux(_)
                | Config::Boxed {
                    ignore_namespace_checks: true,
                    ..
                }
        )
    }
}

/// Conversion accepted by [`super::Builder::metrics_sink`]. The marker is
/// inferred to distinguish streams, erased sinks and configuration objects.
pub trait IntoMetricsSink<K> {
    /// Turn the destination into startup configuration.
    fn into_metrics_sink(self) -> MetricsSinkConfig;
}

#[doc(hidden)]
pub struct StreamKind;
impl<S: EntryIoStream + Send + 'static> IntoMetricsSink<StreamKind> for S {
    fn into_metrics_sink(self) -> MetricsSinkConfig {
        MetricsSinkConfig(Config::Stream(Box::new(move |trace| {
            FixedDestination::stream(self, trace)
        })))
    }
}

impl IntoMetricsSink<Self> for BoxEntrySink {
    fn into_metrics_sink(self) -> MetricsSinkConfig {
        MetricsSinkConfig(Config::Boxed {
            sink: self,
            ignore_namespace_checks: false,
        })
    }
}

impl IntoMetricsSink<Self> for MetricsSinkConfig {
    fn into_metrics_sink(self) -> MetricsSinkConfig {
        self
    }
}

#[cfg(feature = "testing")]
impl IntoMetricsSink<Self> for metrique_writer::test_util::TestEntrySink {
    fn into_metrics_sink(self) -> MetricsSinkConfig {
        MetricsSinkConfig(Config::Boxed {
            sink: self.sink,
            ignore_namespace_checks: true,
        })
    }
}

enum Backend {
    Fixed(FixedDestination),
    Mux(MuxQueue),
}

pub(crate) struct Output {
    backend: Backend,
    warned_namespace: AtomicBool,
    #[cfg(feature = "dial9")]
    pub(crate) boxed_trace: Option<Mutex<dial9_metrique::Dial9Stream>>,
}

impl Output {
    pub(super) fn new(config: MetricsSinkConfig, trace: Trace) -> Self {
        #[cfg(feature = "dial9")]
        let boxed_trace = if matches!(config.0, Config::Boxed { .. }) {
            trace
                .handle
                .as_ref()
                .map(|h| Mutex::new(dial9_metrique::Dial9Stream::new(h)))
        } else {
            None
        };
        let suppress_namespace_warn = matches!(
            config.0,
            Config::Boxed {
                ignore_namespace_checks: true,
                ..
            }
        );
        let backend = match config.0 {
            Config::Stream(build) => Backend::Fixed(build(&trace)),
            Config::Boxed { sink, .. } => Backend::Fixed(FixedDestination {
                sink,
                worker: Mutex::new(None),
            }),
            Config::Mux(build) => Backend::Mux(build(&trace)),
        };
        Self {
            backend,
            warned_namespace: AtomicBool::new(suppress_namespace_warn),
            #[cfg(feature = "dial9")]
            boxed_trace,
        }
    }

    pub(crate) fn default_sink(&self) -> BoxEntrySink {
        match &self.backend {
            Backend::Fixed(dest) => dest.sink.clone(),
            Backend::Mux(mux) => BoxEntrySink::new(DefaultMuxSink(mux.sender.clone())),
        }
    }

    pub(crate) fn send(&self, namespace: Option<&'static str>, entry: impl Entry + Send + 'static) {
        match &self.backend {
            Backend::Mux(mux) => mux.sender.send(namespace, BoxEntry::new(entry)),
            Backend::Fixed(dest) => {
                if let Some(ns) = namespace
                    && !self.warned_namespace.swap(true, Ordering::Relaxed)
                {
                    tracing::warn!(
                        requested_namespace = ns,
                        "obs::sink().namespace(...) ignored because a single fixed metrics stream was configured; use MetricsSinkConfig::by_namespace or emf_stdout"
                    );
                }
                dest.sink.append_any(entry);
            }
        }
    }

    pub(crate) fn flush_async(&self) -> FlushWait {
        match &self.backend {
            Backend::Mux(mux) => mux.sender.flush_async(),
            Backend::Fixed(dest) => AnyEntrySink::flush_async(&dest.sink),
        }
    }

    pub(super) fn shutdown(&self) {
        match &self.backend {
            Backend::Mux(mux) => mux.shutdown(),
            Backend::Fixed(dest) => dest.shutdown(),
        }
    }
}
