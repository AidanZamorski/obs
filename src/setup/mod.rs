//! Process-wide startup wiring for `obs`, `tracing`, `metrique`, and `dial9`.
//!
//! ## Design Rule: Schema in Code, Composable Routing at Startup
//!
//! - **Wide-event schemas** live in handler code (`#[metrics]` structs + `.append_on_drop(obs::sink())`
//!   + `.catch_into(&req.slot)`), where Rust checks every type and field.
//! - **Process setup** sets host base keys ([`Builder::base_local`]), the reserved prefix
//!   ([`Builder::prefix`]), a vendor-neutral `metrique` sink ([`Builder::metrics_sink`]),
//!   composable process [`route`] handlers, and optional `dial9` / `metrics-rs` hooks.
//! - **Routes freeze at [`Builder::install`]** so [`crate::emit`] stays O(1) and lock-free.
//!   Keep the returned [`RuntimeGuard`] alive through graceful shutdown to drain aggregates,
//!   output queues, and any owned `dial9::Recorder`.
//!
//! ## Enabling `dial9` (Two-Step Setup)
//!
//! Tokio scheduler hooks must attach *before* the Tokio runtime starts:
//! 1. Enable `--cfg tokio_unstable` and `-C force-frame-pointers=yes` in `.cargo/config.toml`.
//! 2. Start your binary with `#[dial9::main]` (or `Dial9HandleTokioExt::attach_tokio_runtime`),
//!    then call `.dial9_current()` (or `.dial9_recorder(recorder)` for owned shutdown).
//!
//! ```no_run
//! use obs::setup::{Builder, TracingJsonConfig};
//! let guard = Builder::new("Store")
//!     .prefix("acme")
//!     .base_local("component", "api")
//!     .tracing_json(TracingJsonConfig::default())
//!     .install()?;
//! # Ok::<(), obs::setup::SetupError>(())
//! ```

mod logs;
mod output;
pub mod route;
pub(crate) use logs::JsonFields;
pub use logs::{TracingJsonConfig, TracingLayer, tracing_layer};
pub use output::{IntoMetricsSink, MetricsSinkConfig};

use metrique::{ServiceMetrics, writer::AttachGlobalEntrySink};
use metrique_writer::sink::AttachHandle;
use parking_lot::Mutex;
use rustc_hash::{FxHashMap, FxHashSet};
use std::{
    any::TypeId,
    fmt::{self, Display},
    sync::{Arc, OnceLock, mpsc},
    time::{Duration, Instant},
};
use tracing_subscriber::prelude::*;

use crate::{ObsSink, ctx::Fields, metrics::Listener, wire::WirePrefix};
use output::{Output, Trace};

/// Invalid configuration or a conflicting process-wide registration.
#[derive(Debug, Clone)]
pub struct SetupError(pub String);

impl Display for SetupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for SetupError {}

pub(crate) static PROCESS: OnceLock<Runtime> = OnceLock::new();
static INSTALL: Mutex<()> = Mutex::new(());

type Flush = Box<dyn Fn(&ObsSink) + Send + Sync>;
pub(crate) struct Timer {
    interval: Duration,
    flush: Flush,
}

pub(crate) struct Runtime {
    pub service: &'static str,
    pub base: Arc<Fields>,
    pub prefix: WirePrefix,
    pub routes: FxHashMap<TypeId, Vec<Listener>>,
    pub ignored: FxHashSet<TypeId>,
    pub output: Option<Output>,
    #[cfg(feature = "testing")]
    pub capture: Option<crate::testing::Capture>,
    #[cfg(feature = "dial9")]
    pub dial9: Option<dial9::Dial9TokioHandle>,
    #[cfg(feature = "dial9")]
    pub recording: Option<dial9::Dial9Handle>,
}

/// Startup configuration. All interest checks use an immutable table after
/// installation. Use a separate `testing::TestHarness` for scoped test routes.
#[must_use]
pub struct Builder {
    pub(crate) runtime: Runtime,
    config: Option<MetricsSinkConfig>,
    logging: Option<TracingJsonConfig>,
    trace: Trace,
    pub(crate) timers: Vec<Timer>,
    route_namespaces: Vec<&'static str>,
    error: Option<SetupError>,
    #[cfg(feature = "metrics-rs")]
    bridge: bool,
    #[cfg(feature = "dial9")]
    recorder: Option<dial9::Recorder>,
}

impl Builder {
    /// Start configuration for a named service.
    pub fn new(service_name: &'static str) -> Self {
        Self {
            runtime: Runtime {
                service: service_name,
                base: Arc::default(),
                prefix: WirePrefix::new("obs"),
                routes: FxHashMap::default(),
                ignored: FxHashSet::default(),
                output: None,
                #[cfg(feature = "testing")]
                capture: None,
                #[cfg(feature = "dial9")]
                dial9: None,
                #[cfg(feature = "dial9")]
                recording: None,
            },
            error: service_name
                .is_empty()
                .then(|| SetupError("empty service name".into())),
            config: None,
            logging: None,
            timers: vec![],
            route_namespaces: vec![],
            trace: Trace::default(),
            #[cfg(feature = "metrics-rs")]
            bridge: false,
            #[cfg(feature = "dial9")]
            recorder: None,
        }
    }

    /// Add a host property visible to every request, including fresh contexts.
    pub fn base_local(mut self, key: &'static str, value: impl Display) -> Self {
        Arc::make_mut(&mut self.runtime.base).insert(key.to_owned(), value.to_string());
        self
    }

    /// Set the canonical prefix for propagated properties and all wire helpers.
    /// Accepted bytes are ASCII letters, digits, underscore, dot and hyphen.
    pub fn prefix(mut self, prefix: &'static str) -> Self {
        self.runtime.prefix = WirePrefix::new(prefix);
        self
    }

    /// Register a listener. Repeated calls tee observations in registration order.
    pub fn route<T: 'static>(mut self, handler: impl route::RouteHandler<T>) -> Self {
        if let Err(e) = handler.validate() {
            self.error.get_or_insert(e);
        }
        if let Some(ns) = handler.namespace() {
            self.route_namespaces.push(ns);
        }
        let rate = handler.sample_rate();
        let handler = Arc::new(handler);
        if let Some(interval) = handler.flush_interval() {
            if interval.is_zero() || Instant::now().checked_add(interval).is_none() {
                self.error
                    .get_or_insert_with(|| SetupError("invalid aggregate flush interval".into()));
            }
            let handler = handler.clone();
            self.timers.push(Timer {
                interval,
                flush: Box::new(move |sink| handler.flush(sink)),
            });
        }
        let mut listener = Listener::new(move |item: &T, ctx| handler.handle(item, ctx));
        listener.rate = rate;
        self.runtime
            .routes
            .entry(TypeId::of::<T>())
            .or_default()
            .push(listener);
        self
    }

    /// Acknowledge a type without creating interest or invoking its builder.
    pub fn ignore<T: 'static>(mut self) -> Self {
        self.runtime.ignored.insert(TypeId::of::<T>());
        self
    }

    /// Install the process-wide metrics 0.24 recorder. Counter deltas, current
    /// gauges and histogram samples flow through [`crate::emit`].
    #[cfg(feature = "metrics-rs")]
    pub fn bridge_metrics_rs(mut self) -> Self {
        self.bridge = true;
        self
    }

    /// Install the JSON tracing subscriber. For a custom stack use [`tracing_layer`].
    pub fn tracing_json(mut self, cfg: TracingJsonConfig) -> Self {
        self.logging = Some(cfg);
        self
    }

    /// Attach an `EntryIoStream`, `BoxEntrySink`, or [`MetricsSinkConfig`].
    /// A single stream keeps its own formatter settings. Use the namespace
    /// factory for per-route EMF namespaces. Also attaches `ServiceMetrics`.
    pub fn metrics_sink<K>(mut self, sink: impl IntoMetricsSink<K>) -> Self {
        self.config = Some(sink.into_metrics_sink());
        self
    }

    /// Resolve both dial9 handles on the runtime thread. Without an active
    /// recorder this falls back to ordinary Tokio and metrique output.
    #[cfg(feature = "dial9")]
    pub fn dial9_current(self) -> Self {
        self.dial9(dial9::Dial9TokioHandle::current())
    }

    /// Use the specified spawn handle. The recording handle is separate and
    /// comes from `Dial9Handle::current()` unless [`Self::dial9_recorder`] is used.
    /// The owner of an external recorder must shut it down after this guard.
    #[cfg(feature = "dial9")]
    pub fn dial9(mut self, handle: dial9::Dial9TokioHandle) -> Self {
        self.runtime.dial9 = Some(handle);
        let recording = dial9::Dial9Handle::current();
        if self.recorder.is_none() && recording.is_connected() {
            self.trace.handle = Some(recording);
        }
        self
    }

    /// Transfer recorder ownership so [`RuntimeGuard`] can seal the trace after
    /// draining metrics. The current Tokio handle is used unless explicitly set.
    #[cfg(feature = "dial9")]
    pub fn dial9_recorder(mut self, recorder: dial9::Recorder) -> Self {
        self.trace.handle = Some(recorder.handle().clone());
        self.runtime
            .dial9
            .get_or_insert_with(dial9::Dial9TokioHandle::current);
        self.recorder = Some(recorder);
        self
    }

    pub(crate) fn validate(&self) -> Result<(), SetupError> {
        let p = self.runtime.prefix.as_str();
        if p.is_empty()
            || !p
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
        {
            return Err(SetupError(format!("invalid wire prefix {p:?}")));
        }
        if let Some(e) = &self.error {
            return Err(e.clone());
        }
        if let Some(cfg) = &self.config
            && !cfg.supports_namespaces()
            && let Some(&ns) = self
                .route_namespaces
                .iter()
                .find(|&&ns| ns != self.runtime.service)
        {
            return Err(SetupError(format!(
                "route namespace {ns:?} requires MetricsSinkConfig::by_namespace or emf_stdout"
            )));
        }
        if let Some(logging) = &self.logging {
            let _ = logging.build_filter()?;
        }
        Ok(())
    }

    /// Validate configuration and install the process globals once. A guard
    /// flushes outputs on drop. Globals cannot be reinstalled after shutdown.
    pub fn install(mut self) -> Result<RuntimeGuard, SetupError> {
        self.validate()?;
        let _lock = INSTALL.lock();
        if PROCESS.get().is_some() {
            return Err(SetupError("obs already installed".into()));
        }
        #[cfg(feature = "dial9")]
        {
            self.runtime.recording = self.trace.handle.clone();
            if self.trace.handle.is_some() && self.config.is_none() {
                self.config =
                    Some(metrique_writer::stream::NullEntryIoStream::default().into_metrics_sink());
            }
        }
        if self.config.is_some() && ServiceMetrics::is_attached() {
            return Err(SetupError("ServiceMetrics already attached".into()));
        }
        self.runtime.output = self.config.map(|cfg| Output::new(cfg, self.trace));
        if let Some(cfg) = self.logging.clone() {
            let filter = cfg.build_filter()?;
            let subscriber = tracing_subscriber::registry()
                .with(filter)
                .with(TracingLayer::new(cfg));
            tracing::subscriber::set_global_default(subscriber)
                .map_err(|e| SetupError(e.to_string()))?;
        }
        #[cfg(feature = "dial9")]
        if self.runtime.recording.is_some() && self.logging.is_none() {
            // An existing custom subscriber owns its layer stack. It can opt
            // in by adding tracing_layer() itself.
            let _ = tracing::subscriber::set_global_default(
                tracing_subscriber::registry().with(TracingLayer::spans_only()),
            );
        }
        #[cfg(feature = "metrics-rs")]
        if self.bridge {
            crate::metrics::bridge::install()?;
        }
        let attachment = self
            .runtime
            .output
            .as_ref()
            .map(|out| ServiceMetrics::attach((out.default_sink(), ())));
        PROCESS
            .set(self.runtime)
            .map_err(|_| SetupError("obs already installed".into()))?;
        Ok(RuntimeGuard {
            timers: Timers::start(self.timers, crate::ctx::State::default()),
            attachment,
            #[cfg(feature = "dial9")]
            recorder: self.recorder,
        })
    }
}

pub(crate) struct Timers {
    stop: mpsc::Sender<()>,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl Timers {
    pub(crate) fn start(timers: Vec<Timer>, state: crate::ctx::State) -> Option<Self> {
        if timers.is_empty() {
            return None;
        }
        let (stop, rx) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            // The timer has its own context. Capture dial9 timestamps on
            // this worker at flush time, never on the installing task.
            let _restore = crate::ctx::enter(state);
            let mut schedule: Vec<_> = timers
                .into_iter()
                .map(|t| (Instant::now() + t.interval, t))
                .collect();
            loop {
                let next = schedule
                    .iter()
                    .map(|(deadline, _)| *deadline)
                    .min()
                    .unwrap();
                let stopping = !matches!(
                    rx.recv_timeout(next.saturating_duration_since(Instant::now())),
                    Err(mpsc::RecvTimeoutError::Timeout)
                );
                for (deadline, timer) in &mut schedule {
                    if stopping || Instant::now() >= *deadline {
                        (timer.flush)(&crate::sink());
                        *deadline = Instant::now() + timer.interval;
                    }
                }
                if stopping {
                    break;
                }
            }
        });
        Some(Self {
            stop,
            worker: Some(worker),
        })
    }
}

impl Drop for Timers {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if self.worker.take().is_some_and(|w| w.join().is_err()) {
            tracing::error!("obs aggregate worker panicked");
        }
    }
}

/// Keep this guard alive until all requests finish. Dropping it drains
/// aggregate rows, detaches `ServiceMetrics`, flushes queues and shuts down
/// an owned dial9 recorder, in that order.
#[must_use = "hold the guard through graceful shutdown"]
pub struct RuntimeGuard {
    timers: Option<Timers>,
    attachment: Option<AttachHandle>,
    #[cfg(feature = "dial9")]
    recorder: Option<dial9::Recorder>,
}

impl fmt::Debug for RuntimeGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeGuard").finish_non_exhaustive()
    }
}

impl Drop for RuntimeGuard {
    fn drop(&mut self) {
        drop(self.timers.take());
        drop(self.attachment.take());
        if let Some(output) = PROCESS.get().and_then(|rt| rt.output.as_ref()) {
            output.shutdown();
        }
        #[cfg(feature = "dial9")]
        if let Some(recorder) = self.recorder.take() {
            recorder.graceful_shutdown(Duration::from_secs(5));
        }
    }
}
