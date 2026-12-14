use crate::ctx::{self, Fields, State};
use metrique_core::CloseEntry;
#[cfg(not(feature = "setup"))]
use metrique_core::InflectableEntry;
use metrique_writer_core::{
    AnyEntrySink, BoxEntrySink, Entry, EntryConfig, EntryWriter, Value, entry::SampleGroupElement,
    sink::FlushWait,
};
use std::borrow::Cow;
use std::time::SystemTime;

#[cfg(feature = "dial9")]
use {dial9_metrique::Dial9Context, metrique::CloseValue, std::sync::Arc};

#[cfg(not(feature = "setup"))]
struct Rooted<M>(M);

#[cfg(not(feature = "setup"))]
impl<M: InflectableEntry> Entry for Rooted<M> {
    fn write<'a>(&'a self, writer: &mut impl EntryWriter<'a>) {
        self.0.write(writer);
    }
    fn sample_group(&self) -> impl Iterator<Item = SampleGroupElement> {
        self.0.sample_group()
    }
    fn descriptors(&self) -> metrique_writer_core::Descriptors<'_> {
        metrique_writer_core::Descriptors::Unavailable
    }
}

/// A native metrique sink. The target and live frame are captured at acquisition.
/// Fields added to that frame later are read when metrique appends the closed
/// entry, even from another thread.
///
/// ```
/// use metrique::unit_of_work::metrics;
/// #[metrics]
/// struct Request { count: u64 }
/// let mut request = Request { count: 0 }.append_on_drop(obs::sink());
/// let hold = request.flush_guard();
/// request.count += 1;
/// drop(request);
/// drop(hold);
/// obs::sink().namespace("Svc/Store").record(Request { count: 2 });
/// ```
#[derive(Clone)]
pub struct ObsSink {
    state: State,
    target: Option<BoxEntrySink>,
    #[cfg(feature = "setup")]
    explicit: bool,
    namespace: Option<&'static str>,
    #[cfg(feature = "testing")]
    pub(crate) standalone: bool,
    #[cfg(feature = "dial9")]
    dial: Option<Arc<Dial9Context>>,
}

/// Acquire a sink for a unit of work. Without a configured target, entries
/// are discarded. [`ObsSink::to`] also works without the `setup` feature.
pub fn sink() -> ObsSink {
    let mut state = ctx::current();
    state.stack = None;
    #[cfg(feature = "setup")]
    let target = state
        .runtime()
        .and_then(|rt| rt.output.as_ref())
        .map(|out| out.default_sink());
    #[cfg(not(feature = "setup"))]
    let target = None;
    ObsSink {
        target,
        #[cfg(feature = "setup")]
        explicit: false,
        namespace: None,
        #[cfg(feature = "testing")]
        standalone: false,
        #[cfg(feature = "dial9")]
        dial: state
            .runtime()
            .and_then(|rt| rt.recording.as_ref())
            .filter(|h| h.is_enabled())
            .map(|_| Arc::new(Dial9Context::capture())),
        state,
    }
}

impl ObsSink {
    /// Use an explicit destination with the current context. This bypasses
    /// process routing, including its namespace factory and dial9 stream.
    pub fn to(target: BoxEntrySink) -> Self {
        let mut sink = sink();
        sink.target = Some(target);
        #[cfg(feature = "setup")]
        {
            sink.explicit = true;
        }
        #[cfg(feature = "dial9")]
        {
            sink.dial = None;
        }
        sink
    }

    /// Select a namespace for this record. Requires `MetricsSinkConfig::by_namespace`
    /// (or `emf_stdout` / `emf_stdout_with_dimensions`) for formatters such as EMF that
    /// fix their namespace at construction; logs a warning once if used against a single
    /// fixed stream.
    pub fn namespace(mut self, namespace: &'static str) -> Self {
        self.namespace = Some(namespace);
        self
    }

    /// Close and append any `#[metrics]` value directly without manually wrapping in
    /// `metrique::RootEntry::new(value.close())`.
    pub fn record<T: CloseEntry>(&self, entry: T)
    where
        T::Closed: Send + 'static,
    {
        #[cfg(feature = "setup")]
        {
            self.append_any(metrique::RootEntry::new(entry.close()));
        }
        #[cfg(not(feature = "setup"))]
        {
            self.append_any(Rooted(entry.close()));
        }
    }

    /// Append an already-closed [`Entry`]. For plain `#[metrics]` structs, prefer
    /// [`Self::record`] or `.append_on_drop(obs::sink())`.
    pub fn append(&self, entry: impl Entry + Send + 'static) {
        self.append_any(entry);
    }
}

impl AnyEntrySink for ObsSink {
    fn append_any(&self, entry: impl Entry + Send + 'static) {
        #[cfg(feature = "testing")]
        if !self.explicit
            && let Some(rt) = self.state.runtime()
            && let Some(capture) = &rt.capture
        {
            capture.event(
                self.namespace.unwrap_or(rt.service),
                self.standalone,
                &entry,
                self.state.snapshot().properties(),
            );
            return;
        }
        #[cfg(feature = "setup")]
        if !self.explicit
            && let Some(out) = self.state.runtime().and_then(|rt| rt.output.as_ref())
        {
            let fields = self.state.snapshot().properties();
            #[cfg(feature = "dial9")]
            if let Some(dial) = &self.dial {
                let context = metrique::RootEntry::new(dial.as_ref().close());
                if let Some(stream) = &out.boxed_trace {
                    use metrique_writer_core::EntryIoStream;
                    if let Err(err) = stream.lock().next(&entry.merge_by_ref(&context)) {
                        tracing::warn!(%err, "dial9 metric recording failed");
                    }
                    out.send(self.namespace, Enriched::<_> { entry, fields });
                    return;
                }
                out.send(
                    self.namespace,
                    Tagged {
                        entry: entry.merge(context),
                        fields: Properties(fields),
                    },
                );
                return;
            }
            out.send(self.namespace, Enriched::<_> { entry, fields });
            return;
        }
        let Some(target) = &self.target else { return };
        let fields = self.state.snapshot().properties();
        target.append_any(Enriched::<_> { entry, fields });
    }

    fn flush_async(&self) -> FlushWait {
        #[cfg(feature = "setup")]
        if !self.explicit
            && let Some(out) = self.state.runtime().and_then(|rt| rt.output.as_ref())
        {
            return out.flush_async();
        }
        self.target
            .as_ref()
            .map_or_else(FlushWait::ready, AnyEntrySink::flush_async)
    }
}

pub(crate) struct Enriched<E, const DEFERRED: bool = false> {
    pub(crate) entry: E,
    pub(crate) fields: Fields,
}

impl<E: Entry, const DEFERRED: bool> Entry for Enriched<E, DEFERRED> {
    fn write<'a>(&'a self, writer: &mut impl EntryWriter<'a>) {
        let mut forward = Forward {
            writer,
            remaining: self.fields.iter().collect(),
        };
        self.entry.write(&mut forward);
        for (key, value) in forward.remaining {
            writer.value(key.as_str(), value);
        }
    }

    fn sample_group(&self) -> impl Iterator<Item = SampleGroupElement> {
        self.entry.sample_group()
    }

    fn descriptors(&self) -> metrique_writer_core::Descriptors<'_> {
        if !DEFERRED && self.fields.is_empty() {
            self.entry.descriptors()
        } else {
            metrique_writer_core::Descriptors::Unavailable
        }
    }
}

// Forward timestamps, dimensions, flags and metric values untouched. Remove
// collisions by actual write name, including dynamic and flattened keys.
struct Forward<'w, 'a, W> {
    writer: &'w mut W,
    remaining: smallvec::SmallVec<[(&'a String, &'a String); 8]>,
}

impl<'a, W: EntryWriter<'a>> EntryWriter<'a> for Forward<'_, 'a, W> {
    fn timestamp(&mut self, timestamp: SystemTime) {
        self.writer.timestamp(timestamp)
    }
    fn value(&mut self, name: impl Into<Cow<'a, str>>, value: &(impl Value + ?Sized)) {
        let name = name.into();
        self.remaining.retain(|(k, _)| k.as_str() != name);
        self.writer.value(name, value);
    }
    fn config(&mut self, config: &'a dyn EntryConfig) {
        #[cfg(feature = "dial9")]
        if let Some(props) = (config as &dyn std::any::Any).downcast_ref::<Properties>() {
            self.remaining
                .extend(props.0.iter().filter(|(key, _)| !key.starts_with("dial9.")));
            return;
        }
        self.writer.config(config);
    }
}

// Dial9 needs a static descriptor for every value. Carry dynamic properties
// as configuration across the tee, materializing them only on its output leg.
#[cfg(feature = "dial9")]
#[derive(Debug)]
struct Properties(Fields);
#[cfg(feature = "dial9")]
impl EntryConfig for Properties {}

#[cfg(feature = "dial9")]
struct Tagged<E> {
    entry: E,
    fields: Properties,
}
#[cfg(feature = "dial9")]
impl<E: Entry> Entry for Tagged<E> {
    fn write<'a>(&'a self, writer: &mut impl EntryWriter<'a>) {
        writer.config(&self.fields);
        self.entry.write(writer);
    }
    fn descriptors(&self) -> metrique_writer_core::Descriptors<'_> {
        self.entry.descriptors()
    }
    fn sample_group(&self) -> impl Iterator<Item = SampleGroupElement> {
        self.entry.sample_group()
    }
}
