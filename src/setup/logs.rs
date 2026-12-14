use crate::ctx::{self, State};
use parking_lot::Mutex;
use serde::Serialize;
use std::{
    cell::{Cell, RefCell},
    fmt,
    io::Write,
    time::{SystemTime, UNIX_EPOCH},
};
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};
use tracing_subscriber::{Layer, layer::Context, registry::LookupSpan};

/// Structured JSON log configuration for [`super::Builder::tracing_json`].
///
/// Defaults to flattening ancestor span fields, including the leaf span name, and
/// filtering via `RUST_LOG` (falling back to `"info"` when `RUST_LOG` is unset).
#[derive(Debug, Clone)]
pub struct TracingJsonConfig {
    /// Include fields from the root through the active span, innermost first
    /// in precedence.
    pub flatten_span_fields: bool,
    /// Include the leaf span's name as `span`.
    pub include_span_name: bool,
    /// Optional `tracing_subscriber::EnvFilter` directive (e.g. `"info,hyper=warn"`).
    /// When `None`, reads `RUST_LOG` from the environment and falls back to `"info"`.
    pub filter: Option<String>,
}

impl Default for TracingJsonConfig {
    fn default() -> Self {
        Self {
            flatten_span_fields: true,
            include_span_name: true,
            filter: None,
        }
    }
}

impl TracingJsonConfig {
    /// Set an explicit `EnvFilter` directive instead of reading `RUST_LOG`.
    pub fn with_filter(mut self, directive: impl Into<String>) -> Self {
        self.filter = Some(directive.into());
        self
    }

    pub(super) fn build_filter(&self) -> Result<tracing_subscriber::EnvFilter, super::SetupError> {
        match &self.filter {
            Some(directive) => tracing_subscriber::EnvFilter::try_new(directive)
                .map_err(|e| super::SetupError(format!("invalid tracing filter: {e}"))),
            None => Ok(tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"))),
        }
    }
}

/// A composable subscriber layer. Writes one JSON object per line to stdout by default.
/// Test harness dispatchers send these same fields into their scoped report.
pub struct TracingLayer {
    config: TracingJsonConfig,
    output: Output,
}

enum Output {
    Stdout,
    Writer(Mutex<Box<dyn Write + Send>>),
    #[cfg(feature = "dial9")]
    SpansOnly,
    #[cfg(feature = "testing")]
    Capture(crate::testing::Capture),
}

impl TracingLayer {
    /// Configure span flattening and naming.
    pub fn new(config: TracingJsonConfig) -> Self {
        Self {
            config,
            output: Output::Stdout,
        }
    }

    /// Send complete newline-delimited JSON records to a shared writer.
    pub fn with_writer(mut self, writer: impl Write + Send + 'static) -> Self {
        self.output = Output::Writer(Mutex::new(Box::new(writer)));
        self
    }

    #[cfg(feature = "dial9")]
    pub(super) fn spans_only() -> Self {
        Self {
            output: Output::SpansOnly,
            ..tracing_layer()
        }
    }

    #[cfg(feature = "testing")]
    pub(crate) fn capturing(capture: crate::testing::Capture) -> Self {
        Self {
            config: Default::default(),
            output: Output::Capture(capture),
        }
    }
}

/// Compose the default JSON and context propagation layer with another subscriber.
///
/// ```
/// use tracing_subscriber::prelude::*;
/// let subscriber = tracing_subscriber::registry().with(obs::setup::tracing_layer());
/// tracing::subscriber::with_default(subscriber, || tracing::info!(ok = true, "ready"));
/// ```
pub fn tracing_layer() -> TracingLayer {
    TracingLayer::new(TracingJsonConfig::default())
}

struct SpanData {
    state: State,
    fields: JsonFields<&'static str>,
}

// dial9 0.5 has no subscriber Layer. One trace event per span entry
// interval makes migrations visible while excluding time spent suspended.
#[cfg(feature = "dial9")]
#[derive(dial9::format::TraceEvent)]
struct ObsSpan {
    #[traceevent(timestamp)]
    end_ns: u64,
    #[traceevent(role = "span.duration", unit = "ns")]
    duration_ns: u64,
    #[traceevent(role = "span.name")]
    name: &'static str,
    #[traceevent(role = "thread_id")]
    thread_id: u64,
}

struct Activation {
    _restore: Option<ctx::Restore>,
    #[cfg(feature = "dial9")]
    timing: Option<(dial9::Dial9Handle, u64, &'static str)>,
}

thread_local! {
    // Each re-entry needs a matching marker even when no restoration was necessary.
    static FALLBACK: RefCell<Vec<Activation>> = const { RefCell::new(Vec::new()) };
    // Take the scratch space out of TLS while formatting user-provided values.
    static LINE: Cell<JsonFields<&'static str>> = const { Cell::new(JsonFields {
        bytes: Vec::new(), keys: Vec::new(),
    }) };
}

// Each end offset includes the trailing comma. Context keys are owned and
// sorted by Snapshot::properties. Event and span keys are static tracing names.
#[derive(Default)]
pub(crate) struct JsonFields<K> {
    bytes: Vec<u8>,
    keys: Vec<(K, usize)>,
}

impl<K: AsRef<str>> JsonFields<K> {
    fn push(&mut self, key: K, value: impl Serialize) {
        serde_json::to_writer(&mut self.bytes, key.as_ref()).unwrap();
        self.bytes.push(b':');
        serde_json::to_writer(&mut self.bytes, &value).unwrap();
        self.bytes.push(b',');
        self.keys.push((key, self.bytes.len()));
    }
}

impl From<ctx::Fields> for JsonFields<String> {
    fn from(properties: ctx::Fields) -> Self {
        let mut fields = Self::default();
        fields.keys.reserve(properties.len());
        for (key, value) in properties {
            fields.push(key, value);
        }
        fields
    }
}

impl JsonFields<&'static str> {
    fn contains(&self, name: &str) -> bool {
        self.keys.iter().any(|&(key, _)| key == name)
    }

    fn put(&mut self, name: &'static str, value: impl Serialize) {
        if !self.contains(name) {
            self.push(name, value);
        }
    }

    fn extend_span(&mut self, span: &Self) {
        let mut start = 0;
        for &(key, end) in &span.keys {
            if !self.contains(key) {
                self.bytes.extend_from_slice(&span.bytes[start..end]);
                self.keys.push((key, self.bytes.len()));
            }
            start = end;
        }
    }

    fn append_context(&mut self, properties: &JsonFields<String>) {
        // Copy the whole fragment at once unless a higher priority field
        // shadows a key. Even then we only skip the affected byte ranges.
        let mut start = 0;
        let mut previous = 0;
        for (key, end) in &properties.keys {
            if self.contains(key) {
                self.bytes
                    .extend_from_slice(&properties.bytes[start..previous]);
                start = *end;
            }
            previous = *end;
        }
        self.bytes.extend_from_slice(&properties.bytes[start..]);
    }
}

impl Visit for JsonFields<&'static str> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.put(field.name(), value);
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.put(field.name(), value);
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.put(field.name(), value);
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.put(field.name(), value);
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.put(field.name(), value);
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.put(field.name(), format_args!("{value:?}"));
    }
}

impl<S> Layer<S> for TracingLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, cx: Context<'_, S>) {
        if let Some(span) = cx.span(id) {
            let mut fields = JsonFields::default();
            attrs.record(&mut fields);
            span.extensions_mut().insert(SpanData {
                state: ctx::current(),
                fields,
            });
        }
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, cx: Context<'_, S>) {
        if let Some(span) = cx.span(id) {
            let mut fields = JsonFields::default();
            values.record(&mut fields);
            if let Some(data) = span.extensions_mut().get_mut::<SpanData>() {
                fields.extend_span(&data.fields);
                data.fields = fields;
            }
        }
    }

    fn on_enter(&self, id: &Id, cx: Context<'_, S>) {
        let restore = if ctx::read(|s| s.frame.is_none() && s.stack.is_none()) {
            cx.span(id)
                .and_then(|span| {
                    span.extensions()
                        .get::<SpanData>()
                        .map(|data| data.state.clone())
                })
                .filter(|s| s.frame.is_some() || s.stack.is_some())
                .map(ctx::enter)
        } else {
            None
        };
        #[cfg(feature = "dial9")]
        let timing = ctx::read(|s| s.runtime()?.recording.clone())
            .filter(|h| h.is_enabled())
            .and_then(|h| {
                Some((
                    h,
                    dial9::core::clock_monotonic_ns(),
                    cx.metadata(id)?.name(),
                ))
            });
        FALLBACK.with_borrow_mut(|stack| {
            stack.push(Activation {
                _restore: restore,
                #[cfg(feature = "dial9")]
                timing,
            })
        });
    }

    fn on_exit(&self, _: &Id, _: Context<'_, S>) {
        let _activation = FALLBACK.with_borrow_mut(Vec::pop);
        #[cfg(feature = "dial9")]
        if let Some((handle, start, name)) = _activation.and_then(|a| a.timing) {
            handle.record_event_with(|| {
                let end_ns = dial9::core::clock_monotonic_ns();
                ObsSpan {
                    end_ns,
                    duration_ns: end_ns.saturating_sub(start),
                    name,
                    thread_id: u64::from(dial9::core::current_tid()),
                }
            });
        }
    }

    fn on_event(&self, event: &Event<'_>, cx: Context<'_, S>) {
        #[cfg(feature = "dial9")]
        if matches!(self.output, Output::SpansOnly) {
            return;
        }
        let properties = ctx::read(State::json_properties);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let mut line = LINE.take();
        line.bytes.clear();
        line.keys.clear();
        line.bytes.push(b'{');
        // Write in descending priority so each name is serialized just once.
        event.record(&mut line);
        if let Some(scope) = cx.event_scope(event) {
            for span in scope {
                if self.config.include_span_name {
                    line.put("span", span.name());
                }
                if self.config.flatten_span_fields
                    && let Some(data) = span.extensions().get::<SpanData>()
                {
                    line.extend_span(&data.fields);
                }
            }
        }
        line.put("level", event.metadata().level().as_str());
        line.put("target", event.metadata().target());
        line.put("timestamp", now.as_millis() as u64);
        if let Some(properties) = properties {
            line.append_context(&properties.fields);
        }
        line.bytes.pop(); // trailing comma
        line.bytes.extend_from_slice(b"}\n");
        match &self.output {
            Output::Stdout => {
                let _ = std::io::stdout().lock().write_all(&line.bytes);
            }
            Output::Writer(writer) => {
                let _ = writer.lock().write_all(&line.bytes);
            }
            #[cfg(feature = "testing")]
            Output::Capture(capture) => capture.log(&line.bytes),
            #[cfg(feature = "dial9")]
            Output::SpansOnly => unreachable!(),
        }
        LINE.set(line);
    }
}
