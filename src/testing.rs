//! Isolated, parallel-safe async observability tests and contract snapshots.
//!
//! `TestHarness` stores its configuration, routes, and capture buffers on the test's own
//! root frame—never mutating process globals—so concurrent tests with different prefixes
//! and routes run in parallel without interfering. Join spawned work before returning.
//!
//! ## Two Testing Patterns
//!
//! 1. **Normal unit / mock tests (zero friction):** Unrouted metrics are silently dropped
//!    by default, so mocking out dependencies never causes surprise panics.
//! 2. **Observability contract tests (prevent silent drift):** Reuse your service's route
//!    table, assert `report.unrouted_metrics().is_empty()` to surface newly added library
//!    metrics 5 layers deep, and diff [`TestReport::contract_snapshot`] (e.g. with `insta`)
//!    to catch dead collectors or broken context propagation.
//!
//! ```
//! use obs::testing::TestHarness;
//! # async fn scenario() {
//! let (_, report) = TestHarness::new().prefix("shop").run(async {
//!     obs::set_propagated("request.id", "r42");
//!     tracing::info!("received");
//!     obs::emit(|| 123_u32);
//! }).await;
//! assert_eq!(report.logs()[0].fields["shop.request.id"], "r42");
//! assert_eq!(report.unrouted_metrics(), &["u32"]);
//! # }
//! ```

use metrique_writer::{Entry, test_util::to_test_entry};
use metrique_writer_core::Observation;
use parking_lot::Mutex;
use serde_json::{Map, Value};
use std::{any::type_name, collections::BTreeMap, fmt::Display, future::Future, sync::Arc};
use tracing_subscriber::prelude::*;

use crate::{
    ContextHandle,
    ctx::Fields,
    metrics::sink_impl::Enriched,
    setup::{Builder, Timers, TracingLayer, route::RouteHandler},
};

/// One closed metrique entry, including injected properties.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedEvent {
    /// Requested namespace (defaults to `test`).
    pub namespace: String,
    /// Canonical descriptor name, falling back to the Rust type name.
    pub name: String,
    /// Named properties and metric values. Distributions use a list of observations.
    pub fields: BTreeMap<String, String>,
}

/// A structured tracing event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedLog {
    /// The tracing level.
    pub level: String,
    /// Formatted event message.
    pub message: String,
    /// Remaining fields, including the tracing target, span and context properties.
    pub fields: BTreeMap<String, String>,
}

/// Observations from one completed scenario.
#[derive(Debug, Default)]
pub struct TestReport {
    wide: Vec<RecordedEvent>,
    standalone: Vec<RecordedEvent>,
    logs: Vec<RecordedLog>,
    counts: BTreeMap<&'static str, u64>,
    unrouted: Vec<&'static str>,
}

impl TestReport {
    /// Wide events and interval aggregate rows, in arrival order.
    pub fn wide_events(&self) -> &[RecordedEvent] {
        &self.wide
    }
    /// Rows produced by standalone routes.
    pub fn standalone_events(&self) -> &[RecordedEvent] {
        &self.standalone
    }
    /// All captured logs in arrival order.
    pub fn logs(&self) -> &[RecordedLog] {
        &self.logs
    }
    /// Count of emission attempts by fully qualified type, including skipped builds.
    pub fn emitted_counts(&self) -> &BTreeMap<&'static str, u64> {
        &self.counts
    }
    /// Sorted types with at least one emission lacking both listeners and an ignore rule.
    pub fn unrouted_metrics(&self) -> &[&'static str] {
        &self.unrouted
    }

    /// A sorted contract for snapshot tests. Excludes the log clock and
    /// volatile timing values while retaining timing field names.
    pub fn contract_snapshot(&self) -> String {
        fn stable(fields: &Fields) -> String {
            fields
                .iter()
                .filter(|(k, _)| *k != "timestamp")
                .map(|(k, v)| {
                    let lower = k.to_ascii_lowercase();
                    if ["latency", "duration", "timestamp", "elapsed"]
                        .iter()
                        .any(|s| lower.contains(s))
                    {
                        format!("{k}=<time>")
                    } else {
                        format!("{k}={v:?}")
                    }
                })
                .collect::<Vec<_>>()
                .join(" ")
        }
        let mut lines = Vec::new();
        for (kind, events) in [("wide", &self.wide), ("standalone", &self.standalone)] {
            for e in events {
                lines.push(format!(
                    "{kind} {} {} {}",
                    e.namespace,
                    e.name,
                    stable(&e.fields)
                ));
            }
        }
        for log in &self.logs {
            lines.push(format!(
                "log {} {:?} {}",
                log.level,
                log.message,
                stable(&log.fields)
            ));
        }
        for (name, count) in &self.counts {
            lines.push(format!("emit {name} {count}"));
        }
        for name in &self.unrouted {
            lines.push(format!("unrouted {name}"));
        }
        lines.sort();
        lines.join("\n")
    }
}

#[derive(Clone, Default)]
pub(crate) struct Capture(Arc<Mutex<TestReport>>);

impl Capture {
    pub(crate) fn emission<T>(&self, observed: bool) {
        let name = type_name::<T>();
        let mut report = self.0.lock();
        *report.counts.entry(name).or_default() += 1;
        if !observed && let Err(index) = report.unrouted.binary_search(&name) {
            report.unrouted.insert(index, name);
        }
    }

    pub(crate) fn log(&self, line: &[u8]) {
        let fields: Map<String, Value> = serde_json::from_slice(line).expect("invalid JSON log");
        let mut fields: Fields = fields
            .into_iter()
            .map(|(k, v)| {
                (
                    k,
                    match v {
                        Value::String(s) => s,
                        value => value.to_string(),
                    },
                )
            })
            .collect();
        self.0.lock().logs.push(RecordedLog {
            level: fields.remove("level").unwrap_or_default(),
            message: fields.remove("message").unwrap_or_default(),
            fields,
        });
    }

    pub(crate) fn event<E: Entry>(
        &self,
        namespace: &str,
        standalone: bool,
        entry: &E,
        fields: Fields,
    ) {
        let name = entry
            .descriptors()
            .into_available()
            .and_then(|d| d.iter().next().map(|d| d.name().to_owned()))
            .unwrap_or_else(|| type_name::<E>().to_owned());
        let row = to_test_entry(Enriched::<_> { entry, fields });
        let mut fields: Fields = row
            .values
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (key, metric) in row.metrics.iter() {
            let values: Vec<_> = metric
                .distribution
                .iter()
                .map(|value| match value {
                    Observation::Unsigned(v) => v.to_string(),
                    Observation::Floating(v) => v.to_string(),
                    Observation::Repeated { total, occurrences } => {
                        format!("sum={total} count={occurrences}")
                    }
                    other => format!("{other:?}"),
                })
                .collect();
            let value = if values.len() == 1 {
                values[0].clone()
            } else {
                format!("[{}]", values.join(", "))
            };
            fields.insert(key.clone(), value);
        }
        let event = RecordedEvent {
            namespace: namespace.into(),
            name,
            fields,
        };
        let mut report = self.0.lock();
        if standalone {
            report.standalone.push(event);
        } else {
            report.wide.push(event);
        }
    }
}

/// A scoped configuration. Creating or running a harness never installs
/// process sinks, subscribers or recorders.
#[must_use]
pub struct TestHarness(Builder);

impl Default for TestHarness {
    fn default() -> Self {
        Self::new()
    }
}
impl TestHarness {
    /// Create an empty configuration with the default `obs` prefix.
    pub fn new() -> Self {
        Self(Builder::new("test"))
    }
    /// Add a process-base key for this test.
    pub fn base_local(self, key: &'static str, value: impl Display) -> Self {
        Self(self.0.base_local(key, value))
    }
    /// Configure wire and output naming for this test.
    pub fn prefix(self, prefix: &'static str) -> Self {
        Self(self.0.prefix(prefix))
    }
    /// Register a route scoped to this test.
    pub fn route<T: 'static>(self, handler: impl RouteHandler<T>) -> Self {
        Self(self.0.route(handler))
    }
    /// Suppress unrouted diagnostics for one type without constructing it.
    pub fn ignore<T: 'static>(self) -> Self {
        Self(self.0.ignore::<T>())
    }

    /// Run a scenario and flush any aggregate rows before collecting results.
    ///
    /// # Panics
    /// Panics for invalid setup (for example a non-ASCII prefix).
    pub async fn run<F: Future>(mut self, fut: F) -> (F::Output, TestReport) {
        self.0
            .validate()
            .expect("invalid test harness configuration");
        let capture = Capture::default();
        self.0.runtime.capture = Some(capture.clone());
        let subscriber =
            tracing_subscriber::registry().with(TracingLayer::capturing(capture.clone()));
        let handle =
            ContextHandle::test(Arc::new(self.0.runtime), tracing::Dispatch::new(subscriber));
        let result = handle
            .in_scope(async move {
                let _timers = Timers::start(self.0.timers, crate::ctx::current());
                // Keep the root immutable for periodic rollups, even if
                // the scenario writes keys before opening its own frame.
                crate::with_context(fut).await
            })
            .await;
        (result, std::mem::take(&mut *capture.0.lock()))
    }
}
