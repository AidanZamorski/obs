/// One update from the metrics facade.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ExternalMetricKind {
    /// Increase since the previous update, including positive absolute deltas.
    Counter(u64),
    /// Current gauge value after applying the update.
    Gauge(f64),
    /// One histogram sample.
    Histogram(f64),
}

/// Owned metric metadata. The facade permits dynamically allocated names
/// and labels, so retaining an event requires no string interning.
#[derive(Debug, Clone, PartialEq)]
pub struct ExternalMetric {
    /// Metric name as registered with the facade.
    pub name: String,
    /// Update observed on the current task.
    pub kind: ExternalMetricKind,
    /// Labels in registration order.
    pub labels: Vec<(String, String)>,
}

#[cfg(feature = "setup")]
pub(crate) fn install() -> Result<(), crate::setup::SetupError> {
    use ExternalMetricKind as Kind;
    use metrics::{
        Counter, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
    };
    use parking_lot::Mutex;
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering::Relaxed},
        },
    };

    struct Instrument {
        key: Key,
        counter: AtomicU64,
        gauge: AtomicU64,
    }
    impl Instrument {
        fn emit(&self, kind: Kind) {
            crate::emit(|| ExternalMetric {
                name: self.key.name().to_owned(),
                kind,
                labels: self
                    .key
                    .labels()
                    .map(|l| (l.key().to_owned(), l.value().to_owned()))
                    .collect(),
            });
        }
    }

    impl metrics::CounterFn for Instrument {
        fn increment(&self, value: u64) {
            self.counter.fetch_add(value, Relaxed);
            self.emit(Kind::Counter(value));
        }
        fn absolute(&self, value: u64) {
            let old = self.counter.fetch_max(value, Relaxed);
            if value > old {
                self.emit(Kind::Counter(value - old));
            }
        }
    }

    impl metrics::GaugeFn for Instrument {
        fn increment(&self, value: f64) {
            let old = self
                .gauge
                .fetch_update(Relaxed, Relaxed, |bits| {
                    Some((f64::from_bits(bits) + value).to_bits())
                })
                .unwrap();
            self.emit(Kind::Gauge(f64::from_bits(old) + value));
        }
        fn decrement(&self, value: f64) {
            self.increment(-value);
        }
        fn set(&self, value: f64) {
            self.gauge.store(value.to_bits(), Relaxed);
            self.emit(Kind::Gauge(value));
        }
    }

    impl metrics::HistogramFn for Instrument {
        fn record(&self, value: f64) {
            self.emit(Kind::Histogram(value));
        }
    }

    #[derive(Default)]
    struct Bridge(Mutex<HashMap<Key, Arc<Instrument>>>);

    impl Bridge {
        fn register(&self, key: &Key) -> Arc<Instrument> {
            let mut registry = self.0.lock();
            registry
                .entry(key.to_retained())
                .or_insert_with(|| {
                    Arc::new(Instrument {
                        key: key.to_retained(),
                        counter: AtomicU64::new(0),
                        gauge: AtomicU64::new(0),
                    })
                })
                .clone()
        }
    }
    impl Recorder for Bridge {
        // ExternalMetric represents updates only, not metric descriptions.
        fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
            Counter::from_arc(self.register(key))
        }
        fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
            Gauge::from_arc(self.register(key))
        }
        fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
            Histogram::from_arc(self.register(key))
        }
    }

    metrics::set_global_recorder(Bridge::default())
        .map_err(|e| crate::setup::SetupError(e.to_string()))
}
