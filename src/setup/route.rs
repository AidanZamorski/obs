//! Process-level routing. Register several handlers for the same type to
//! tee an emission. Sampling is independent for each handler.
//!
//! ```
//! use obs::{route, setup::Builder};
//! struct Bytes(u64);
//! let builder = Builder::new("example")
//!     .route::<Bytes>(route::custom(|bytes: &Bytes, ctx| {
//!         tracing::debug!(bytes = bytes.0, request = ctx.get("request.id"));
//!     }));
//! ```

use hashbrown::HashSet;
use metrique::{CloseValue, RootEntry};
use metrique_aggregation::{
    aggregator::{AggregatedEntry, KeyedAggregator},
    traits::{
        AggregateSinkRef, AggregateStrategy, AggregateTy, FlushableSink, Key, KeyTy, Merge,
        MergeRef,
    },
};
use metrique_core::CloseEntry;
use metrique_writer::sink::VecEntrySink;
use parking_lot::Mutex;
use std::{
    hash::{BuildHasher, Hash, Hasher, RandomState},
    marker::PhantomData,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use super::SetupError;
use crate::{ContextView, ObsSink};

// GAT keys can borrow fields of a closed entry. Match them against owned
// keys in O(1) and allocate an owned key only on first admission.
struct Probe<'a, T: AggregateStrategy>(KeyTy<'a, T>);

impl<T: AggregateStrategy> Hash for Probe<'_, T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl<T: AggregateStrategy> hashbrown::Equivalent<KeyTy<'static, T>> for Probe<'_, T> {
    fn equivalent(&self, key: &KeyTy<'static, T>) -> bool {
        T::Key::static_key_matches(key, &self.0)
    }
}

pub(crate) mod sealed {
    use super::*;

    pub trait Sealed<T>: Send + Sync + 'static {
        fn handle(&self, item: &T, ctx: ContextView<'_>);
        fn sample_rate(&self) -> f64 {
            1.0
        }
        fn validate(&self) -> Result<(), SetupError> {
            validate_rate(self.sample_rate())
        }
        fn flush_interval(&self) -> Option<Duration> {
            None
        }
        fn flush(&self, _sink: &ObsSink) {}
        fn namespace(&self) -> Option<&'static str> {
            None
        }
    }
}

/// Sealed trait implemented by [`standalone`], [`aggregate`], [`custom`], and [`sampled`].
///
/// Construct routes with those helpers and pass them to [`super::Builder::route`].
pub trait RouteHandler<T>: sealed::Sealed<T> {}
impl<T, H: sealed::Sealed<T>> RouteHandler<T> for H {}

fn validate_rate(rate: f64) -> Result<(), SetupError> {
    if (0.0..=1.0).contains(&rate) {
        Ok(())
    } else {
        Err(SetupError(format!("invalid route sample rate {rate}")))
    }
}

/// Closure-backed route returned by [`custom`].
pub struct CustomRoute<T, F>(F, PhantomData<fn(&T)>);

impl<T: 'static, F: Fn(&T, ContextView<'_>) + Send + Sync + 'static> sealed::Sealed<T>
    for CustomRoute<T, F>
{
    fn handle(&self, item: &T, ctx: ContextView<'_>) {
        (self.0)(item, ctx);
    }
}

/// Handle an arbitrary value, including types with no metrique implementation.
pub fn custom<T, F: Fn(&T, ContextView<'_>) + Send + Sync + 'static>(f: F) -> CustomRoute<T, F> {
    CustomRoute(f, PhantomData)
}

/// A probabilistic filter around another route.
pub struct SampledRoute<T, H>(f64, H, PhantomData<fn(&T)>);

impl<T: 'static, H: RouteHandler<T>> sealed::Sealed<T> for SampledRoute<T, H> {
    fn handle(&self, item: &T, ctx: ContextView<'_>) {
        self.1.handle(item, ctx);
    }
    fn sample_rate(&self) -> f64 {
        self.0 * self.1.sample_rate()
    }
    fn validate(&self) -> Result<(), SetupError> {
        validate_rate(self.0)?;
        self.1.validate()
    }
    fn flush_interval(&self) -> Option<Duration> {
        self.1.flush_interval()
    }
    fn flush(&self, sink: &ObsSink) {
        self.1.flush(sink);
    }
    fn namespace(&self) -> Option<&'static str> {
        self.1.namespace()
    }
}

/// Multiply a handler's sampling probability by `rate`. Forced requests bypass
/// both rates. Invalid rates are rejected at installation.
pub fn sampled<T: 'static, H: RouteHandler<T>>(rate: f64, handler: H) -> SampledRoute<T, H> {
    SampledRoute(rate, handler, PhantomData)
}

/// A metrique row per selected observation.
pub struct StandaloneRoute<T>(&'static str, f64, PhantomData<fn(&T)>);

impl<T: Clone + CloseEntry + 'static> sealed::Sealed<T> for StandaloneRoute<T>
where
    T::Closed: Send + 'static,
{
    fn handle(&self, item: &T, _: ContextView<'_>) {
        let sink = crate::sink().namespace(self.0);
        #[cfg(feature = "testing")]
        let sink = {
            let mut sink = sink;
            sink.standalone = true;
            sink
        };
        sink.append(RootEntry::new(item.clone().close()));
    }
    fn sample_rate(&self) -> f64 {
        self.1
    }
    fn namespace(&self) -> Option<&'static str> {
        Some(self.0)
    }
}

/// Close a clone of each selected metric and send it with request properties.
pub fn standalone<T>(namespace: &'static str, sample_rate: f64) -> StandaloneRoute<T> {
    StandaloneRoute(namespace, sample_rate, PhantomData)
}

struct Shard<T: AggregateStrategy> {
    keys: HashSet<KeyTy<'static, T>>,
    pending: KeyedAggregator<T, VecEntrySink<AggregatedEntry<T>>>,
    rows: VecEntrySink<AggregatedEntry<T>>,
}

impl<T: AggregateStrategy> Shard<T>
where
    <T::Source as Merge>::MergeConfig: Default,
{
    fn new() -> Self {
        let rows = VecEntrySink::new();
        Self {
            keys: HashSet::new(),
            pending: KeyedAggregator::new(rows.clone()),
            rows,
        }
    }
}

/// Bounded process rollup sharded by key. Each key lives in one shard, so
/// all workers contribute to the same output row for a given interval.
pub struct AggregateRoute<T: AggregateStrategy> {
    namespace: &'static str,
    interval: Duration,
    limit: usize,
    admitted: AtomicUsize,
    hasher: RandomState,
    shards: Box<[Mutex<Shard<T>>]>,
}

impl<T: AggregateStrategy> AggregateRoute<T> {
    /// Default distinct keys admitted per flush interval.
    pub const DEFAULT_MAX_CARDINALITY: usize = 256;
    /// Set a limit across all shards. Existing keys continue to accumulate.
    pub fn with_max_cardinality(mut self, max: usize) -> Self {
        self.limit = max;
        self
    }
}

/// Group by the metric's `#[aggregate(key)]` fields. The background worker
/// publishes one row per key on each interval and drains remaining rows when
/// the guard drops. Process rows contain base properties only.
pub fn aggregate<T: AggregateStrategy>(
    namespace: &'static str,
    flush_interval: Duration,
) -> AggregateRoute<T>
where
    <T::Source as Merge>::MergeConfig: Default,
{
    AggregateRoute {
        namespace,
        interval: flush_interval,
        limit: AggregateRoute::<T>::DEFAULT_MAX_CARDINALITY,
        admitted: AtomicUsize::new(0),
        hasher: RandomState::new(),
        shards: (0..16).map(|_| Mutex::new(Shard::new())).collect(),
    }
}

impl<T> sealed::Sealed<T> for AggregateRoute<T>
where
    T: AggregateStrategy + Clone + CloseValue<Closed = T::Source>,
    T::Source: MergeRef,
    <T::Source as Merge>::MergeConfig: Default + Send,
    AggregateTy<T>: Send,
    AggregatedEntry<T>: Send + 'static,
{
    fn handle(&self, item: &T, _: ContextView<'_>) {
        let entry = item.clone().close();
        let key = Probe::<T>(T::Key::from_source(&entry));
        let index = self.hasher.hash_one(&key) as usize % self.shards.len();
        let mut shard = self.shards[index].lock();
        if !shard.keys.contains(&key) {
            if self
                .admitted
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    (n < self.limit).then_some(n + 1)
                })
                .is_err()
            {
                return;
            }
            shard.keys.insert(T::Key::static_key(&key.0));
        }
        shard.pending.merge_ref(&entry);
    }

    fn flush_interval(&self) -> Option<Duration> {
        Some(self.interval)
    }

    fn flush(&self, sink: &ObsSink) {
        for shard in &self.shards {
            let mut completed = {
                let mut shard = shard.lock();
                if shard.keys.is_empty() {
                    continue;
                }
                self.admitted.fetch_sub(shard.keys.len(), Ordering::Relaxed);
                std::mem::replace(&mut *shard, Shard::new())
            };
            completed.pending.flush();
            let sink = sink.clone().namespace(self.namespace);
            for row in completed.rows.drain() {
                sink.append(row);
            }
        }
    }

    fn namespace(&self) -> Option<&'static str> {
        Some(self.namespace)
    }
}
