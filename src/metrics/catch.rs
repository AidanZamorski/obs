//! Shared collectors for [`crate::CatchExt::catch_into`]. The parent owns the
//! slot, so dropping a pending future preserves work completed before cancellation.
//! With `aggregation`, use `Aggregate<T>` for repeated calls and [`One`] for
//! one-shot steps such as authentication.

use metrique_core::CloseValue;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicU64, Ordering},
};

mod sealed {
    pub trait Sealed<T> {
        fn record(&self, item: &T);
    }
}

/// Sealed collector implemented by [`One`] and the `aggregation` feature's
/// `Aggregate`. Cloning a slot shares its state.
pub trait CatchSlot<T>: sealed::Sealed<T> + Clone + Send + Sync + 'static {}

struct First<T> {
    value: OnceLock<T>,
    overflow: AtomicU64,
}

/// Keep the first observation and count subsequent ones. When flattened
/// into a metrique record, an empty slot contributes no fields.
///
/// ```
/// use metrique::unit_of_work::metrics;
/// #[metrics]
/// #[derive(Clone)]
/// struct Check { valid: bool }
/// #[metrics(rename_all = "PascalCase")]
/// struct Request {
///     #[metrics(flatten, exact_prefix = "Auth.")]
///     check: obs::catch::One<Check>,
/// }
/// ```
pub struct One<T>(Arc<First<T>>);

impl<T> Clone for One<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Default for One<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> One<T> {
    /// Create an empty slot.
    pub fn new() -> Self {
        Self(Arc::new(First {
            value: OnceLock::new(),
            overflow: AtomicU64::new(0),
        }))
    }

    /// Borrow the first observation, if present.
    pub fn get(&self) -> Option<&T> {
        self.0.value.get()
    }

    /// Number of additional observations received.
    pub fn overflow(&self) -> u64 {
        self.0.overflow.load(Ordering::Relaxed)
    }
}

impl<T: Clone> sealed::Sealed<T> for One<T> {
    fn record(&self, item: &T) {
        if self.get().is_some() || self.0.value.set(item.clone()).is_err() {
            self.0.overflow.fetch_add(1, Ordering::Relaxed);
        }
    }
}
impl<T: Clone + Send + Sync + 'static> CatchSlot<T> for One<T> {}

impl<T: Clone + CloseValue> CloseValue for One<T> {
    type Closed = Option<T::Closed>;
    fn close(self) -> Self::Closed {
        match Arc::try_unwrap(self.0) {
            Ok(inner) => inner.value.into_inner(),
            Err(shared) => shared.value.get().cloned(),
        }
        .close()
    }
}

impl<T: Clone + CloseValue> CloseValue for &One<T> {
    type Closed = Option<T::Closed>;
    fn close(self) -> Self::Closed {
        self.get().cloned().close()
    }
}

#[cfg(feature = "aggregation")]
mod aggregate {
    use super::*;
    use metrique_aggregation::traits::{AggregateStrategy, AggregateTy, Merge, MergeRef};
    use parking_lot::{MappedRwLockReadGuard, RwLock, RwLockReadGuard};

    struct Totals<T: AggregateStrategy> {
        summary: AggregateTy<T>,
        count: u64,
    }

    /// Request-level rollup for a native `#[aggregate(ref)]` metric.
    ///
    /// Merges all caught observations into a single O(1)-memory summary flattened onto
    /// the parent wide event (no key-cardinality cap needed). For separate output rows per
    /// key with bounded cardinality, use `route::aggregate`.
    ///
    /// ```
    /// use metrique::unit_of_work::metrics;
    /// use metrique_aggregation::{aggregate, value::Sum};
    /// use obs::{CatchExt, catch::Aggregate};
    /// #[aggregate(ref)]
    /// #[metrics]
    /// #[derive(Clone)]
    /// struct Attempt {
    ///     #[aggregate(strategy = Sum)]
    ///     calls: u64,
    /// }
    /// #[metrics(rename_all = "PascalCase")]
    /// struct Request {
    ///     #[metrics(flatten, exact_prefix = "PrimaryDdb.")]
    ///     db: Aggregate<Attempt>,
    /// }
    /// # async fn example() {
    /// let req = Request { db: Aggregate::new() }.append_on_drop(obs::sink());
    /// async { obs::emit(|| Attempt { calls: 1 }); }.catch_into(&req.db).await;
    /// assert_eq!(req.db.count(), 1);
    /// # }
    /// ```
    pub struct Aggregate<T: AggregateStrategy>(Arc<RwLock<Totals<T>>>);

    impl<T: AggregateStrategy> Clone for Aggregate<T> {
        fn clone(&self) -> Self {
            Self(self.0.clone())
        }
    }

    impl<T: AggregateStrategy> Default for Aggregate<T>
    where
        <T::Source as Merge>::MergeConfig: Default,
    {
        fn default() -> Self {
            Self::new()
        }
    }

    impl<T: AggregateStrategy> Aggregate<T> {
        /// Create an empty summary using the strategy's default configuration.
        pub fn new() -> Self
        where
            <T::Source as Merge>::MergeConfig: Default,
        {
            Self(Arc::new(RwLock::new(Totals {
                summary: T::Source::new_merged(&Default::default()),
                count: 0,
            })))
        }

        /// Number of observations merged.
        pub fn count(&self) -> u64 {
            self.0.read_recursive().count
        }

        /// Inspect the merged fields. Drop the read guard before emitting again,
        /// closing this slot or awaiting other work.
        pub fn summary(&self) -> MappedRwLockReadGuard<'_, AggregateTy<T>> {
            RwLockReadGuard::map(self.0.read_recursive(), |totals| &totals.summary)
        }
    }

    impl<T> sealed::Sealed<T> for Aggregate<T>
    where
        T: AggregateStrategy + Clone + CloseValue<Closed = T::Source>,
        T::Source: MergeRef,
    {
        fn record(&self, item: &T) {
            let entry = item.clone().close();
            let mut totals = self.0.write();
            T::Source::merge_ref(&mut totals.summary, &entry);
            totals.count += 1;
        }
    }

    impl<T> CatchSlot<T> for Aggregate<T>
    where
        T: AggregateStrategy + Clone + CloseValue<Closed = T::Source>,
        T::Source: MergeRef,
        AggregateTy<T>: Send + Sync,
    {
    }

    impl<T: AggregateStrategy> CloseValue for Aggregate<T>
    where
        <T::Source as Merge>::MergeConfig: Default,
    {
        type Closed = <AggregateTy<T> as CloseValue>::Closed;
        fn close(self) -> Self::Closed {
            let summary = match Arc::try_unwrap(self.0) {
                Ok(inner) => inner.into_inner().summary,
                Err(shared) => std::mem::replace(
                    &mut shared.write().summary,
                    T::Source::new_merged(&Default::default()),
                ),
            };
            summary.close()
        }
    }
}

#[cfg(feature = "aggregation")]
pub use aggregate::Aggregate;
