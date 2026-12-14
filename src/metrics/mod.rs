//! Ambient typed library metrics ("emit blind, catch smart") and native `metrique` sink.
//!
//! ## The End-to-End [`emit`] Pipeline
//!
//! ```text
//!   Library calls:  obs::emit(|| DdbAttempt { table, attempts: 1, latency })
//!                            │
//!                            ▼
//!     [1] O(1) interest & pre-closure sampling check (0 allocs when skipped):
//!         - No catcher or process route listening?   ──► return (closure never runs)
//!         - Only sampled listeners and not forced?   ──► roll dice before building `T`
//!                            │
//!                            ▼ (build `DdbAttempt` once)
//!     [2] Walk UP active CatchExt scopes (innermost → outermost):
//!         ├─ .catch_into(&req.ddb)      ──► merge `&T` into Aggregate<T> or One<T>
//!         ├─ .catch_on(|a, ctx| ...)    ──► custom read-only observer escape hatch
//!         │  (`.sample(rate)` filters this catcher; 100% if `force.sample` is active)
//!         │  (`.consume()` stops delivery once this catcher accepts `T`)
//!                            │ (default: non-destructive propagate upward)
//!                            ▼
//!     [3] Startup-frozen process routes (`setup::Builder::route`):
//!         ├─ route::aggregate("Svc/SdkAgg", 60s)     ──► 16-shard periodic process rollup
//!         ├─ route::standalone("Svc/SdkRaw", 0.01)   ──► sampled raw record (+ obs::ctx)
//!         ├─ route::sampled(0.1, route::custom(...)) ──► sampled custom backend
//!         └─ route::custom(|item, ctx| ...)          ──► raw CloudWatch SDK / OTel / etc.
//! ```
//!
//! ## Library Author Guidelines
//!
//! - **Zero `obs` traits required:** [`emit`] accepts any `T: Send + Sync + 'static`.
//! - **Multi-call vs. one-shot:** Add `#[metrics]` + `#[aggregate(ref)]` + `#[derive(Clone)]`
//!   on libraries callers might invoke in loops (unlocks `catch::Aggregate<T>` and
//!   `route::aggregate`). Plain `#[metrics]` + `Clone` suffices for one-shot events
//!   ([`catch::One<T>`] / `route::standalone`).
//! - **Pure closures & tight CPU loops:** Keep business side effects outside the [`emit`]
//!   closure. For tight nanosecond loops (e.g. 272 ns hashing), accumulate locally in plain
//!   variables and call [`emit`] once after the loop.
//!
//! ```
//! use obs::CatchExt;
//! #[derive(Clone)]
//! struct Batch { bytes: usize }
//! # async fn example() {
//! let first = obs::catch::One::<Batch>::new();
//! async { obs::emit(|| Batch { bytes: 42 }); }.catch_into(&first).await;
//! assert_eq!(first.get().unwrap().bytes, 42);
//! # }
//! ```

pub mod catch;
#[path = "sink.rs"]
pub(crate) mod sink_impl;
pub use sink_impl::{ObsSink, sink};
#[cfg(feature = "metrics-rs")]
pub(crate) mod bridge;
#[cfg(feature = "metrics-rs")]
pub use bridge::{ExternalMetric, ExternalMetricKind};

use pin_project_lite::pin_project;
use smallvec::SmallVec;
use std::any::{Any, TypeId};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use crate::ctx::{self, ContextView, State};

type Observer = Arc<dyn Fn(&dyn Any, ContextView<'_>) + Send + Sync>;

pub(crate) struct Listener {
    id: TypeId,
    pub(crate) rate: f64,
    consume: bool,
    observer: Observer,
}

impl Listener {
    pub(crate) fn new<T: 'static>(f: impl Fn(&T, ContextView<'_>) + Send + Sync + 'static) -> Self {
        Self {
            id: TypeId::of::<T>(),
            rate: 1.0,
            consume: false,
            observer: Arc::new(move |value, view| {
                f(
                    value
                        .downcast_ref::<T>()
                        .expect("listener matched by TypeId"),
                    view,
                )
            }),
        }
    }
}

#[derive(Default)]
pub(crate) struct Stack {
    listeners: SmallVec<[Listener; 2]>,
    parent: Option<Arc<Stack>>,
}

#[inline]
fn listeners(state: &State, id: TypeId) -> impl Iterator<Item = &Listener> {
    let catchers = std::iter::successors(state.stack.as_deref(), |s| s.parent.as_deref())
        .flat_map(|s| &s.listeners)
        .filter(move |l| l.id == id);
    #[cfg(feature = "setup")]
    let catchers = catchers.chain(
        state
            .runtime()
            .and_then(|rt| rt.routes.get(&id))
            .into_iter()
            .flatten(),
    );
    catchers
}

/// Whether a catcher or route is interested in `T`, before sampling.
/// Looks only at the task's catcher stack and the frozen route table.
#[inline]
pub fn is_observed<T: 'static>() -> bool {
    ctx::read(|s| listeners(s, TypeId::of::<T>()).next().is_some())
}

/// Emit one value by reference to all selected listeners. If none are selected,
/// this skips `build` entirely, including when sampling rejects every listener.
///
/// ```
/// struct Unrouted;
/// assert!(!obs::is_observed::<Unrouted>());
/// obs::emit(|| -> Unrouted { panic!("no listener can request this") });
/// ```
#[inline]
pub fn emit<T: Send + Sync + 'static>(build: impl FnOnce() -> T) {
    let mut selected = SmallVec::<[Observer; 4]>::new();
    ctx::read(|state| {
        let id = TypeId::of::<T>();
        let candidates = listeners(state, id);
        #[cfg(feature = "testing")]
        if let Some(rt) = state.runtime()
            && let Some(report) = &rt.capture
        {
            report.emission::<T>(rt.ignored.contains(&id) || listeners(state, id).next().is_some());
        }
        let mut forced = None;
        for listener in candidates {
            if listener.rate < 1.0
                && !*forced.get_or_insert_with(|| state.forced())
                && (listener.rate == 0.0 || fastrand::f64() >= listener.rate)
            {
                continue;
            }
            selected.push(listener.observer.clone());
            if listener.consume {
                break;
            }
        }
    });
    if selected.is_empty() {
        return;
    }
    let snapshot = ctx::read(State::snapshot);
    let item = build();
    for observer in selected {
        observer(&item, ContextView(&snapshot));
    }
}

/// Attach typed observations to any future without borrowing its parent
/// metrics struct for the lifetime of the future.
pub trait CatchExt: Future + Sized {
    /// Merge or store matching observations in a shared slot.
    fn catch_into<T: 'static, S: catch::CatchSlot<T>>(self, slot: &S) -> CatchFuture<Self> {
        CatchFuture::new(self).catch_into(slot)
    }

    /// Observe each matching value with an immutable view of the emitting context.
    fn catch_on<T: 'static>(
        self,
        observer: impl Fn(&T, ContextView<'_>) + Send + Sync + 'static,
    ) -> CatchFuture<Self> {
        CatchFuture::new(self).catch_on(observer)
    }
}

impl<F: Future> CatchExt for F {}

pin_project! {
    /// One catcher frame for an entire chain. The inherent attachment methods
    /// extend this frame so repeated calls never nest future wrappers.
    #[must_use = "futures do nothing unless polled"]
    pub struct CatchFuture<F> {
        #[pin]
        future: Option<F>,
        stack: Arc<Stack>,
        started: bool,
    }

    impl<F> PinnedDrop for CatchFuture<F> {
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            if this.future.is_some() {
                let _restore = enter_catchers(this.stack, this.started);
                this.future.set(None);
            }
        }
    }
}

fn enter_catchers(stack: &mut Arc<Stack>, started: &mut bool) -> ctx::Restore {
    let mut state = ctx::current();
    if !*started {
        Arc::get_mut(stack).unwrap().parent = state.stack.take();
        *started = true;
    }
    state.stack = Some(stack.clone());
    ctx::enter(state)
}

impl<F> CatchFuture<F> {
    fn new(future: F) -> Self {
        Self {
            future: Some(future),
            stack: Arc::default(),
            started: false,
        }
    }

    fn listeners(&mut self) -> &mut SmallVec<[Listener; 2]> {
        assert!(!self.started, "cannot configure a catcher after polling it");
        &mut Arc::get_mut(&mut self.stack).unwrap().listeners
    }

    /// Attach another slot to this frame.
    pub fn catch_into<T: 'static, S: catch::CatchSlot<T>>(self, slot: &S) -> Self {
        let slot = slot.clone();
        self.catch_on(move |item: &T, _| slot.record(item))
    }

    /// Attach another observer to this frame.
    pub fn catch_on<T: 'static>(
        mut self,
        observer: impl Fn(&T, ContextView<'_>) + Send + Sync + 'static,
    ) -> Self {
        self.listeners().push(Listener::new(observer));
        self
    }

    /// Stop delivery after the immediately preceding catcher accepts an emission.
    pub fn consume(mut self) -> Self {
        self.listeners().last_mut().unwrap().consume = true;
        self
    }

    /// Sample the immediately preceding catcher. A forced request bypasses
    /// this rate. Counts in a sampled slot cover only accepted observations.
    ///
    /// # Panics
    /// Panics if `rate` is outside the inclusive interval `0.0..=1.0` or NaN.
    pub fn sample(mut self, rate: f64) -> Self {
        assert!((0.0..=1.0).contains(&rate), "invalid catcher sample rate");
        self.listeners().last_mut().unwrap().rate = rate;
        self
    }
}

impl<F: Future> Future for CatchFuture<F> {
    type Output = F::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let _restore = enter_catchers(this.stack, this.started);
        ctx::poll_inner(this.future, cx)
    }
}
