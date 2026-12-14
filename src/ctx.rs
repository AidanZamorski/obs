//! Ambient context tree (`ProcessBase → Request/Item → Optional Child`) and unified
//! async/thread propagation.
//!
//! ## Mental Model: One Context Tree
//!
//! ```text
//! [Process Base Context]        <-- set once in main() via setup::Builder::base_local
//!   │  component = "api", ecs.task_id = "task-9f8e7d", region = "us-east-1"
//!   │
//!   ├── [HTTP Request #1]       <-- obs::with_context(...) or wire::extract(&hdrs).run(...)
//!   │     pokemon.request.id = "req-1", pokemon.trainer.id = "ash", auth.method = "mtls"
//!   │     └── [Optional Child]  <-- nested obs::with_context(...)
//!   │           fallback.reason = "cache_miss"   (shadows parent; pops when block ends)
//!   │
//!   └── [SQS Message #2]        <-- wire::extract(&sqs_attrs).run(...)
//!         pokemon.request.id = "req-9", pokemon.trainer.id = "misty"
//! ```
//!
//! - **Long-lived services:** Set host/component metadata on the process base via
//!   `setup::Builder::base_local`; every request/item inherits it for logs & wide events
//!   without leaking it over the wire.
//! - **One-shot ECS `RunTask` batch jobs:** Run `wire::extract(&ProcessEnv).run(...)` once
//!   in `main()` so upstream propagated keys flow into every log, record, and outbound hop.
//! - **Detached background jobs:** [`with_fresh_context`] detaches from the current request
//!   and catchers while retaining process base fields, routing, and any active test harness.
//!
//! ## Propagation Cheat Sheet
//!
//! | Boundary | Propagation |
//! |---|---|
//! | `.await`, `join!`, `select!`, `FuturesUnordered` | **Automatic** during every poll and drop |
//! | Tokio tasks & blocking work | `obs::spawn`, `obs::JoinSet`, `obs::spawn_blocking` |
//! | OS thread | [`spawn_thread`] |
//! | Worker channel / callback | Send [`ContextHandle::capture`] and call [`ContextHandle::in_scope`] |
//! | Third-party executors | Wrap the future with [`in_current`] |
//!
//! ## Under the Hood (Decoupled from `tracing`)
//!
//! 1. **Pure `obs` storage:** Active frames live in `obs`'s own `thread_local!` only while
//!    polling or dropping (`PinnedDrop`), so cancellation-time drop guards still see request
//!    context and catchers—and `RUST_LOG` filters can never drop IDs or metrics.
//! 2. **Lock-free reads & lazy JSON cache:** Writes copy-on-write an `Arc<Bag>` and bump a
//!    generation counter; JSON logs lazily cache the pre-serialized context fragment per
//!    frame (0 allocations on quiet requests and 0 allocations on warmed log lines).
//! 3. **Enforce with Clippy:** Copy `clippy.example.toml` into `clippy.toml` to ban raw
//!    `tokio::spawn`, `spawn_blocking`, `JoinSet::spawn`, `std::thread::spawn`, and
//!    `ServiceMetrics::sink`.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt::Display;
use std::future::Future;
use std::pin::Pin;
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};
#[cfg(feature = "setup")]
use std::sync::{OnceLock, atomic::AtomicU64};
use std::task::{Context, Poll};

use parking_lot::Mutex;
use pin_project_lite::pin_project;
use smallvec::SmallVec;
use tracing::{Dispatch, Span, dispatcher};

use crate::{metrics::Stack, wire::WirePrefix};

pub(crate) type Fields = BTreeMap<String, String>;

#[derive(Default, Clone)]
struct Bag {
    local: Fields,
    propagated: Fields,
}

/// Each writer updates only its own frame. A snapshot pins the current bags
/// without keeping any frame locked while formatting or calling an observer.
#[derive(Default)]
pub(crate) struct Frame {
    parent: Option<Arc<Frame>>,
    bag: Mutex<Arc<Bag>>,
    #[cfg(feature = "setup")]
    generation: AtomicU64,
    #[cfg(feature = "setup")]
    json: Mutex<Option<Arc<CachedJson>>>,
    // 0 = inherit, 1 = explicitly off, 2 = explicitly on. Sampled-out
    // emissions can check the flag without acquiring a lock or cloning an Arc.
    force: AtomicU8,
    #[cfg(feature = "testing")]
    pub(crate) test: Option<Arc<crate::setup::Runtime>>,
}

impl Frame {
    fn update(&self, change: impl FnOnce(&mut Bag)) {
        let mut bag = self.bag.lock();
        change(Arc::make_mut(&mut bag));
        #[cfg(feature = "setup")]
        self.generation.fetch_add(1, Ordering::Release);
    }
}

#[cfg(feature = "setup")]
pub(crate) struct CachedJson {
    generations: SmallVec<[u64; 4]>,
    configured: bool,
    pub(crate) fields: crate::setup::JsonFields<String>,
}

#[derive(Clone, Default)]
pub(crate) struct State {
    pub(crate) frame: Option<Arc<Frame>>,
    pub(crate) stack: Option<Arc<Stack>>,
}

thread_local! {
    static ACTIVE: RefCell<State> = const { RefCell::new(State { frame: None, stack: None }) };
}

// Only internal, non-reentrant reads may run inside this borrow.
#[inline]
pub(crate) fn read<R>(f: impl FnOnce(&State) -> R) -> R {
    ACTIVE.with_borrow(f)
}

pub(crate) fn current() -> State {
    read(Clone::clone)
}

pub(crate) struct Restore(State);

impl Drop for Restore {
    fn drop(&mut self) {
        ACTIVE.replace(std::mem::take(&mut self.0));
    }
}

pub(crate) fn enter(state: State) -> Restore {
    Restore(ACTIVE.replace(state))
}

impl State {
    #[cfg(feature = "setup")]
    #[inline]
    pub(crate) fn runtime(&self) -> Option<&crate::setup::Runtime> {
        #[cfg(feature = "testing")]
        if let Some(test) = self.frame.as_ref().and_then(|f| f.test.as_deref()) {
            return Some(test);
        }
        crate::setup::PROCESS.get()
    }

    pub(crate) fn prefix(&self) -> WirePrefix {
        #[cfg(feature = "setup")]
        if let Some(runtime) = self.runtime() {
            return runtime.prefix;
        }
        WirePrefix::new("obs")
    }

    fn frames(&self) -> impl Iterator<Item = &Frame> {
        std::iter::successors(self.frame.as_deref(), |frame| frame.parent.as_deref())
    }

    pub(crate) fn forced(&self) -> bool {
        self.frames()
            .find_map(|f| match f.force.load(Ordering::Relaxed) {
                0 => None,
                n => Some(n == 2),
            })
            .unwrap_or(false)
    }

    pub(crate) fn snapshot(&self) -> Snapshot {
        Snapshot {
            bags: self
                .frames()
                .map(|frame| frame.bag.lock().clone())
                .collect(),
            #[cfg(feature = "setup")]
            base: self.runtime().map(|rt| rt.base.clone()),
            #[cfg(not(feature = "setup"))]
            base: None,
            prefix: self.prefix(),
        }
    }

    #[cfg(feature = "setup")]
    pub(crate) fn json_properties(&self) -> Option<Arc<CachedJson>> {
        // A frame's parent chain is immutable. Process setup can happen
        // after the first log, but a configured runtime never changes.
        let configured = self.runtime().is_some();
        let generations = || self.frames().map(|f| f.generation.load(Ordering::Acquire));
        let build = || {
            Arc::new(CachedJson {
                // Read versions BEFORE pinning bags. A racing write can only
                // force a rebuild, never tag an old bag with a newer version.
                generations: generations().collect(),
                configured,
                fields: self.snapshot().properties().into(),
            })
        };
        let Some(frame) = &self.frame else {
            static BASE: OnceLock<Arc<CachedJson>> = OnceLock::new();
            return configured.then(|| BASE.get_or_init(build).clone());
        };
        let mut cache = frame.json.lock();
        if let Some(hit) = cache.as_ref()
            && hit.configured == configured
            && generations().eq(hit.generations.iter().copied())
        {
            return Some(hit.clone());
        }
        let fresh = build();
        *cache = Some(fresh.clone());
        Some(fresh)
    }

    fn child(self, fresh: bool) -> Self {
        Self {
            frame: Some(Arc::new(Frame {
                #[cfg(feature = "testing")]
                test: self.frame.as_ref().and_then(|f| f.test.clone()),
                parent: if fresh { None } else { self.frame },
                ..Frame::default()
            })),
            stack: if fresh { None } else { self.stack },
        }
    }
}

pub(crate) struct Snapshot {
    bags: SmallVec<[Arc<Bag>; 4]>,
    base: Option<Arc<Fields>>,
    prefix: WirePrefix,
}

impl Snapshot {
    pub(crate) fn propagated(&self) -> BTreeMap<&str, &str> {
        let mut values = BTreeMap::new();
        for bag in self.bags.iter().rev() {
            for (k, v) in &bag.propagated {
                values.insert(k.as_str(), v.as_str());
            }
        }
        if values.get("force.sample") == Some(&"0") {
            values.remove("force.sample");
        }
        values
    }

    pub(crate) fn properties(&self) -> Fields {
        let mut values = self.base.as_deref().cloned().unwrap_or_default();
        for (k, v) in self.propagated() {
            values.insert(self.prefix.dot_key(k), v.to_owned());
        }
        for bag in self.bags.iter().rev() {
            values.extend(bag.local.clone());
        }
        values
    }
}

/// An immutable snapshot shared by all callbacks for one emission. Borrowing
/// from this view never holds a frame lock, even when another task writes.
#[derive(Clone, Copy)]
pub struct ContextView<'a>(pub(crate) &'a Snapshot);

impl<'a> ContextView<'a> {
    /// Look up the innermost value by canonical (unprefixed) key.
    pub fn get(&self, key: &str) -> Option<&'a str> {
        for bag in &self.0.bags {
            if let Some(value) = bag.local.get(key).or_else(|| bag.propagated.get(key)) {
                return Some(value);
            }
        }
        #[cfg(feature = "setup")]
        if let Some(base) = &self.0.base {
            return base.get(key).map(String::as_str);
        }
        None
    }

    /// Whether sampling was forced when this observation was dispatched.
    pub fn is_force_sampled(&self) -> bool {
        self.0
            .bags
            .iter()
            .find_map(|b| b.propagated.get("force.sample"))
            .is_some_and(|v| v == "1")
    }
}

// Pin::set drops the previous value in place. Finish inside the poll's
// existing scope on success, leaving PinnedDrop to handle cancellation.
pub(crate) fn poll_inner<F: Future>(
    mut future: Pin<&mut Option<F>>,
    cx: &mut Context<'_>,
) -> Poll<F::Output> {
    let result = future
        .as_mut()
        .as_pin_mut()
        .expect("polled after completion")
        .poll(cx);
    if result.is_ready() {
        future.set(None);
    }
    result
}

pin_project! {
    struct ScopedFuture<F> {
        state: State,
        #[pin]
        future: Option<F>,
    }

    impl<F> PinnedDrop for ScopedFuture<F> {
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            if this.future.is_some() {
                let _restore = enter(std::mem::take(this.state));
                this.future.set(None);
            }
        }
    }
}

impl<F: Future> Future for ScopedFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let _restore = enter(this.state.clone());
        poll_inner(this.future, cx)
    }
}

fn scoped<F>(state: State, fut: F) -> ScopedFuture<F> {
    ScopedFuture {
        state,
        future: Some(fut),
    }
}

/// Open a child frame under the request active on first poll.
///
/// ```
/// # async fn example() {
/// obs::with_context(async {
///     obs::set_propagated("request.id", "r42");
///     obs::with_context(async {
///         obs::set_local("branch", "fallback");
///         assert_eq!(obs::get("request.id").as_deref(), Some("r42"));
///     }).await;
///     assert_eq!(obs::get("branch"), None);
/// }).await;
/// # }
/// ```
pub async fn with_context<F: Future>(fut: F) -> F::Output {
    scoped(current().child(false), fut).await
}

/// Detach from request keys, force-sampling and catchers. Process base fields,
/// routing and the active test harness are retained. Tracing spans have their
/// own lexical lifetime.
pub async fn with_fresh_context<F: Future>(fut: F) -> F::Output {
    scoped(current().child(true), fut).await
}

pub(crate) fn populate(mut values: Fields) {
    if let Some(v) = values.remove("force.sample") {
        set_force_sample(matches!(v.as_str(), "1" | "true"));
    }
    if let Some(frame) = read(|s| s.frame.clone()) {
        frame.update(|bag| bag.propagated.extend(values));
    }
}

/// Set a key for logs, wide events and trusted outbound carriers. Use
/// dot-separated canonical names such as `request.id`. Outside a frame this
/// has no effect. The reserved `force.sample` key uses [`set_force_sample`].
pub fn set_propagated(key: &'static str, value: impl Display) {
    if let Some(frame) = read(|s| s.frame.clone()) {
        let value = value.to_string();
        if key == "force.sample" {
            set_force_sample(matches!(value.as_str(), "1" | "true"));
        } else {
            frame.update(|bag| {
                bag.propagated.insert(key.into(), value);
            });
        }
    }
}

/// Set an unprefixed property visible in this process only. Outside a frame
/// this has no effect. Use child frames for concurrent branch-local values.
pub fn set_local(key: &'static str, value: impl Display) {
    if let Some(frame) = read(|s| s.frame.clone()) {
        let value = value.to_string();
        frame.update(|bag| {
            bag.local.insert(key.into(), value);
        });
    }
}

/// Bypass rate filters for this request and propagate the decision to trusted
/// downstream services. Passing `false` also masks a parent's `true`.
pub fn set_force_sample(enabled: bool) {
    if let Some(frame) = read(|s| s.frame.clone()) {
        frame.update(|bag| {
            bag.propagated.insert(
                "force.sample".into(),
                if enabled { "1" } else { "0" }.into(),
            );
            frame
                .force
                .store(if enabled { 2 } else { 1 }, Ordering::Relaxed);
        });
    }
}

/// Read the nearest explicit sampling decision, defaulting to `false`.
pub fn is_force_sampled() -> bool {
    read(State::forced)
}

/// Read the current key, searching child, parent and process base in order.
pub fn get(key: &str) -> Option<String> {
    ContextView(&read(State::snapshot))
        .get(key)
        .map(str::to_owned)
}

/// A transferable reference to the live frame, active catchers, tracing
/// dispatcher and span. Capture it on the producer side of a work queue.
///
/// ```
/// # async fn example() {
/// let job = (obs::ContextHandle::capture(), 42);
/// let (ctx, payload) = job;
/// let result = ctx.in_scope(async move { payload + 1 }).await;
/// assert_eq!(result, 43);
/// # }
/// ```
#[derive(Clone)]
pub struct ContextHandle {
    state: State,
    span: Span,
    dispatch: Dispatch,
}

pin_project! {
    struct InScopeFuture<F> {
        handle: ContextHandle,
        #[pin]
        future: Option<F>,
    }

    impl<F> PinnedDrop for InScopeFuture<F> {
        fn drop(this: Pin<&mut Self>) {
            let mut this = this.project();
            if this.future.is_some() {
                this.handle.run(|| this.future.set(None));
            }
        }
    }
}

impl<F: Future> Future for InScopeFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        this.handle.run(|| poll_inner(this.future, cx))
    }
}

impl ContextHandle {
    /// Capture the current propagation state without copying key strings.
    pub fn capture() -> Self {
        Self {
            state: current(),
            span: Span::current(),
            dispatch: dispatcher::get_default(Clone::clone),
        }
    }

    #[cfg(feature = "testing")]
    pub(crate) fn test(runtime: Arc<crate::setup::Runtime>, dispatch: Dispatch) -> Self {
        Self {
            state: State {
                frame: Some(Arc::new(Frame {
                    test: Some(runtime),
                    ..Frame::default()
                })),
                stack: None,
            },
            span: Span::none(),
            dispatch,
        }
    }

    fn run<R>(&self, f: impl FnOnce() -> R) -> R {
        let _restore = enter(self.state.clone());
        dispatcher::with_default(&self.dispatch, || self.span.in_scope(f))
    }

    /// Restore the captured state on every poll and on cancellation, even
    /// after a worker migration.
    pub fn in_scope<F: Future>(&self, fut: F) -> impl Future<Output = F::Output> + use<F> {
        InScopeFuture {
            handle: self.clone(),
            future: Some(fut),
        }
    }
}

/// Capture now and carry the active context into another executor.
pub fn in_current<F: Future>(fut: F) -> impl Future<Output = F::Output> {
    ContextHandle::capture().in_scope(fut)
}

/// Spawn an OS thread with the current frame, catchers and span.
pub fn spawn_thread<F, R>(f: F) -> std::thread::JoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let ctx = ContextHandle::capture();
    std::thread::spawn(move || ctx.run(f))
}

#[cfg(feature = "tokio")]
mod tasks {
    use super::*;
    use tokio::task::{JoinError, JoinHandle};

    #[cfg(feature = "dial9")]
    fn dial9() -> Option<dial9::Dial9TokioHandle> {
        read(|s| s.runtime()?.dial9.clone())
    }

    /// Spawn a Tokio task carrying the frame, catchers and tracing span.
    /// A configured dial9 handle also tracks the spawned future.
    #[track_caller]
    pub fn spawn<F>(fut: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let fut = in_current(fut);
        #[cfg(feature = "dial9")]
        if let Some(handle) = dial9() {
            return handle.spawn(fut);
        }
        tokio::spawn(fut)
    }

    /// Run blocking work with the caller's propagation state.
    pub fn spawn_blocking<F, R>(f: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let ctx = ContextHandle::capture();
        tokio::task::spawn_blocking(move || ctx.run(f))
    }

    /// A Tokio task set that captures propagation state at each spawn.
    /// Dropping the set aborts its remaining async tasks.
    pub struct JoinSet<T>(tokio::task::JoinSet<T>);

    impl<T> Default for JoinSet<T> {
        fn default() -> Self {
            Self::new()
        }
    }

    impl<T> JoinSet<T> {
        /// Create an empty set.
        pub fn new() -> Self {
            Self(tokio::task::JoinSet::new())
        }

        /// Spawn a future with the current frame, catchers and span.
        #[track_caller]
        pub fn spawn<F>(&mut self, fut: F)
        where
            F: Future<Output = T> + Send + 'static,
            T: Send + 'static,
        {
            let fut = in_current(fut);
            #[cfg(feature = "dial9")]
            if let Some(handle) = dial9() {
                handle.spawn_with(fut, |f| self.0.spawn(f));
                return;
            }
            self.0.spawn(fut);
        }

        /// Spawn blocking work with the caller's context.
        pub fn spawn_blocking<F>(&mut self, f: F)
        where
            F: FnOnce() -> T + Send + 'static,
            T: Send + 'static,
        {
            let ctx = ContextHandle::capture();
            self.0.spawn_blocking(move || ctx.run(f));
        }

        /// Wait for the next completion, or return `None` for an empty set.
        pub async fn join_next(&mut self) -> Option<Result<T, JoinError>>
        where
            T: 'static,
        {
            self.0.join_next().await
        }

        /// Request cancellation of every task. Running blocking calls continue.
        pub fn abort_all(&mut self)
        where
            T: 'static,
        {
            self.0.abort_all()
        }

        /// Number of tasks left to join.
        pub fn len(&self) -> usize {
            self.0.len()
        }

        /// Whether all tasks have been joined.
        pub fn is_empty(&self) -> bool {
            self.0.is_empty()
        }
    }
}

#[cfg(feature = "tokio")]
pub use tasks::{JoinSet, spawn, spawn_blocking};
