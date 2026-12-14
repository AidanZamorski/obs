//! # `obs` — Unified Context Propagation & Ambient Library Metrics
//!
//! Rust already has great individual observability crates—**`metrique`** for wide events,
//! **`tracing`** for structured logs and spans, and **`dial9`** for Tokio scheduler flight
//! recording—but none of them owns the request's shared execution context, and each has
//! different propagation rules.
//!
//! `obs` is the thin glue crate that fills that seam **without wrapping `metrique` or
//! `tracing` behind bespoke macros**:
//!
//! - **Compose, don't wrap:** Handlers write plain `metrique` `#[metrics]` structs with
//!   native `.append_on_drop(obs::sink())` (keeping `flush_guard()`, `Slot`, and
//!   `OnParentDrop::Wait`), and span-local tags stay plain `tracing::info_span!`.
//! - **Decoupled context core:** A lightweight `Arc` frame stack in `obs`'s own
//!   thread-local owns request/propagated IDs and metric catchers. `tracing` sits strictly
//!   on the outside as a JSON log layer + fallback bridge, so `RUST_LOG` filters can never
//!   silently drop IDs or metrics.
//! - **Two-tier metric discipline ("explicit at the top, ambient below"):**
//!   1. **Application handlers** record direct domain fields explicitly on their `metrique`
//!      wide-event struct.
//!   2. **Shared/deep libraries** emit plain structs blindly in one lazy line
//!      ([`emit`]`(|| DdbAttempt { .. })`)—no `Instrumented<T>` return tuples or `Slot<T>`
//!      parameters threaded through five layers of signatures, and **0 allocations** when
//!      unobserved or sampled out.
//!   3. **Callers and intermediaries** attach non-destructive [`CatchExt`] catchers
//!      (`.catch_into(&req.slot)`, `.catch_on(...)`, `.sample(rate)`, `.consume()`) to
//!      split calls into business branches, while process routes independently sample or
//!      aggregate the same observations.
//!   4. **Tight CPU loops** (e.g. 272 ns hashing) accumulate locally in plain variables and
//!      call [`emit`] once after the loop.
//!
//! ---
//!
//! ## Four Identifier Lifetimes
//!
//! | Lifetime | Set via | Lives until | Crosses HTTP / SQS / ECS? |
//! |---|---|---|---|
//! | **Host / Process base** | `setup::Builder::base_local` | Process exits | Never |
//! | **Propagated** | [`set_propagated`] / [`wire::extract`] | Context frame ends (and downstream) | **Yes** (under `Builder::prefix`) |
//! | **Request-local** | [`set_local`] | Context frame ends | Never |
//! | **Span-local** | Plain `tracing::info_span!` / `#[instrument]` | Span exits | Never |
//!
//! One startup prefix (e.g. `.prefix("pokemon")`) automatically renders dot-separated
//! propagated keys like `"request.id"` as `pokemon.request.id` in **both** JSON logs and
//! `metrique` EMF records, `pokemon-request-id` in HTTP headers, and `POKEMON_REQUEST_ID`
//! in environment variables.
//!
//! ---
//!
//! ## Mirrored Output: `tracing` JSON Logs & `metrique` EMF
//!
//! Because both streams share identical top-level field names, a single log query
//! (`` filter `pokemon.request.id` = "req-42" ``) returns the full chronological timeline
//! of logs, wide events, and standalone call records:
//!
//! ```json
//! // tracing::info!(sku = 13, "fetching team") inside info_span!("load_branch", branch = "primary"):
//! {
//!   "message": "fetching team", "sku": 13, "span": "load_branch", "branch": "primary",
//!   "level": "INFO", "target": "pokemon_service::handlers", "timestamp": 1797231600123,
//!   "component": "api", "ecs.task_id": "task-9f8e7d", "auth.method": "mtls",
//!   "pokemon.request.id": "req-42", "pokemon.trainer.id": "ash"
//! }
//!
//! // metrique EMF wide event from the same request (obs::ctx keys written as top-level properties):
//! {
//!   "_aws": { "Timestamp": 1797231600450, "CloudWatchMetrics": [/* ... */] },
//!   "Operation": "GetTeam", "TeamSize": 2, "PrimaryDdb.Attempts": 2, "Auth.Valid": true,
//!   "component": "api", "ecs.task_id": "task-9f8e7d", "auth.method": "mtls",
//!   "pokemon.request.id": "req-42", "pokemon.trainer.id": "ash"
//! }
//! ```
//!
//! ---
//!
//! ## Quickstart
//!
//! ### 1. Library code (one lazy line, zero `obs` traits required)
//! ```
//! use obs::{catch::One, CatchExt};
//!
//! #[derive(Clone)]
//! struct Lookup { table: &'static str }
//!
//! async fn fetch() {
//!     obs::emit(|| Lookup { table: "teams" });
//! }
//!
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! obs::with_context(async {
//!     obs::set_propagated("request.id", "r42");
//!     let first = One::new();
//!     fetch()
//!         .catch_into(&first)
//!         .catch_on(|lookup: &Lookup, ctx| {
//!             assert_eq!(ctx.get("request.id"), Some("r42"));
//!             assert_eq!(lookup.table, "teams");
//!         })
//!         .await;
//!     assert_eq!(first.get().map(|v: &Lookup| v.table), Some("teams"));
//! }).await;
//! # });
//! ```
//!
//! ### 2. Service startup & native `metrique` handler
//! Acquire [`sink`] **at handler start** so start-time `dial9` metadata and the live
//! request frame are captured upfront; keys added later via [`set_propagated`] /
//! [`set_local`] are stamped onto the record when the guard drops.
//!
//! ```no_run
//! # #[cfg(feature = "emf")]
//! # fn service() -> Result<(), obs::setup::SetupError> {
//! use metrique::unit_of_work::metrics;
//! use obs::setup::{Builder, MetricsSinkConfig, TracingJsonConfig};
//!
//! #[metrics(rename_all = "PascalCase")]
//! struct GetTeam { team_size: u64 }
//!
//! let _guard = Builder::new("Teams")
//!     .base_local("component", "api")
//!     .prefix("pokemon")
//!     .metrics_sink(MetricsSinkConfig::emf_stdout("Teams"))
//!     .tracing_json(TracingJsonConfig::default())
//!     .install()?;
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! obs::with_context(async {
//!     let mut event = GetTeam { team_size: 0 }.append_on_drop(obs::sink());
//!     obs::set_propagated("request.id", "r42");
//!     tracing::info!("fetching team");
//!     event.team_size = 2;
//! }).await;
//! # });
//! # Ok(()) }
//! ```
//!
//! ---
//!
//! ## Where `dial9` Sits (Zero `dial9` Imports in Business or Library Code)
//!
//! With the `dial9` feature enabled, boot the binary with `#[dial9::main]` (or
//! `Dial9HandleTokioExt::attach_tokio_runtime`) and call `.dial9_current()` (or
//! `.dial9_recorder(recorder)` for owned shutdown) in `setup::Builder`. That single call
//! wires:
//! 1. `obs::spawn` & `obs::JoinSet` → `dial9` tracked task spawning
//! 2. `setup::TracingLayer` → `ObsSpan` active-poll interval `TraceEvent`s
//! 3. `Dial9Stream::tee` wrapping the metrics sink + [`sink`] capturing `Dial9Context` at
//!    handler start (stripping internal `dial9.*` fields before writing EMF/metrics output)
//!
//! ## Modules & Cargo Features (Single Crate)
//!
//! | Module | Responsibility | Feature |
//! |---|---|---|
//! | [`ctx`] | Context tree (`ProcessBase → Request → Child`) & propagation | Default (`tokio` adds `spawn`, `spawn_blocking`, `JoinSet`) |
//! | [`wire`] | Boundary-agnostic serialization, extraction & spoof-stripping | Default |
//! | [`metrics`] | Lazy [`emit`], [`CatchExt`], `One`, `Aggregate`, native [`ObsSink`] | Default (`aggregation` adds `catch::Aggregate<T>`) |
//! | `setup` | Host base keys, routes, lazy-cached JSON logs, sinks & `dial9` | `setup` *(includes `aggregation`)*; `emf` adds EMF stdout helper |
//! | `testing` | Parallel-safe `TestHarness` & deterministic `contract_snapshot()` | `testing` *(includes `setup`)* |
//!
//! Additional opt-in features: `metrics-rs` (global `metrics 0.24` recorder bridge) and
//! `dial9` (includes `tokio` + `setup`). Default features pull **no** Tokio, subscriber,
//! or EMF crates so shared libraries stay minimal; `aggregation` is separate only because
//! `metrique-aggregation 0.1.20` unconditionally depends on Tokio and `tracing-subscriber`.
//!
//! See `examples/usage_tour.rs` for a complete runnable walkthrough of all five personas.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod ctx;
pub mod metrics;
#[cfg(feature = "setup")]
pub mod setup;
#[cfg(feature = "testing")]
pub mod testing;
pub mod wire;

pub use ctx::{
    ContextHandle, ContextView, get, in_current, is_force_sampled, set_force_sample, set_local,
    set_propagated, spawn_thread, with_context, with_fresh_context,
};
#[cfg(feature = "tokio")]
pub use ctx::{JoinSet, spawn, spawn_blocking};
pub use metrics::{CatchExt, CatchFuture, ObsSink, catch, emit, is_observed, sink};
#[cfg(feature = "metrics-rs")]
pub use metrics::{ExternalMetric, ExternalMetricKind};
#[cfg(feature = "setup")]
pub use setup::{MetricsSinkConfig, TracingJsonConfig, route};
