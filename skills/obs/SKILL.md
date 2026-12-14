---
name: obs
description: Use the `obs` Rust crate for request context propagation, wire header/env sanitization, structured JSON logs, native `metrique` wide events, ambient library metrics, `dial9` flight recording, and isolated observability tests.
---

# Using `obs`

## 1. Cargo Features

```toml
# Shared library crates (zero runtime/subscriber bloat):
obs = { path = "../obs" } # add `features = ["aggregation"]` if exporting/catching `Aggregate<T>`

# Service binaries:
obs = { path = "../obs", features = ["tokio", "emf"] } # add "dial9" and/or "metrics-rs" as needed

# Dev-dependencies:
obs = { path = "../obs", features = ["testing"] }
```

In your service's `clippy.toml`, add `disallowed-methods` for `tokio::spawn`, `tokio::task::spawn_blocking`, `tokio::task::JoinSet::spawn`, `tokio::task::JoinSet::spawn_blocking`, `std::thread::spawn`, and `metrique::writer::GlobalEntrySink::sink`.

## 2. Startup (`main.rs`)

Configure once and hold `_guard` through graceful shutdown:

```rust
let _guard = obs::setup::Builder::new("MyService")
    .base_local("component", "api")           // host/component local keys (never on wire)
    .prefix("acme")                           // logs/EMF: `acme.request.id`, HTTP: `acme-request-id`, env: `ACME_REQUEST_ID`
    .tracing_json(obs::TracingJsonConfig::default()) // uses RUST_LOG (default "info"); override via `.with_filter(...)`
    .metrics_sink(obs::MetricsSinkConfig::emf_stdout("MyService")) // or `emf_stdout_with_dimensions` / `by_namespace` (1 worker thread)
    .route::<DdbAttempt>(obs::route::aggregate("MyService/SdkAgg", Duration::from_secs(60)))
    .route::<DdbAttempt>(obs::route::standalone("MyService/SdkRaw", 0.01))
    .route::<RawOp>(obs::route::sampled(0.1, obs::route::custom(|op, ctx| { /* custom backend */ })))
    .ignore::<InternalSummary>()
    .dial9_current()                          // when binary uses `#[dial9::main]` + `tokio_unstable`
    .install()?;
```

For a custom `tracing_subscriber` stack, add `.with(obs::setup::tracing_layer())` instead of `.tracing_json(...)`.

## 3. Context & Propagation

- **Open a frame** at ingress: `obs::with_context(async { ... }).await` (or `obs::wire::extract(&trusted_carrier).run(async { ... }).await`). Nest `with_context` for branch-scoped keys; use `obs::with_fresh_context` for detached background jobs.
- **Set keys inline** (dot-separated lowercase `&'static str`):
  - `obs::set_propagated("request.id", id)` — logs + wide events + wire (`acme.request.id`).
  - `obs::set_local("auth.method", "jwt")` — logs + wide events only (never on wire).
  - `obs::set_force_sample(true)` — bypasses sampling across this request and trusted downstream hops.
  - Use plain `tracing::info_span!("op", shard = 4)` for temporary/per-subtask tags.
- **Propagate across boundaries:**
  - `.await` / `join!` / `select!` → automatic.
  - New tasks/threads → `obs::spawn`, `obs::spawn_blocking`, `obs::spawn_thread`, `obs::JoinSet`.
  - Channels/callbacks → `let ctx = obs::ContextHandle::capture();` then `ctx.in_scope(fut).await`.
  - Other executors → `obs::in_current(fut)`.

## 4. Wire Boundaries (`obs::wire`)

Implement `wire::Injector` (`clear_prefix`, `set`) and `wire::Extractor` (`get`, `visit_prefix`) using `WirePrefix` (`http_header`, `env_var`, `dot_key`).

- **Trusted internal hop (SQS / internal RPC / ECS):** `wire::inject(&mut out)` on send; `wire::extract(&in).run(fut)` on receive.
- **Untrusted edge / sidecar proxy:** **Do not call `wire::extract`.** Inspect a single header with `wire::extract_key("request.id", &in)` if needed, run under your own `obs::with_context`, and call `wire::inject(&mut out)` (which runs `clear_prefix` first to wipe all forged `acme-*` keys, known or unknown).
- **Third-party external egress:** call `wire::strip(&mut out)` if proxying headers.

## 5. Native `metrique` Wide Events & Ambient Library Metrics

- **Handlers:** Use native `metrique` and acquire **`obs::sink()` at handler start** (so `Dial9Context` and the live frame are captured upfront; final context keys are stamped on drop):
  ```rust
  #[metrics(rename_all = "PascalCase")]
  struct GetTeam {
      operation: &'static str,
      #[metrics(flatten, exact_prefix = "Auth.")]       // use `exact_prefix` for literal dots
      auth: obs::catch::One<AuthCheck>,                 // single non-aggregated metric (omitted if empty)
      #[metrics(flatten, exact_prefix = "PrimaryDdb.")]
      ddb: obs::catch::Aggregate<DdbAttempt>,           // repeated `#[aggregate(ref)]` metric
  }

  let mut req = GetTeam { operation: "GetTeam", auth: One::new(), ddb: Aggregate::new() }
      .append_on_drop(obs::sink());                     // `.namespace("MyService/Store")` or `.record(Event { .. })` for one-offs
  ```
- **Libraries:** Emit any `Send + Sync + 'static` struct in one lazy call (skipped in O(1) when unobserved or sampled out—keep business side effects outside the closure; accumulate tight CPU loops locally and emit once after the loop):
  ```rust
  obs::emit(|| DdbAttempt { table: "teams", attempts: 1, latency });
  ```
  Derive `#[metrics]` + `#[aggregate(ref)]` for multi-call libraries; plain `#[metrics]` suffices for one-shot events (`One<T>` / `route::standalone`).
- **Catching at call sites (`use obs::CatchExt;`):**
  ```rust
  let team = load_team()
      .catch_into(&req.ddb)                             // cancel-safe; propagates upward by default
      .catch_on(|a: &DdbAttempt, ctx| { /* ... */ }).sample(0.1)
      .await;
  ```
  Chain `.consume()` on a catcher only when an intermediary replaces raw events with its own emitted summary.

## 6. Testing (`obs::testing`)

`TestHarness` is parallel-safe, installs no globals, and silently drops unrouted metrics by default:

```rust
let (out, report) = obs::testing::TestHarness::new()
    .prefix("acme")
    .base_local("component", "api")
    .route::<DdbAttempt>(obs::route::standalone("MyService/SdkRaw", 1.0))
    .ignore::<InternalSummary>()
    .run(handle_request())
    .await;

assert!(report.unrouted_metrics().is_empty());
let _snapshot = report.contract_snapshot(); // deterministic diff for CI
```
