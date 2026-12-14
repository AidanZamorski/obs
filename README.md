# obs

`obs` carries request identifiers, tracing spans and typed metric collectors across Rust tasks. Libraries emit ordinary Rust values. A service can collect them into a request's metrique event, route them to a separate stream, or do both.

Run the [usage tour](examples/usage_tour.rs) to see a sidecar sanitize headers, two store branches collect calls, and a handler publish correlated logs and EMF. The tour also replays the handler under an isolated test harness.

```sh
cargo run --example usage_tour --all-features
```

## Choose features

The crate uses Rust 2024 and Rust 1.93. For a sibling service using the local checkout, start with the following dependencies.

```toml
[dependencies]
obs = { path = "../obs", features = ["tokio", "emf"] }
metrique = { version = "0.1.34", default-features = false }
metrique-aggregation = "0.1.20"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
tracing = "0.1"

[dev-dependencies]
obs = { path = "../obs", features = ["testing"] }
```

| Feature | What it enables |
| --- | --- |
| No features | Context, wire helpers, OS threads, lazy emission, catchers, `One` and native `ObsSink` |
| `aggregation` | `catch::Aggregate` for native `#[aggregate(ref)]` metrics |
| `tokio` | `spawn`, `spawn_blocking`, `JoinSet` |
| `setup` | Process wiring, routes, JSON tracing, stream and sink support, `aggregation` |
| `emf` | `setup` plus the CloudWatch EMF formatter and stdout helper |
| `testing` | `setup`, metrique test utilities and an isolated harness |
| `metrics-rs` | External update types and, with `setup`, the metrics 0.24 recorder |
| `dial9` | `tokio`, `setup`, runtime tracking, tracing intervals and metrique trace output |

The default build depends on the metrique core traits. The published `metrique-aggregation 0.1.20` and `metrique 0.1.34` pull in Tokio, tracing-subscriber and metrics even with their default features disabled. Native aggregation therefore has a separate feature. Use `cargo tree --no-default-features -e normal` to inspect the library graph without test dependencies.

## From library call to request record

The library emits an observation only when at least one listener accepts it. A sampling decision happens before the closure runs. Put business logic outside the closure.

```rust
use metrique::unit_of_work::metrics;
use metrique_aggregation::{aggregate, value::Sum};
use obs::{CatchExt, MetricsSinkConfig, TracingJsonConfig, catch, route, setup};
use std::time::Duration;

#[aggregate(ref)]
#[metrics(rename_all = "PascalCase")]
#[derive(Clone)]
pub struct Lookup {
    #[aggregate(key)]
    table: &'static str,
    #[aggregate(strategy = Sum)]
    calls: u64,
}

async fn lookup() {
    obs::emit(|| Lookup { table: "teams", calls: 1 });
}

#[metrics(rename_all = "PascalCase")]
struct Request {
    operation: &'static str,
    #[metrics(flatten, exact_prefix = "Store.")]
    store: catch::Aggregate<Lookup>,
}

#[tokio::main]
async fn main() -> Result<(), setup::SetupError> {
    let _guard = setup::Builder::new("Teams")
        .base_local("component", "api")
        .prefix("pokemon")
        .tracing_json(TracingJsonConfig::default())
        .metrics_sink(MetricsSinkConfig::emf_stdout("Teams"))
        .route::<Lookup>(route::aggregate("Teams/Totals", Duration::from_secs(60)))
        .route::<Lookup>(route::standalone("Teams/Calls", 0.01))
        .install()?;

    obs::with_context(async {
        let req = Request { operation: "GetTeam", store: catch::Aggregate::new() }
            .append_on_drop(obs::sink());
        obs::set_propagated("request.id", "req-42");
        tracing::info!("fetching team");
        lookup().catch_into(&req.store).await;
        assert_eq!(req.store.count(), 1);
    }).await;
    Ok(())
}
```

The log and request row both carry `pokemon.request.id = "req-42"`. The request row has `Store.Calls = 1`. The process rollup groups by table and carries only base properties. The raw route independently samples each call.

* `#[metrics(flatten, exact_prefix = "Store.")]` preserves a literal dot. The metrique macro uses `prefix` for inflection and rejects dots there.
* A request `catch::Aggregate<T>` merges all observations into one O(1)-memory summary (no key cap needed). Process rollups (`route::aggregate`) emit one row per key and default to 256 keys per interval (`.with_max_cardinality(n)`).
* `catch::One<T>` preserves the first value, counts extras in `.overflow()` and omits empty fields. Neither slot borrows the parent across an await. On cancellation, drop guards can still log with the request context and emit into the active catchers.
* Chain `.catch_on(|event: &Lookup, view| ...)` for custom behavior. The first catcher in a chain runs first. `.sample(rate)` and `.consume()` apply to the preceding catcher. A selected consuming catcher stops later catchers and process routes. Forced sampling bypasses rate filters.
* A plain Rust struct needs no metrique traits for `emit`, `catch_on` or `route::custom`. Native aggregation closes a clone because the macro implements `MergeRef` on the generated closed entry.

## Propagation and trust

| Scope | Set with | Appears on the wire |
| --- | --- | --- |
| Process | `Builder::base_local` | Never |
| Request, propagated | `set_propagated` | Yes |
| Request, local | `set_local` | Never |
| Span | `tracing::info_span!` | Never |

Open a frame with `with_context` or `wire::extract(&trusted).run(...)`. Child frames shadow parent keys. Normal awaits and joined futures inherit the active frame. New tasks share it through `obs::spawn`, `obs::JoinSet`, `obs::spawn_blocking` and `obs::spawn_thread`. Use `in_current` for another executor or pass `ContextHandle::capture()` through a queue and call `.in_scope(job)` on the worker. For a janitor use `with_fresh_context` to retain only base metadata and routing. Banning raw `tokio::spawn`, `spawn_blocking`, `JoinSet::spawn`, `std::thread::spawn`, and `ServiceMetrics::sink` in your service's `clippy.toml` helps enforce these boundaries.

Implement `wire::Injector` and `wire::Extractor` on a carrier. With prefix `pokemon`, a canonical `request.id` becomes `pokemon-request-id` in HTTP, `POKEMON_REQUEST_ID` in an environment and `pokemon.request.id` in message attributes. Use lowercase dot-separated keys for reversible mappings.

At an untrusted edge mint a new identifier. Use `extract_key` to inspect an individual input and validate it before use. A forwarding sidecar should call `inject` under its own context. Its `clear_prefix` implementation must remove **all** reserved entries, including mixed-case headers and unknown keys. Use `strip` for a third party. Trusted extraction accepts up to 32 pairs with nonempty keys and at most 256 bytes per key and value. Check `dropped_count()` for rejected pairs. Trusted peers can propagate `force.sample` using `1` or `true`.

## Outputs and shutdown

`metrics_sink` accepts an existing `EntryIoStream`, a `BoxEntrySink` or a `MetricsSinkConfig`. Use `MetricsSinkConfig::by_namespace(default, |ns| ...)`, `emf_stdout(default)`, or `emf_stdout_with_dimensions(default, dims)` whenever routes or `obs::sink().namespace(...)` use distinct namespaces—all namespaces share a single bounded background worker thread. Passing a fixed single stream rejects mismatched route namespaces at `install()` and logs a warning if `.namespace(...)` is called at runtime.

Acquire `obs::sink()` at handler start. The sink remembers the live frame until the closed entry is appended. Native `flush_guard()` and `Slot` with `OnParentDrop::Wait` retain their normal behavior. For manual one-off output, call `obs::sink().record(metric)` (or `.append(entry)` for pre-closed writer entries). Entry fields win over injected properties. For logs, `.tracing_json(...)` applies `RUST_LOG` (defaulting to `"info"`, overridable with `.with_filter(...)`), and event fields win over inner spans, outer spans, local keys, propagated keys and base fields, in that order.

Install once and keep the guard alive until all requests and delayed slots finish. Dropping it drains process aggregates and output queues. A service with a custom subscriber can use `registry().with(obs::setup::tracing_layer())` in place of `.tracing_json(...)`. The layer writes JSON to stdout or a custom `.with_writer(writer)` destination. It also restores missing context for third-party instrumented spans.

Each JSON line includes the tracing `target`, also available in `RecordedLog.fields["target"]`. A frame caches its serialized context on the first log line. The next log after a write to that frame or any ancestor rebuilds the cache.

The optional metrics recorder emits `ExternalMetric` updates with owned names and labels. Counter values are deltas, gauges report their new value, and histograms emit each sample. Register only bounded sets of names and labels. Like the tracing global, the metrics recorder is process-wide.

### dial9

Start the traced runtime before installing obs, for example with `#[dial9::main]` or `Dial9HandleTokioExt::attach_tokio_runtime`. In the application, enable the `tokio` and `metrique-sink` features on dial9. For Tokio's unstable task hooks and frame pointers, use the following application build settings.

```toml
[build]
rustflags = ["--cfg", "tokio_unstable", "-C", "force-frame-pointers=yes"]
```

Call `.dial9_current()` from the traced runtime. Alternatively, pass a `Dial9TokioHandle` to `.dial9(handle)` for spawning. Recording uses the separate current `Dial9Handle`. With an externally owned recorder, drop the obs guard first and then shut the recorder down. Pass an owned recorder to `.dial9_recorder(recorder)` to include that shutdown in the guard.

The subscriber records active span intervals as dial9 trace events. `Dial9Stream::tee` receives the native entry descriptors and start-time task context. Dynamic properties are materialized on the output leg, after removal of dial9 fields. For already boxed sinks, obs feeds the trace stream separately. dial9 skips entries lacking static descriptors. Those entries still reach the configured metrics destination.

## Test the contract

Run handlers inside `testing::TestHarness::new().prefix("pokemon").run(handler).await`. It returns the handler result and a report with structured logs, wide and standalone events, emission counts and unrouted type names. It installs no global sink, recorder or subscriber. Join spawned work before returning. Assert `report.unrouted_metrics().is_empty()` in contract tests and compare `report.contract_snapshot()` for stable field and routing checks.

```sh
cargo test --all-features
cargo clippy --all-targets --all-features -- -D warnings
cargo doc --no-deps --all-features
```
