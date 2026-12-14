//! A sidecar, a library, a store, a handler and a service sharing one context.

use metrique::unit_of_work::metrics;
use metrique_aggregation::{aggregate, histogram::Histogram, value::Sum};
use obs::testing::TestHarness;
use obs::wire::{self, Extractor, Injector, WirePrefix};
use obs::{CatchExt, ExternalMetric, JoinSet, TracingJsonConfig, catch, route, setup};
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tracing::Instrument;
pub const REQUEST_ID: &str = "request.id";
pub const TRAINER_ID: &str = "trainer.id";

/// HTTP boundary adapter: formats `"request.id"` as `pokemon-request-id`, strips ALL
/// `pokemon-*` headers on `clear_prefix`, and guards against CR/LF header injection.
pub struct HttpHeaders(HashMap<String, String>);

impl Injector for HttpHeaders {
    fn clear_prefix(&mut self, prefix: WirePrefix) {
        let p = prefix.http_prefix();
        self.0
            .retain(|k, _| !k.to_ascii_lowercase().starts_with(&p));
    }
    fn set(&mut self, prefix: WirePrefix, canonical_key: &str, value: &str) {
        if !value.contains(['\r', '\n']) {
            self.0
                .insert(prefix.http_header(canonical_key), value.to_owned());
        }
    }
}
impl Extractor for HttpHeaders {
    fn get(&self, prefix: WirePrefix, canonical_key: &str) -> Option<&str> {
        self.0
            .get(&prefix.http_header(canonical_key))
            .map(String::as_str)
    }
    fn visit_prefix(&self, prefix: WirePrefix, visit: &mut dyn FnMut(&str, &str)) {
        let p = prefix.http_prefix();
        for (k, v) in &self.0 {
            if let Some(rest) = k.to_ascii_lowercase().strip_prefix(&p) {
                visit(&rest.replace('-', "."), v);
            }
        }
    }
}

/// ECS / child-process env-var adapter: formats `"request.id"` as `POKEMON_REQUEST_ID`
/// and strips stale inherited `POKEMON_*` vars without touching `PATH` or `AWS_REGION`.
pub struct EcsEnvVars(HashMap<String, String>);

impl Injector for EcsEnvVars {
    fn clear_prefix(&mut self, prefix: WirePrefix) {
        let p = prefix.env_prefix();
        self.0.retain(|k, _| !k.starts_with(&p));
    }
    fn set(&mut self, prefix: WirePrefix, canonical_key: &str, value: &str) {
        if !value.contains('\0') {
            self.0
                .insert(prefix.env_var(canonical_key), value.to_owned());
        }
    }
}

/// Sidecar wrapping an untrusted container -> centralized internal proxy:
/// 1. Do NOT call `wire::extract` on the untrusted container's headers.
/// 2. Run under the sidecar's own authoritative context (`sandbox.id`, etc.).
/// 3. `wire::inject` wipes ALL forged `pokemon-*` headers first, then writes real keys.
async fn sidecar_forward_from_untrusted_container(
    sandbox_id: &str,
    outbound_headers: &mut HttpHeaders,
) {
    obs::with_context(async {
        obs::set_propagated("sandbox.id", sandbox_id);
        wire::inject(outbound_headers);
    })
    .await;
}

// A library exposes the observations its callers can collect. Sum and
// Histogram are native metrique-aggregation strategies.
#[aggregate(ref)]
#[metrics(rename_all = "PascalCase")]
#[derive(Clone)]
pub struct DdbAttempt {
    #[aggregate(key)]
    table: &'static str,
    #[aggregate(strategy = Sum)]
    attempts: u64,
    #[aggregate(strategy = Histogram<Duration>)]
    latency: Duration,
}

async fn ddb_get_item(key: &str) -> String {
    let start = Instant::now();
    tokio::task::yield_now().await;
    obs::emit(|| DdbAttempt {
        table: "teams",
        attempts: 1,
        latency: start.elapsed(),
    });
    key.to_string()
}

#[metrics]
#[derive(Clone)]
struct AuthVerification {
    issuer: &'static str,
    valid: bool,
}

async fn verify_auth() -> &'static str {
    obs::emit(|| AuthVerification {
        issuer: "cognito",
        valid: true,
    });
    "ash"
}

struct HashBatch {
    bytes: usize,
}

fn hash_chunks(chunks: &[&[u8]]) -> u64 {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    let mut bytes = 0;
    for chunk in chunks {
        chunk.hash(&mut hasher);
        bytes += chunk.len();
    }
    obs::emit(|| HashBatch { bytes });
    hasher.finish()
}

// The store observes raw calls and emits both its own wide event and a
// higher-level observation for callers that do not depend on its database.
struct TeamLoadSummary {
    branch: &'static str,
    size: usize,
}

#[metrics(rename_all = "PascalCase")]
struct StoreEvent {
    branch: &'static str,
    attempts: u64,
}

async fn load_branch(branch: &'static str, keys: &[&str]) -> Vec<String> {
    let calls = catch::Aggregate::<DdbAttempt>::new();
    let mut record = StoreEvent {
        branch,
        attempts: 0,
    }
    .append_on_drop(obs::sink().namespace("PokemonService/TeamStore"));
    let mut team = Vec::new();
    async {
        tracing::info!(keys = keys.len(), "loading team");
        for key in keys {
            team.push(ddb_get_item(key).await);
        }
    }
    .catch_into(&calls)
    .await;
    record.attempts = calls.count();
    obs::emit(|| TeamLoadSummary {
        branch,
        size: team.len(),
    });
    team
}

#[metrics(rename_all = "PascalCase")]
struct GetTeamMetrics {
    operation: &'static str,
    team_size: usize,
    #[metrics(flatten, exact_prefix = "Auth.")]
    auth: catch::One<AuthVerification>,
    #[metrics(flatten, exact_prefix = "PrimaryDdb.")]
    primary: catch::Aggregate<DdbAttempt>,
    #[metrics(flatten, exact_prefix = "FallbackDdb.")]
    fallback: catch::Aggregate<DdbAttempt>,
}

async fn handle_get_team(headers: &HttpHeaders) -> Vec<String> {
    wire::extract(headers)
        .run(async {
            let mut req = GetTeamMetrics {
                operation: "GetTeam",
                team_size: 0,
                auth: catch::One::new(),
                primary: catch::Aggregate::new(),
                fallback: catch::Aggregate::new(),
            }
            .append_on_drop(obs::sink());
            let _hold = req.flush_guard();
            let trainer = verify_auth().catch_into(&req.auth).await;
            obs::set_propagated(TRAINER_ID, trainer);
            obs::set_local("auth.method", "jwt");
            let team = load_branch("primary", &["pikachu", "bulbasaur"])
                .instrument(tracing::info_span!("load_branch", branch = "primary"))
                .catch_into(&req.primary)
                .catch_on(|attempt: &DdbAttempt, _| {
                    tracing::debug!(table = attempt.table, "sampled lookup")
                })
                .sample(0.1)
                .catch_on(|summary: &TeamLoadSummary, _| {
                    tracing::info!(summary.branch, summary.size, "branch complete");
                })
                .await;
            obs::with_context(async {
                obs::set_local("fallback.reason", "cache_miss");
                load_branch("fallback", &["squirtle"])
                    .catch_into(&req.fallback)
                    .consume()
                    .await;
            })
            .await;
            let mut tasks = JoinSet::new();
            for shard in 0..2 {
                tasks.spawn(async move { hash_chunks(&[b"team", &[shard]]) });
            }
            while let Some(hash) = tasks.join_next().await {
                hash.unwrap();
            }
            obs::spawn(async {
                let mut env = EcsEnvVars(HashMap::new());
                wire::inject(&mut env);
                assert_eq!(env.0["POKEMON_TRAINER_ID"], "ash");
                let mut external = HttpHeaders(HashMap::new());
                wire::strip(&mut external);
                metrics::counter!("team.fetched").increment(1);
            })
            .await
            .unwrap();
            req.team_size = team.len();
            team
        })
        .await
}

#[tokio::main]
async fn main() -> Result<(), setup::SetupError> {
    let _guard = setup::Builder::new("PokemonService")
        .base_local("component", "api")
        .base_local("region", "us-east-1")
        .prefix("pokemon")
        .route::<DdbAttempt>(
            route::aggregate("PokemonService/SdkAgg", Duration::from_secs(60))
                .with_max_cardinality(128),
        )
        .route::<DdbAttempt>(route::standalone("PokemonService/SdkRaw", 0.01))
        .route::<AuthVerification>(route::standalone("PokemonService/Auth", 1.0))
        .route::<HashBatch>(route::sampled(
            0.1,
            route::custom(|batch: &HashBatch, _| {
                tracing::info!(bytes = batch.bytes, "hashed batch");
            }),
        ))
        .bridge_metrics_rs()
        .route::<ExternalMetric>(route::custom(|m: &ExternalMetric, _| {
            tracing::info!(name = m.name, "facade metric")
        }))
        .ignore::<TeamLoadSummary>()
        .tracing_json(TracingJsonConfig::default())
        .metrics_sink(setup::MetricsSinkConfig::emf_stdout("PokemonService"))
        .dial9_current()
        .install()?;

    let mut headers = HttpHeaders(HashMap::from([(
        "pokemon-future-key".into(),
        "forged".into(),
    )]));
    sidecar_forward_from_untrusted_container("sandbox-7", &mut headers).await;
    assert!(!headers.0.contains_key("pokemon-future-key"));
    let prefix = WirePrefix::new("pokemon");
    headers.set(prefix, REQUEST_ID, "req-42");
    headers.set(prefix, "force.sample", "1");
    let team = handle_get_team(&headers).await;
    let (replay, report) = TestHarness::new()
        .base_local("component", "api")
        .prefix("pokemon")
        .route::<DdbAttempt>(route::standalone("PokemonService/SdkRaw", 1.0))
        .ignore::<HashBatch>()
        .ignore::<TeamLoadSummary>()
        .ignore::<ExternalMetric>()
        .run(handle_get_team(&headers))
        .await;
    assert_eq!(team, replay);
    assert_eq!(report.standalone_events().len(), 2);
    assert!(
        report.unrouted_metrics().is_empty(),
        "{}",
        report.contract_snapshot()
    );
    Ok(())
}
