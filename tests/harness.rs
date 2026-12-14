#![cfg(all(feature = "testing", feature = "tokio"))]
use metrique::unit_of_work::metrics;
use obs::{route, testing::TestHarness};
use tracing::Instrument;

#[metrics]
#[derive(Clone)]
struct Row {
    count: u64,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn thirty_two_concurrent_harnesses_have_independent_routes_and_subscribers() {
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(32));
    let mut workers = tokio::task::JoinSet::new();
    for n in 0..32 {
        let barrier = barrier.clone();
        workers.spawn(async move {
            let (prefix, namespace) = if n % 2 == 0 {
                ("red", "left")
            } else {
                ("blue", "right")
            };
            let (_, report) = TestHarness::new()
                .prefix(prefix)
                .base_local("worker", n)
                .route::<Row>(route::standalone(namespace, 1.0))
                .ignore::<u32>()
                .run(async move {
                    obs::set_propagated("id", n);
                    barrier.wait().await;
                    obs::spawn(async move {
                        tracing::info!(n, "in task");
                        obs::emit(|| Row { count: n });
                        obs::emit(|| -> u32 { panic!("ignored") });
                        obs::emit(|| -> u64 { panic!("unobserved") });
                        drop(Row { count: n }.append_on_drop(obs::sink()));
                    })
                    .await
                    .unwrap();
                    obs::with_fresh_context(async {
                        assert_eq!(obs::get("worker"), Some(n.to_string()));
                        assert_eq!(obs::get("id"), None);
                        tracing::info!("fresh");
                    })
                    .await;
                })
                .await;
            assert_eq!(report.logs().len(), 2);
            assert_eq!(report.unrouted_metrics(), ["u64"]);
            assert_eq!(report.emitted_counts()["u32"], 1);
            assert_eq!(report.standalone_events().len(), 1);
            assert_eq!(report.standalone_events()[0].namespace, namespace);
            assert_eq!(report.wide_events().len(), 1);
            for fields in [
                &report.logs()[0].fields,
                &report.standalone_events()[0].fields,
                &report.wide_events()[0].fields,
            ] {
                assert_eq!(fields["worker"], n.to_string());
                assert_eq!(fields[&format!("{prefix}.id")], n.to_string());
                assert_eq!(fields.keys().filter(|k| k.ends_with(".id")).count(), 1);
            }
        });
    }
    while let Some(result) = workers.join_next().await {
        result.unwrap();
    }
}

#[tokio::test]
async fn cached_logs_track_child_parent_and_grandparent_writes() {
    let (_, report) = TestHarness::new()
        .prefix("pokemon")
        .base_local("pokemon.request.id", "base")
        .run(async {
            obs::set_propagated("request.id", "initial");
            let root = obs::ContextHandle::capture();
            obs::with_context(async {
                obs::set_local("region", "west");
                let parent = obs::ContextHandle::capture();
                obs::with_context(async {
                    obs::set_local("quote\"\n", "first\nline");
                    let log = || tracing::info!(target: "store::read", "read");
                    log();
                    log();
                    parent
                        .in_scope(async { obs::set_local("region", "east") })
                        .await;
                    log();
                    root.in_scope(async { obs::set_propagated("request.id", "changed") })
                        .await;
                    log();
                    obs::set_local("quote\"\n", "second\tline");
                    log();
                    parent.in_scope(async { obs::set_force_sample(true) }).await;
                    log();
                    obs::set_force_sample(false);
                    log();
                })
                .await;
            })
            .await;
        })
        .await;
    let logs = report.logs();
    assert_eq!(logs.len(), 7);
    for (i, log) in logs.iter().enumerate() {
        assert_eq!(log.fields["target"], "store::read");
        assert_eq!(log.fields["region"], if i < 2 { "west" } else { "east" });
        assert_eq!(
            log.fields["pokemon.request.id"],
            if i < 3 { "initial" } else { "changed" }
        );
        assert_eq!(
            log.fields["quote\"\n"],
            if i < 4 { "first\nline" } else { "second\tline" }
        );
        assert_eq!(
            log.fields.get("pokemon.force.sample").map(String::as_str),
            (i == 5).then_some("1")
        );
    }
    assert!(
        report
            .contract_snapshot()
            .contains("target=\"store::read\"")
    );
}

#[tokio::test]
async fn flattening_precedence_span_updates_and_deterministic_snapshots() {
    async fn scenario(latency: u64) -> String {
        let (_, report) = TestHarness::new()
            .base_local("key", "base")
            .base_local("obs.id", "base")
            .run(async {
                obs::set_propagated("id", 12);
                obs::set_local("obs.id", "local");
                obs::set_local("key", "local");
                async {
                    let inner =
                        tracing::info_span!("inner", key = "inner", shard = tracing::field::Empty);
                    inner.record("shard", 5);
                    async {
                        tracing::info!(latency, "inner log");
                        tracing::info!(key = "event", "event log");
                    }
                    .instrument(inner)
                    .await;
                }
                .instrument(tracing::info_span!("outer", key = "outer", parent = 17))
                .await;
            })
            .await;
        assert_eq!(report.logs()[0].message, "inner log");
        let fields = &report.logs()[0].fields;
        assert_eq!(fields["key"], "inner");
        assert_eq!(fields["span"], "inner");
        assert_eq!(fields["parent"], "17");
        assert_eq!(fields["shard"], "5");
        assert_eq!(fields["obs.id"], "local");
        assert_eq!(report.logs()[1].fields["key"], "event");
        report.contract_snapshot()
    }
    assert_eq!(scenario(3).await, scenario(1000).await);
}
