#![cfg(feature = "testing")]
use metrique::{OnParentDrop, Slot, unit_of_work::metrics};
use metrique_aggregation::{aggregate, histogram::Histogram, value::Sum};
use obs::{
    CatchExt,
    catch::{Aggregate, One},
    emit, route,
    testing::TestHarness,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};

#[aggregate(ref)]
#[metrics(rename_all = "PascalCase")]
#[derive(Clone)]
pub struct DdbAttempt {
    #[aggregate(key)]
    table: &'static str,
    #[aggregate(strategy = Sum)]
    calls: u64,
    #[aggregate(strategy = Histogram<Duration>)]
    latency: Duration,
}
fn attempt(table: &'static str) -> DdbAttempt {
    DdbAttempt {
        table,
        calls: 1,
        latency: Duration::from_millis(2),
    }
}

#[metrics]
#[derive(Clone)]
struct Auth {
    issuer: &'static str,
}

#[metrics(rename_all = "PascalCase")]
struct Request {
    #[metrics(flatten, exact_prefix = "Auth.")]
    auth: One<Auth>,
    #[metrics(flatten, exact_prefix = "PrimaryDdb.")]
    db: Aggregate<DdbAttempt>,
}

#[tokio::test]
async fn cancellation_flushes_partial_slots() {
    let (_, report) = TestHarness::new()
        .run(async {
            let req = Request {
                auth: One::new(),
                db: Aggregate::new(),
            }
            .append_on_drop(obs::sink());
            let pending = async {
                emit(|| Auth { issuer: "first" });
                emit(|| Auth { issuer: "second" });
                for table in ["a", "b", "c", "b", "a"] {
                    emit(|| attempt(table));
                }
                std::future::pending::<()>().await;
            }
            .catch_into(&req.db)
            .catch_into(&req.auth);
            tokio::select! {
                biased;
                _ = pending => unreachable!(),
                _ = std::future::ready(()) => {}
            }
            assert_eq!(req.db.count(), 5);
            assert_eq!(req.db.summary().calls, 5);
            assert_eq!(req.auth.overflow(), 1);
            assert_eq!(req.auth.get().unwrap().issuer, "first");
            drop(req);
            drop(
                Request {
                    auth: One::new(),
                    db: Aggregate::new(),
                }
                .append_on_drop(obs::sink()),
            );
        })
        .await;
    let rows = report.wide_events();
    assert_eq!(rows[0].name, "Request");
    assert_eq!(rows[0].fields["Auth.Issuer"], "first");
    assert_eq!(rows[0].fields["PrimaryDdb.Calls"], "5");
    assert!(rows[0].fields.contains_key("PrimaryDdb.Latency"));
    assert!(!rows[1].fields.keys().any(|k| k.starts_with("Auth.")));
    assert!(report.unrouted_metrics().is_empty());
}

#[tokio::test]
async fn dropping_whole_request_keeps_pending_observations() {
    let (_, report) = TestHarness::new()
        .run(async {
            let request = async {
                let req = Request {
                    auth: One::new(),
                    db: Aggregate::new(),
                }
                .append_on_drop(obs::sink());
                async {
                    emit(|| Auth { issuer: "jwt" });
                    emit(|| attempt("a"));
                    std::future::pending::<()>().await;
                }
                .catch_into(&req.auth)
                .catch_into(&req.db)
                .await;
            };
            tokio::select! {
                biased;
                _ = request => unreachable!(),
                _ = std::future::ready(()) => {}
            }
        })
        .await;
    assert_eq!(report.wide_events()[0].fields["PrimaryDdb.Calls"], "1");
    assert_eq!(report.wide_events()[0].fields["Auth.Issuer"], "jwt");
}

#[tokio::test]
async fn a_chain_is_flat_and_consume_applies_only_when_selected() {
    #[derive(Clone)]
    struct TeamLoadSummary(u64);
    let raw = Aggregate::<DdbAttempt>::new();
    let summary = One::<TeamLoadSummary>::new();
    let inner = Aggregate::<DdbAttempt>::new();
    let (_, report) = TestHarness::new()
        .route::<DdbAttempt>(route::standalone("raw", 1.0))
        .run(async {
            let branch = async {
                let work = async {
                    emit(|| attempt("a"));
                };
                fn check_same_type<F>(_: &obs::CatchFuture<F>, _: &Option<F>) {}
                fn chain<F: Future>(fut: F, slot: &Aggregate<DdbAttempt>) -> obs::CatchFuture<F> {
                    let caught = fut
                        .catch_on::<DdbAttempt>(|_, _| panic!("sampled out"))
                        .sample(0.0)
                        .consume()
                        .catch_into(slot)
                        .consume()
                        .catch_on::<DdbAttempt>(|_, _| panic!("consumed"));
                    check_same_type(&caught, &None::<F>);
                    caught
                }
                chain(work, &inner).await;
                emit(|| TeamLoadSummary(inner.count()));
            };
            branch.catch_into(&raw).catch_into(&summary).await;
            emit(|| attempt("b"));
        })
        .await;
    assert_eq!(raw.count(), 0);
    assert_eq!(summary.get().unwrap().0, 1);
    assert_eq!(report.standalone_events().len(), 1);
    assert_eq!(report.standalone_events()[0].fields["Table"], "b");
}

#[tokio::test]
async fn build_once_reentrant_callbacks_and_snapshot_consistency() {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let (_, report) = TestHarness::new()
        .route::<u32>(route::custom(move |n: &u32, view| {
            assert_eq!(*n, 4);
            assert_eq!(view.get("tag"), Some("before"));
            assert_eq!(obs::get("tag").as_deref(), Some("during"));
            obs::set_local("tag", "after");
            tracing::info!("route");
            observed.fetch_add(1, Relaxed);
        }))
        .route::<u32>(route::sampled(
            0.0,
            route::custom(|_, _| panic!("sampled out")),
        ))
        .run(async {
            obs::set_local("tag", "before");
            let mut built = 0;
            let summary = One::<u64>::new();
            async {
                emit(|| {
                    built += 1;
                    assert_eq!(obs::get("tag").as_deref(), Some("before"));
                    obs::set_local("tag", "building");
                    4_u32
                });
            }
            .catch_on(|item: &u32, view| {
                assert_eq!(view.get("tag"), Some("before"));
                obs::set_local("tag", "during");
                tracing::info!("catch");
                emit(|| u64::from(*item));
            })
            .catch_into(&summary)
            .await;
            assert_eq!(built, 1);
            assert_eq!(summary.get(), Some(&4));
            assert_eq!(obs::get("tag").as_deref(), Some("after"));
        })
        .await;
    assert_eq!(calls.load(Relaxed), 1);
    assert_eq!(report.logs().len(), 2);
}

#[tokio::test]
async fn sampled_only_routes_skip_build_and_force_overrides_nested_rates() {
    fastrand::seed(42);
    let mut built = 0;
    let (_, report) = TestHarness::new()
        .route::<DdbAttempt>(route::sampled(0.1, route::standalone("raw", 0.1)))
        .run(async {
            for _ in 0..20_000 {
                emit(|| {
                    built += 1;
                    attempt("a")
                });
            }
            assert!((110..290).contains(&built));
            obs::set_force_sample(true);
            let before = built;
            for _ in 0..100 {
                emit(|| {
                    built += 1;
                    attempt("b")
                });
            }
            assert_eq!(built - before, 100);
        })
        .await;
    assert_eq!(report.standalone_events().len(), built);
    assert_eq!(
        report.emitted_counts()[std::any::type_name::<DdbAttempt>()],
        20_100
    );
    assert!(report.unrouted_metrics().is_empty());
}

#[tokio::test]
async fn delayed_slot_uses_original_frame_with_final_keys_and_original_destination() {
    #[metrics(subfield)]
    #[derive(Default)]
    struct Work {
        bytes: u64,
    }
    #[metrics]
    struct WithBackground {
        #[metrics(flatten)]
        background: Slot<Work>,
        component: &'static str,
    }
    let (_, report) = TestHarness::new()
        .base_local("component", "base")
        .prefix("pokemon")
        .run(async {
            let mut slot = obs::with_context(async {
                let mut req = WithBackground {
                    background: Slot::default(),
                    component: "entry",
                }
                .append_on_drop(obs::sink().namespace("Store"));
                let hold = req.flush_guard();
                let slot = req.background.open(OnParentDrop::Wait(hold)).unwrap();
                obs::set_propagated("request.id", "late");
                slot
            })
            .await;
            slot.bytes = 19;
            // Drop from an unrelated worker with no dispatcher or test context.
            std::thread::spawn(move || drop(slot)).join().unwrap();
        })
        .await;
    let row = &report.wide_events()[0];
    assert_eq!(row.namespace, "Store");
    assert_eq!(row.fields["bytes"], "19");
    assert_eq!(row.fields["component"], "entry");
    assert_eq!(row.fields["pokemon.request.id"], "late");
}

#[tokio::test]
async fn process_rollups_tee_and_bound_keys_per_harness() {
    let (_, report) = TestHarness::new()
        .prefix("test")
        .base_local("region", "north")
        .route::<DdbAttempt>(
            route::aggregate("rollup", Duration::from_secs(60)).with_max_cardinality(1),
        )
        .route::<DdbAttempt>(route::standalone("raw", 1.0))
        .run(async {
            obs::set_propagated("id", "one");
            for table in ["a", "b", "a"] {
                emit(|| attempt(table));
            }
        })
        .await;
    assert_eq!(report.standalone_events().len(), 3);
    assert_eq!(report.standalone_events()[0].fields["test.id"], "one");
    assert_eq!(report.wide_events().len(), 1);
    let row = &report.wide_events()[0];
    assert_eq!(row.namespace, "rollup");
    assert_eq!(row.fields["Table"], "a");
    assert_eq!(row.fields["Calls"], "2");
    assert_eq!(row.fields["region"], "north");
    assert!(!row.fields.contains_key("test.id"));
}
