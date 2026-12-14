use obs::{
    CatchExt, ContextHandle, catch::One, get, set_local, set_propagated, with_context,
    with_fresh_context,
};

#[tokio::test]
async fn siblings_yield_and_drop_without_leaking() {
    set_local("outside", "no-op");
    set_propagated("outside", "no-op");
    obs::set_force_sample(true);
    assert!(!obs::is_force_sampled());
    assert_eq!(get("outside"), None);
    with_context(async {
        set_propagated("id", "parent");
        obs::set_force_sample(true);
        let branch = |name| with_context(async move {
            assert_eq!(get("id").as_deref(), Some("parent"));
            assert!(obs::is_force_sampled());
            set_local("id", name);
            obs::set_force_sample(false);
            tokio::task::yield_now().await;
            assert_eq!(get("id").as_deref(), Some(name));
            assert!(!obs::is_force_sampled());
        });
        tokio::join!(branch("a"), branch("b"));
        assert_eq!(get("id").as_deref(), Some("parent"));
        assert!(obs::is_force_sampled());
        tokio::select! {
            biased;
            _ = with_context(async { set_local("id","pending"); std::future::pending::<()>().await }) => unreachable!(),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(get("id").as_deref(), Some("parent"));
        with_fresh_context(async {
            assert_eq!(get("id"), None);
            assert!(!obs::is_force_sampled());
        }).await;
    }).await;
    assert_eq!(get("id"), None);
}

#[tokio::test]
async fn thread_and_handle_share_live_state_and_catchers() {
    let first = One::<u32>::new();
    with_context(async {
        let handle = ContextHandle::capture();
        set_local("later", "yes");
        obs::spawn_thread(|| {
            assert_eq!(get("later").as_deref(), Some("yes"));
            obs::emit(|| 1_u32);
        })
        .join()
        .unwrap();
        with_fresh_context(async {
            assert!(!obs::is_observed::<u32>());
            handle
                .in_scope(async {
                    assert_eq!(get("later").as_deref(), Some("yes"));
                    obs::emit(|| 2_u32);
                })
                .await;
        })
        .await;
    })
    .catch_into(&first)
    .await;
    assert_eq!(first.get(), Some(&1));
    assert_eq!(first.overflow(), 1);
}

#[cfg(all(feature = "testing", feature = "tokio"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_executor_boundary_preserves_span_frame_and_catchers() {
    use obs::{JoinSet, testing::TestHarness};
    use tracing::Instrument;

    fn observe() {
        assert_eq!(get("request.id").as_deref(), Some("42"));
        assert_eq!(get("host").as_deref(), Some("server"));
        assert_eq!(
            tracing::Span::current().metadata().unwrap().name(),
            "request"
        );
        tracing::info!("worker");
        obs::emit(|| 7_u32);
    }

    let first = One::<u32>::new();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<ContextHandle>(1);
    let worker = tokio::spawn(async move {
        rx.recv()
            .await
            .unwrap()
            .in_scope(async {
                observe();
            })
            .await;
        assert_eq!(get("request.id"), None);
    });
    let (_, report) = TestHarness::new()
        .base_local("host", "server")
        .prefix("acme")
        .run(async {
            with_context(async {
                set_propagated("request.id", "42");
                async {
                    obs::spawn(async {
                        tokio::task::yield_now().await;
                        observe();
                    })
                    .await
                    .unwrap();
                    obs::spawn_blocking(observe).await.unwrap();
                    obs::spawn_thread(observe).join().unwrap();
                    tokio::spawn(obs::in_current(async {
                        observe();
                    }))
                    .await
                    .unwrap();
                    let mut set = JoinSet::new();
                    set.spawn(async {
                        observe();
                    });
                    set.spawn_blocking(observe);
                    assert_eq!(set.len(), 2);
                    while let Some(out) = set.join_next().await {
                        out.unwrap();
                    }
                    assert!(set.is_empty());
                    set.spawn(std::future::pending());
                    set.abort_all();
                    assert!(set.join_next().await.unwrap().unwrap_err().is_cancelled());
                    tx.send(ContextHandle::capture()).await.unwrap();
                    worker.await.unwrap();
                    with_fresh_context(async {
                        assert_eq!(get("host").as_deref(), Some("server"));
                        assert_eq!(get("request.id"), None);
                    })
                    .await;
                }
                .instrument(tracing::info_span!("request", shard = 3))
                .await;
            })
            .catch_into(&first)
            .await;
        })
        .await;
    assert_eq!(first.overflow(), 6);
    assert_eq!(report.logs().len(), 7);
    for log in report.logs() {
        assert_eq!(log.fields["acme.request.id"], "42");
        assert_eq!(log.fields["shard"], "3");
        assert_eq!(log.fields["span"], "request");
    }
}

#[cfg(feature = "testing")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_restores_request_catcher_and_tracing_dispatcher() {
    #[derive(Clone)]
    struct CancelledOp(Option<String>);
    struct Guard;
    impl Drop for Guard {
        fn drop(&mut self) {
            tracing::info!("cancelled");
            obs::emit(|| CancelledOp(get("request.id")));
        }
    }

    let slot = One::<CancelledOp>::new();
    let (_, report) = obs::testing::TestHarness::new()
        .prefix("pokemon")
        .run(async {
            let (started, ready) = tokio::sync::oneshot::channel();
            let operation = async move {
                set_propagated("request.id", "cancel-42");
                let _guard = Guard;
                started.send(()).unwrap();
                std::future::pending::<()>().await;
            }
            .catch_into(&slot);
            let task = tracing::info_span!("request")
                .in_scope(|| tokio::spawn(obs::in_current(with_context(operation))));
            ready.await.unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            assert_eq!(get("request.id"), None);
            assert!(!obs::is_observed::<CancelledOp>());
        })
        .await;
    assert_eq!(slot.get().unwrap().0.as_deref(), Some("cancel-42"));
    assert_eq!(slot.overflow(), 0);
    assert!(report.unrouted_metrics().is_empty());
    assert_eq!(report.logs().len(), 1);
    let log = &report.logs()[0];
    assert_eq!(log.message, "cancelled");
    assert_eq!(log.fields["pokemon.request.id"], "cancel-42");
    assert_eq!(log.fields["span"], "request");
}

#[cfg(feature = "testing")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn third_party_instrument_fills_only_empty_contexts() {
    use tracing::Instrument;
    let caught = One::<u8>::new();
    obs::testing::TestHarness::new()
        .run(async {
            set_local("id", "original");
            async {
                let span = tracing::info_span!("third_party");
                with_context(async {
                    set_local("id", "child");
                    async {
                        assert_eq!(get("id").as_deref(), Some("child"));
                    }
                    .instrument(span.clone())
                    .await;
                })
                .await;
                tokio::spawn(async move {
                    assert_eq!(get("id"), None);
                    async {
                        tokio::task::yield_now().await;
                        assert_eq!(get("id").as_deref(), Some("original"));
                        obs::emit(|| 5_u8);
                    }
                    .instrument(span)
                    .await;
                    assert_eq!(get("id"), None);
                })
                .await
                .unwrap();
            }
            .catch_into(&caught)
            .await;
        })
        .await;
    assert_eq!(caught.get(), Some(&5));
}

#[tokio::test]
async fn explicit_native_sink_captures_live_context_without_setup() {
    use metrique::unit_of_work::metrics;
    #[metrics]
    struct Download {
        bytes: u64,
    }
    let output = metrique::writer::test_util::test_entry_sink();
    let record = with_context(async {
        let guard = Download { bytes: 88 }.append_on_drop(obs::ObsSink::to(output.sink));
        set_propagated("id", "captured");
        guard
    })
    .await;
    drop(record);
    let row = output.inspector.get(0);
    assert_eq!(row.values["obs.id"], "captured");
    assert_eq!(row.metrics["bytes"], 88_u64);
}
