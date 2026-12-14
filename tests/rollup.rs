#![cfg(feature = "testing")]
use metrique::unit_of_work::metrics;
use metrique_aggregation::{aggregate, value::Sum};
use obs::{route, setup::Builder};
use std::time::{Duration, Instant};

#[aggregate(ref)]
#[metrics]
#[derive(Clone)]
pub struct Work {
    #[aggregate(key)]
    region: &'static str,
    #[aggregate(strategy = Sum)]
    jobs: u64,
}

#[test]
fn periodic_flush_and_guard_drop_preserve_all_accepted_work() {
    let sink = metrique_writer::test_util::test_entry_sink();
    let inspect = sink.inspector.clone();
    let guard = Builder::new("worker")
        .metrics_sink(sink)
        .route::<Work>(route::aggregate("Jobs", Duration::from_millis(20)))
        .install()
        .unwrap();
    let mut workers = Vec::new();
    for _ in 0..4 {
        workers.push(obs::spawn_thread(|| {
            for _ in 0..1000 {
                obs::emit(|| Work {
                    region: "east",
                    jobs: 1,
                });
            }
        }));
    }
    for worker in workers {
        worker.join().unwrap();
    }
    let start = Instant::now();
    while inspect.entries().is_empty() {
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "no scheduled flush"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    obs::emit(|| Work {
        region: "west",
        jobs: 23,
    });
    drop(guard);
    let entries = inspect.entries();
    let sum = |region: &str| {
        entries
            .iter()
            .filter(|e| e.values["region"] == region)
            .map(|e| e.metrics["jobs"].as_u64())
            .sum::<u64>()
    };
    assert_eq!(sum("east"), 4000);
    assert_eq!(sum("west"), 23);
}
