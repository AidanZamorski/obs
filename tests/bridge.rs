#![cfg(all(feature = "setup", feature = "metrics-rs"))]
use obs::{CatchExt, ExternalMetric, ExternalMetricKind as Kind, route, setup::Builder};
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn registered_handles_use_emission_context_and_route_globally() {
    let rows = Arc::new(Mutex::new(Vec::new()));
    let output = rows.clone();
    let _guard = Builder::new("bridge")
        .bridge_metrics_rs()
        .route::<ExternalMetric>(route::custom(move |e: &ExternalMetric, view| {
            output
                .lock()
                .unwrap()
                .push((e.clone(), view.get("id").map(str::to_owned)));
        }))
        .install()
        .unwrap();
    let counter = metrics::counter!(String::from("library.requests"),"table" => "users");
    let caught = obs::catch::One::<ExternalMetric>::new();
    obs::with_context(async {
        obs::set_local("id", 42);
        counter.increment(3);
        counter.absolute(5);
        counter.absolute(4);
        metrics::histogram!("library.latency").record(1.25);
        metrics::gauge!("library.active").set(4.0);
        metrics::gauge!("library.active").decrement(1.0);
    })
    .catch_on::<ExternalMetric>(|metric, view| {
        assert_eq!(view.get("id"), Some("42"));
        assert!(metric.name.starts_with("library."));
    })
    .catch_into(&caught)
    .await;
    counter.increment(1);
    assert_eq!(caught.overflow(), 4);
    assert_eq!(caught.get().unwrap().name, "library.requests");
    assert_eq!(
        caught.get().unwrap().labels,
        [("table".into(), "users".into())]
    );
    let rows = rows.lock().unwrap();
    assert_eq!(
        rows.iter().map(|(e, _)| e.kind).collect::<Vec<_>>(),
        [
            Kind::Counter(3),
            Kind::Counter(2),
            Kind::Histogram(1.25),
            Kind::Gauge(4.0),
            Kind::Gauge(3.0),
            Kind::Counter(1)
        ]
    );
    assert!(rows[..5].iter().all(|(_, id)| id.as_deref() == Some("42")));
    assert_eq!(rows[5].1, None);
}
