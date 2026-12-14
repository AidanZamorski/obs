#![cfg(feature = "setup")]

use metrique::unit_of_work::metrics;
#[cfg(feature = "emf")]
use metrique::{
    CloseValue, RootEntry, ServiceMetrics,
    writer::{EntrySink, GlobalEntrySink},
};
use metrique_aggregation::{aggregate, value::Sum};
#[cfg(feature = "emf")]
use obs::TracingJsonConfig;
use obs::{route, setup::Builder};
#[cfg(feature = "emf")]
use serde_json::Value;
#[cfg(feature = "emf")]
use std::process::Command;
use std::time::Duration;
#[cfg(feature = "emf")]
use tracing::Instrument;

#[aggregate(ref)]
#[metrics(rename_all = "PascalCase")]
#[derive(Clone)]
pub struct Calls {
    #[aggregate(key)]
    table: &'static str,
    #[aggregate(strategy = Sum)]
    count: u64,
}

#[cfg(feature = "emf")]
#[metrics(emf::dimension_sets = [["Operation"]])]
struct Request {
    #[metrics(name = "Operation")]
    operation: &'static str,
    count: u64,
    component: &'static str,
}

// Run the actual stdout writers in a child process to exercise registration,
// queue shutdown, JSON syntax, metadata and duplicate field handling together.
#[cfg(feature = "emf")]
#[test]
fn mirrored_json_and_emf() {
    if std::env::var_os("OBS_MIRROR_CHILD").is_some() {
        let guard = Builder::new("Service")
            .prefix("pokemon")
            .base_local("component", "api")
            .metrics_sink(obs::MetricsSinkConfig::emf_stdout("Service"))
            .tracing_json(TracingJsonConfig::default())
            .route::<Calls>(route::aggregate("Rollup", Duration::from_secs(600)))
            .route::<Calls>(route::standalone("Raw", 1.0))
            .install()
            .unwrap();
        assert_eq!(obs::get("component").as_deref(), Some("api"));
        assert!(Builder::new("second").install().is_err());
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(obs::with_context(async {
            let req = Request {
                operation: "Read",
                count: 1,
                component: "entry",
            }
            .append_on_drop(obs::sink().namespace("Override"));
            obs::set_propagated("request.id", "req-42");
            obs::set_local("component", "local");
            obs::set_local("branch", "local");
            obs::set_local("priority", "local");
            obs::set_local("target", "local");
            async {
                tracing::info!(target: "store::read", priority = 17, "fetch");
                obs::emit(|| Calls {
                    table: "teams",
                    count: 5,
                });
            }
            .instrument(tracing::info_span!("db", branch = "primary"))
            .await;
            drop(req);
            obs::sink().record(Calls {
                table: "manual",
                count: 9,
            });
            ServiceMetrics::sink().append(RootEntry::new(
                Calls {
                    table: "safety",
                    count: 10,
                }
                .close(),
            ));
        }));
        drop(guard);
        return;
    }
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "mirrored_json_and_emf", "--nocapture"])
        .env("OBS_MIRROR_CHILD", "1")
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let text = String::from_utf8(child.stdout).unwrap();
    let lines: Vec<_> = text.lines().filter(|s| s.starts_with('{')).collect();
    for line in &lines {
        for key in ["component", "branch", "priority", "target"] {
            assert!(
                line.matches(&format!("\"{key}\":")).count() <= 1,
                "duplicate {key} in {line}"
            );
        }
    }
    let rows: Vec<Value> = lines
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let log = rows.iter().find(|r| r["message"] == "fetch").unwrap();
    assert_eq!(log["target"], "store::read");
    assert_eq!(log["priority"], 17);
    assert_eq!(log["span"], "db");
    assert_eq!(log["branch"], "primary");
    assert_eq!(log["component"], "local");
    let row = |ns: &str| {
        rows.iter()
            .find(|r| r["_aws"]["CloudWatchMetrics"][0]["Namespace"] == ns)
            .unwrap()
    };
    let wide = row("Override");
    assert_eq!(wide["component"], "entry");
    assert_eq!(wide["pokemon.request.id"], "req-42");
    assert_eq!(wide["pokemon.request.id"], log["pokemon.request.id"]);
    assert_eq!(
        wide["_aws"]["CloudWatchMetrics"][0]["Dimensions"][0][0],
        "Operation"
    );
    assert_eq!(row("Raw")["pokemon.request.id"], "req-42");
    assert_eq!(row("Rollup")["Count"], 5);
    assert!(row("Rollup").get("pokemon.request.id").is_none());
    for table in ["manual", "safety"] {
        let matched = rows.iter().find(|r| r["Table"] == table).unwrap();
        assert_eq!(
            matched["_aws"]["CloudWatchMetrics"][0]["Namespace"],
            "Service"
        );
    }
}

#[test]
fn invalid_configuration_returns_errors_before_global_registration() {
    for prefix in ["", "http:", "a b", "保"] {
        assert!(Builder::new("bad").prefix(prefix).install().is_err());
    }
    assert!(
        Builder::new("bad")
            .route::<Calls>(route::aggregate("agg", Duration::ZERO))
            .install()
            .is_err()
    );
    for rate in [-0.01, f64::NAN, 1.1] {
        assert!(
            Builder::new("bad")
                .route::<Calls>(route::sampled(rate, route::standalone("out", 0.0)))
                .install()
                .is_err()
        );
    }
    // Earlier errors are preserved even when a later route also fails validation.
    let err = Builder::new("")
        .route::<Calls>(route::standalone("out", -1.0))
        .install()
        .unwrap_err();
    assert!(err.to_string().contains("empty service name"));
    // Fixed single stream rejects routes targeting a different namespace at install time.
    let err = Builder::new("fixed")
        .metrics_sink(metrique_writer::stream::NullEntryIoStream::default())
        .route::<Calls>(route::standalone("other_ns", 1.0))
        .install()
        .unwrap_err();
    assert!(err.to_string().contains("by_namespace"));
    // Invalid tracing filter directive fails at install time.
    assert!(
        Builder::new("bad_filter")
            .tracing_json(obs::TracingJsonConfig::default().with_filter("not[valid"))
            .install()
            .is_err()
    );
}
