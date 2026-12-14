#![cfg(feature = "testing")]
use obs::{
    testing::TestHarness,
    wire::{self, Extractor, Injector, WirePrefix},
};
use std::collections::BTreeMap;

#[derive(Clone, Copy)]
enum Transport {
    Http,
    Ecs,
    Sqs,
}
struct Carrier(Transport, BTreeMap<String, String>);

impl Carrier {
    fn key(&self, p: WirePrefix, k: &str) -> String {
        match self.0 {
            Transport::Http => p.http_header(k),
            Transport::Ecs => p.env_var(k),
            Transport::Sqs => p.dot_key(k),
        }
    }
}
impl Injector for Carrier {
    fn clear_prefix(&mut self, p: WirePrefix) {
        let prefix = self.key(p, "");
        self.1.retain(|k, _| match self.0 {
            Transport::Http => !k.to_ascii_lowercase().starts_with(&prefix),
            _ => !k.starts_with(&prefix),
        });
    }
    fn set(&mut self, p: WirePrefix, k: &str, v: &str) {
        let key = self.key(p, k);
        self.1.insert(key, v.into());
    }
}
impl Extractor for Carrier {
    fn get(&self, p: WirePrefix, k: &str) -> Option<&str> {
        self.1.get(&self.key(p, k)).map(String::as_str)
    }
    fn visit_prefix(&self, p: WirePrefix, visit: &mut dyn FnMut(&str, &str)) {
        let prefix = self.key(p, "");
        for (k, v) in &self.1 {
            if let Some(key) = k.strip_prefix(&prefix) {
                visit(&key.to_ascii_lowercase().replace(['-', '_'], "."), v);
            }
        }
    }
}

#[tokio::test]
async fn sidecar_wipes_known_unknown_and_mixed_case_forgeries() {
    TestHarness::new()
        .prefix("pokemon")
        .base_local("host", "never")
        .run(async {
            let mut http = Carrier(
                Transport::Http,
                BTreeMap::from([
                    ("pokemon-request-id".into(), "forged".into()),
                    ("Pokemon-Undeployed-Feature".into(), "forged".into()),
                    ("pokemon-force-sample".into(), "true".into()),
                    ("unrelated".into(), "kept".into()),
                ]),
            );
            assert_eq!(
                wire::extract_key("request.id", &http).as_deref(),
                Some("forged")
            );
            assert_eq!(obs::get("request.id"), None);
            obs::set_propagated("request.id", "real");
            obs::set_local("local", "secret");
            wire::inject(&mut http);
            assert_eq!(http.1.len(), 2);
            assert_eq!(http.1["pokemon-request-id"], "real");
            wire::strip(&mut http);
            assert_eq!(
                http.1,
                BTreeMap::from([("unrelated".into(), "kept".into())])
            );
        })
        .await;
}

#[tokio::test]
async fn trusted_round_trip_all_transports_and_force_override() {
    let p = WirePrefix::new("acme.foo-bar");
    assert_eq!(p.http_prefix(), "acme-foo-bar-");
    assert_eq!(p.env_prefix(), "ACME_FOO_BAR_");
    assert_eq!(p.dot_prefix(), "acme.foo-bar.");
    TestHarness::new()
        .prefix("pokemon")
        .run(async {
            for (transport, key) in [
                (Transport::Http, "pokemon-request-id"),
                (Transport::Ecs, "POKEMON_REQUEST_ID"),
                (Transport::Sqs, "pokemon.request.id"),
            ] {
                let mut carrier = Carrier(transport, Default::default());
                obs::with_context(async {
                    obs::set_force_sample(true);
                    obs::set_propagated("request.id", "trusted");
                    obs::set_propagated("future.key", "unknown");
                    obs::set_local("secure", "secret");
                    wire::inject(&mut carrier);
                })
                .await;
                assert_eq!(carrier.1[key], "trusted");
                assert_eq!(carrier.1.len(), 3);
                assert!(!obs::is_force_sampled());
                wire::extract(&carrier)
                    .run(async {
                        assert!(obs::is_force_sampled());
                        assert_eq!(obs::get("request.id").as_deref(), Some("trusted"));
                        assert_eq!(obs::get("future.key").as_deref(), Some("unknown"));
                        obs::with_context(async {
                            obs::set_force_sample(false);
                            wire::inject(&mut carrier);
                            assert_eq!(wire::extract_key("force.sample", &carrier), None);
                        })
                        .await;
                    })
                    .await;
            }
        })
        .await;
}

#[tokio::test]
async fn empty_header_suffix_is_counted_and_never_forwarded() {
    TestHarness::new()
        .prefix("pokemon")
        .run(async {
            let mut http = Carrier(
                Transport::Http,
                BTreeMap::from([
                    ("pokemon-".into(), "invalid".into()),
                    ("pokemon-request-id".into(), "valid".into()),
                ]),
            );
            let extracted = wire::extract(&http);
            assert_eq!(extracted.dropped_count(), 1);
            extracted
                .run(async {
                    assert_eq!(obs::get(""), None);
                    wire::inject(&mut http);
                    assert_eq!(
                        http.1,
                        BTreeMap::from([("pokemon-request-id".into(), "valid".into())])
                    );
                })
                .await;
        })
        .await;
}

#[tokio::test]
async fn extraction_caps_count_and_utf8_bytes() {
    let mut carrier = Carrier(Transport::Sqs, Default::default());
    let p = WirePrefix::new("obs");
    carrier.set(p, "force.sample", "true");
    carrier.set(p, &"a".repeat(257), "long key");
    carrier.set(p, "bad", &"é".repeat(129));
    carrier.set(p, "exact", &"é".repeat(128));
    for n in 0..35 {
        carrier.set(p, &format!("k{n:02}"), "ok");
    }
    let extracted = wire::extract(&carrier);
    assert_eq!(extracted.dropped_count(), 7);
    extracted
        .run(async {
            assert!(obs::is_force_sampled());
            assert_eq!(obs::get("exact").unwrap().len(), 256);
            assert_eq!(obs::get("bad"), None);
            assert_eq!(obs::get("k30"), None);
            wire::inject(&mut carrier);
            assert_eq!(carrier.1.len(), 32);
        })
        .await;
}
