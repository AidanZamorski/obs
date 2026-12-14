use obs::CatchExt;
use std::{hint::black_box, time::Instant};

struct Unobserved;
struct Sampled;

#[tokio::test]
async fn skipped_emissions_are_allocation_free() {
    #[cfg(feature = "setup")]
    let _guard = obs::setup::Builder::new("timing")
        .route::<u8>(obs::route::custom(|_, _| {}))
        .route::<Sampled>(obs::route::sampled(0.0, obs::route::custom(|_, _| {})))
        .install()
        .unwrap();
    obs::with_context(async {
        async {
            let n = if cfg!(debug_assertions) {
                10_000
            } else {
                5_000_000
            };
            assert!(!obs::is_observed::<Unobserved>());
            let start = Instant::now();
            let skipped = allocation_counter::measure(|| {
                for i in 0..n {
                    black_box(i);
                    obs::emit(|| -> Unobserved { panic!("unobserved value built") });
                }
            });
            let elapsed = start.elapsed();
            assert_eq!(skipped.count_total, 0);
            eprintln!(
                "unobserved: {:.2} ns/call, {} allocations in {n} calls",
                elapsed.as_nanos() as f64 / f64::from(n),
                skipped.count_total
            );

            let sampled = allocation_counter::measure(|| {
                for _ in 0..10_000 {
                    obs::emit(|| -> Sampled { panic!("sampled-out value built") });
                }
            });
            assert_eq!(sampled.count_total, 0);
            fastrand::seed(42);
            let mut built = 0;
            let one_percent = allocation_counter::measure(|| {
                for _ in 0..100_000 {
                    obs::emit(|| {
                        built += 1;
                        42_u32
                    });
                }
            });
            assert_eq!(one_percent.count_total, 0);
            assert!((750..1250).contains(&built), "built {built}");
            eprintln!(
                "1% sample: {built}/100000 built, {} allocations",
                one_percent.count_total
            );
            obs::set_force_sample(true);
            built = 0;
            for _ in 0..1000 {
                obs::emit(|| {
                    built += 1;
                    42_u32
                });
            }
            assert_eq!(built, 1000);
        }
        .catch_on::<Sampled>(|_, _| {})
        .sample(0.0)
        .catch_on::<u32>(|_, _| {})
        .sample(0.01)
        .await;
    })
    .await;
}
