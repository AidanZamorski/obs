#![cfg(feature = "setup")]

use futures_executor::block_on;
use std::io::{self, Write};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tracing_subscriber::prelude::*;

struct CountLines(Arc<AtomicUsize>);

impl Write for CountLines {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        assert!(bytes.ends_with(b"}\n"));
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn quiet_frames_and_warm_log_lines_do_not_allocate_for_json() {
    let _guard = obs::setup::Builder::new("store")
        .base_local("service", "catalog")
        .install()
        .unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let layer = obs::setup::tracing_layer().with_writer(CountLines(count.clone()));
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
        let quiet = || block_on(obs::with_context(async {}));
        quiet(); // initialize executor thread locals
        // Only Arc<Frame> and Arc<Bag>.
        assert_eq!(allocation_counter::measure(quiet).count_total, 2);
        block_on(obs::with_context(async {
            obs::set_propagated("request.id", "r42");
            obs::set_local("region", "west");
            obs::set_local("priority", "low");
            let log = || tracing::info!(priority = 17, "read");
            log(); // register callsite, serialize context and grow the output buffer
            let info = allocation_counter::measure(|| {
                for _ in 0..64 {
                    log();
                }
            });
            assert_eq!(info.bytes_total, 0);
            assert_eq!(count.load(Ordering::Relaxed), 65);
        }));
    });
}
