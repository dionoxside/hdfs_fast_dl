pub(crate) mod download;
pub(crate) mod download_split;
pub(crate) mod download_zip;
pub(crate) mod hdfs_upload;

use crate::core::progress::{py_print_progress, render_bar};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

/// Helper progress monitor bersama untuk seluruh pipeline berbasis byte
pub(crate) fn spawn_byte_progress_monitor(
    label: &'static str,
    counter: Arc<AtomicU64>,
    done_flag: Arc<AtomicBool>,
    total_bytes: u64,
    interval_ms: u64,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let start = Instant::now();
        let mut last_pct: i32 = -10;
        while !done_flag.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(interval_ms)).await;
            let done_bytes = counter.load(Ordering::Relaxed);
            let pct = if total_bytes > 0 {
                (done_bytes as f64 / total_bytes as f64) * 100.0
            } else {
                100.0
            };
            let pct_int = pct as i32;
            if pct_int >= last_pct + 10 {
                last_pct = pct_int;
                let elapsed = start.elapsed().as_secs_f64().max(0.001);
                let speed_mb = (done_bytes as f64 / (1024.0 * 1024.0)) / elapsed;
                let msg = format!(
                    "[{:<8}] {} {:5.1}% | {:.2}/{:.2} MB ({:.2} MB/s)",
                    label,
                    render_bar(pct),
                    pct,
                    done_bytes as f64 / (1024.0 * 1024.0),
                    total_bytes as f64 / (1024.0 * 1024.0),
                    speed_mb
                );
                py_print_progress(&msg);
            }
        }
    })
}
