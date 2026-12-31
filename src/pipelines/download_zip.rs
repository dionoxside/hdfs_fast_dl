use super::download::{DownloadPlan, DownloadRequest};
use super::spawn_byte_progress_monitor;
use crate::{
    archive::zip_builder::write_archive,
    archive::zip_builder::write_files,
    core::progress::{py_print_progress, render_bar},
};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use tokio::task::spawn_blocking;

pub(crate) async fn run_standard_pipeline(request: DownloadRequest) -> Result<u64, String> {
    let DownloadRequest {
        endpoint,
        paths,
        output_zip_path,
        inner_names,
        chunk_size,
        concurrency,
        archive,
        show_progress,
    } = request;
    let plan = DownloadPlan::prepare(endpoint, paths, show_progress).await?;
    let total_bytes = plan.total_bytes;
    let downloaded_counter = Arc::new(AtomicU64::new(0));
    let dl_done = Arc::new(AtomicBool::new(false));
    let monitor_handle = if show_progress {
        Some(spawn_byte_progress_monitor(
            "DOWNLOAD",
            downloaded_counter.clone(),
            dl_done.clone(),
            total_bytes,
            250,
        ))
    } else {
        None
    };

    let downloads = plan
        .download(
            &output_zip_path,
            chunk_size,
            concurrency,
            downloaded_counter,
        )
        .await?;

    dl_done.store(true, Ordering::Relaxed);
    if let Some(h) = monitor_handle {
        let _ = h.await;
        py_print_progress(&format!(
            "[DOWNLOAD] {} 100.0% | {:.2}/{:.2} MB - Selesai!",
            render_bar(100.0),
            total_bytes as f64 / (1024.0 * 1024.0),
            total_bytes as f64 / (1024.0 * 1024.0)
        ));
    }

    let compressed_counter = Arc::new(AtomicU64::new(0));
    let zip_done = Arc::new(AtomicBool::new(false));
    let zip_monitor = if show_progress {
        Some(spawn_byte_progress_monitor(
            "ZIPPING",
            compressed_counter.clone(),
            zip_done.clone(),
            total_bytes,
            250,
        ))
    } else {
        None
    };

    let out_clone = output_zip_path.clone();
    let c_counter = compressed_counter.clone();
    spawn_blocking(move || {
        write_archive(downloads.directory.path(), &out_clone, |zip| {
            write_files(
                zip,
                downloads.entries,
                &inner_names.unwrap_or_default(),
                &archive,
                c_counter,
            )
        })
    })
    .await
    .map_err(|e| e.to_string())??;

    zip_done.store(true, Ordering::Relaxed);
    if let Some(h) = zip_monitor {
        let _ = h.await;
        py_print_progress(&format!(
            "[ZIPPING ] {} 100.0% | {:.2}/{:.2} MB - Selesai!",
            render_bar(100.0),
            total_bytes as f64 / (1024.0 * 1024.0),
            total_bytes as f64 / (1024.0 * 1024.0)
        ));
    }

    Ok(total_bytes)
}
