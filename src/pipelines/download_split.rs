use super::download::{DownloadPlan, DownloadRequest};
use crate::{
    archive::row_splitter::{write_split_rows_to_zip, RowSplit},
    archive::zip_builder::write_archive,
    core::progress::py_print_progress,
};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::task::spawn_blocking;

pub(crate) async fn run_row_split_pipeline(
    request: DownloadRequest,
    split: RowSplit,
) -> Result<usize, String> {
    if split.rows_per_file == 0 {
        return Err("rows_per_file must be greater than 0".to_string());
    }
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
    let rows_counter = Arc::new(AtomicU64::new(0));
    let all_done = Arc::new(AtomicBool::new(false));

    let monitor_handle = if show_progress {
        let c_dl = downloaded_counter.clone();
        let c_rows = rows_counter.clone();
        let c_done = all_done.clone();
        Some(tokio::spawn(async move {
            let start = Instant::now();
            while !c_done.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let dl_bytes = c_dl.load(Ordering::Relaxed);
                let processed_rows = c_rows.load(Ordering::Relaxed);
                let dl_pct = if total_bytes > 0 {
                    (dl_bytes as f64 / total_bytes as f64) * 100.0
                } else {
                    100.0
                };
                let elapsed = start.elapsed().as_secs_f64().max(0.001);
                let dl_speed = (dl_bytes as f64 / (1024.0 * 1024.0)) / elapsed;
                let msg = format!(
                    "[PROGRESS] DL: {:5.1}% ({:.1}/{:.1} MB @ {:.1} MB/s) | Rows split & zipped: {} rows",
                    dl_pct,
                    dl_bytes as f64 / (1024.0 * 1024.0),
                    total_bytes as f64 / (1024.0 * 1024.0),
                    dl_speed,
                    processed_rows
                );
                py_print_progress(&msg);
            }
        }))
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

    let zip_out_clone = output_zip_path.clone();
    let c_rows = rows_counter.clone();
    let custom_list = inner_names.unwrap_or_default();
    let total_parts = spawn_blocking(move || {
        write_archive(downloads.directory.path(), &zip_out_clone, |zip| {
            let mut parts_count = 0;
            for (file_idx, (temp_path, source_filename)) in
                downloads.entries.into_iter().enumerate()
            {
                let custom_for_file = custom_list.get(file_idx).map(|s| s.as_str());
                parts_count += write_split_rows_to_zip(
                    zip,
                    &temp_path,
                    &source_filename,
                    custom_for_file,
                    &split,
                    &archive,
                    &c_rows,
                )?;
            }

            Ok(parts_count)
        })
    })
    .await
    .map_err(|e| e.to_string())??;

    all_done.store(true, Ordering::Relaxed);
    if let Some(h) = monitor_handle {
        let _ = h.await;
        let final_rows = rows_counter.load(Ordering::Relaxed);
        py_print_progress(&format!(
            "[SELESAI ] DL: 100.0% ({:.1}/{:.1} MB) | Total {} rows -> {} part(s) di dalam {}",
            total_bytes as f64 / (1024.0 * 1024.0),
            total_bytes as f64 / (1024.0 * 1024.0),
            final_rows,
            total_parts,
            output_zip_path
        ));
    }

    Ok(total_parts)
}
