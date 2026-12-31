use crate::{
    archive::row_splitter::write_split_rows_to_zip,
    core::progress::py_print_progress,
    hdfs::{
        client::{build_hdfs_client, get_file_size},
        downloader::download_single_file_to_temp,
    },
};
use std::{
    fs::File as StdFile,
    io::BufWriter,
    path::Path,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::Semaphore,
    task::{spawn_blocking, JoinSet},
};
use zip::ZipWriter;

pub(crate) async fn run_row_split_pipeline(
    host: String,
    port: u16,
    hdfs_paths: Vec<String>,
    output_zip_path: String,
    custom_inner_name: Option<Vec<String>>,
    rows_per_file: usize,
    has_header: bool,
    chunk_size_mb: u64,
    concurrency: usize,
    compression_level: i64,
    password: Option<String>,
    encryption: Option<String>,
    use_https: bool,
    show_progress: bool,
) -> Result<usize, String> {
    if hdfs_paths.is_empty() {
        return Err("hdfs_paths list cannot be empty".to_string());
    }
    if rows_per_file == 0 {
        return Err("rows_per_file must be greater than 0".to_string());
    }
    if !(0..=9).contains(&compression_level) {
        return Err("compression_level must be between 0 and 9".to_string());
    }
    if let Some(parent) = Path::new(&output_zip_path).parent() {
        if !parent.as_os_str().is_empty() && !parent.exists() {
            tokio::fs::create_dir_all(parent).await.map_err(|e| {
                format!(
                    "Failed to create output directory '{}': {}",
                    parent.display(),
                    e
                )
            })?;
        }
    }
    let chunk_size = chunk_size_mb * 1024 * 1024;
    let client = build_hdfs_client(60)?;

    if show_progress {
        py_print_progress(&format!(
            "Checking metadata for {} file(s)...",
            hdfs_paths.len()
        ));
    }

    let mut file_metas = Vec::new();
    let mut total_bytes: u64 = 0;
    let custom_list = custom_inner_name.unwrap_or_default();

    for (idx, path) in hdfs_paths.into_iter().enumerate() {
        let size = get_file_size(&client, &host, port, &path, use_https).await?;
        total_bytes += size;
        let filename = Path::new(&path)
            .file_name()
            .and_then(|n| n.to_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("file_{}", idx));
        file_metas.push((idx, path, filename, size));
    }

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

    let semaphore = Arc::new(Semaphore::new(concurrency));
    let mut file_tasks = JoinSet::new();
    let mut temp_entries = Vec::new();

    for (idx, hdfs_path, source_filename, size) in file_metas {
        let temp_raw_path = format!("{}.{}.tmp", output_zip_path, idx);
        temp_entries.push((idx, temp_raw_path.clone(), source_filename));
        let c_client = client.clone();
        let c_host = host.clone();
        let c_sem = semaphore.clone();
        let c_dl = downloaded_counter.clone();

        file_tasks.spawn(async move {
            download_single_file_to_temp(
                c_client,
                c_host,
                port,
                hdfs_path,
                temp_raw_path,
                size,
                chunk_size,
                c_sem,
                use_https,
                c_dl,
            )
            .await
        });
    }

    while let Some(res) = file_tasks.join_next().await {
        res.map_err(|e| e.to_string())??;
    }

    temp_entries.sort_by_key(|(idx, _, _)| *idx);
    let zip_out_clone = output_zip_path.clone();
    let entries_clone = temp_entries.clone();
    let c_rows = rows_counter.clone();

    let total_parts = spawn_blocking(move || {
        let out_file = StdFile::create(&zip_out_clone).map_err(|e| e.to_string())?;
        let writer = BufWriter::with_capacity(1024 * 1024, out_file);
        let mut zip = ZipWriter::new(writer);
        let mut parts_count = 0;

        for (file_idx, temp_path, source_filename) in entries_clone {
            let custom_for_file = custom_list.get(file_idx).map(|s| s.as_str());
            parts_count += write_split_rows_to_zip(
                &mut zip,
                &temp_path,
                &source_filename,
                custom_for_file,
                rows_per_file,
                has_header,
                compression_level,
                password.as_deref(),
                encryption.clone(),
                &c_rows,
            )?;
        }

        zip.finish().map_err(|e| e.to_string())?;
        Ok::<usize, String>(parts_count)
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

    for (_, temp_path, _) in temp_entries {
        let _ = tokio::fs::remove_file(&temp_path).await;
    }

    Ok(total_parts)
}
