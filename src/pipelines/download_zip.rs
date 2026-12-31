use super::spawn_byte_progress_monitor;
use crate::{
    archive::zip_builder::create_zip_archive,
    core::progress::{py_print_progress, render_bar},
    hdfs::{
        client::{build_hdfs_client, get_file_size},
        downloader::download_single_file_to_temp,
    },
};
use std::{
    path::Path,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};
use tokio::{
    sync::Semaphore,
    task::{spawn_blocking, JoinSet},
};

pub(crate) async fn run_standard_pipeline(
    host: String,
    port: u16,
    hdfs_paths: Vec<String>,
    output_zip_path: String,
    inner_names: Option<Vec<String>>,
    chunk_size_mb: u64,
    concurrency: usize,
    compression_level: i64,
    password: Option<String>,
    encryption: Option<String>,
    use_https: bool,
    show_progress: bool,
) -> Result<u64, String> {
    if hdfs_paths.is_empty() {
        return Err("hdfs_paths list cannot be empty".to_string());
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
    let custom_name = inner_names.unwrap_or_default();

    for (idx, path) in hdfs_paths.into_iter().enumerate() {
        let size = get_file_size(&client, &host, port, &path, use_https).await?;
        total_bytes += size;
        let inner_name = custom_name
            .get(idx)
            .filter(|n| !n.trim().is_empty())
            .cloned()
            .unwrap_or_else(|| {
                Path::new(&path)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| format!("file_{}", idx))
            });
        file_metas.push((idx, path, inner_name, size));
    }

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

    let semaphore = Arc::new(Semaphore::new(concurrency));
    let mut file_tasks = JoinSet::new();
    let mut temp_entries = Vec::new();

    for (idx, hdfs_path, inner_filename, size) in file_metas {
        let temp_raw_path = format!("{}.{}.tmp", output_zip_path, idx);
        temp_entries.push((idx, temp_raw_path.clone(), inner_filename));
        let c_client = client.clone();
        let c_host = host.clone();
        let c_sem = semaphore.clone();
        let c_counter = downloaded_counter.clone();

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
                c_counter,
            )
            .await
        });
    }

    while let Some(res) = file_tasks.join_next().await {
        res.map_err(|e| e.to_string())??;
    }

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

    temp_entries.sort_by_key(|(idx, _, _)| *idx);
    let zip_entries: Vec<(String, String)> = temp_entries
        .iter()
        .map(|(_, temp, name)| (temp.clone(), name.clone()))
        .collect();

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
        create_zip_archive(
            zip_entries,
            out_clone,
            compression_level,
            password,
            encryption,
            c_counter,
        )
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

    for (_, temp_path, _) in temp_entries {
        let _ = tokio::fs::remove_file(&temp_path).await;
    }

    Ok(total_bytes)
}
