use super::spawn_byte_progress_monitor;
use crate::{
    core::http::build_client,
    core::progress::{py_print_progress, render_bar},
    hdfs::{client::HdfsEndpoint, uploader::upload_single_file_hdfs},
};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use tokio::{sync::Semaphore, task::JoinSet};

pub(crate) async fn run_upload_pipeline(
    endpoint: HdfsEndpoint,
    file_pairs: Vec<(String, String)>,
    overwrite: bool,
    concurrency: usize,
    show_progress: bool,
) -> Result<u64, String> {
    if file_pairs.is_empty() {
        return Err("file_pairs list cannot be empty".to_string());
    }

    let mut total_bytes: u64 = 0;
    for (local_path, _) in &file_pairs {
        let meta = std::fs::metadata(local_path)
            .map_err(|e| format!("File tidak ditemukan '{}': {}", local_path, e))?;
        if !meta.is_file() {
            return Err(format!("Not a regular file: {}", local_path));
        }
        total_bytes = total_bytes
            .checked_add(meta.len())
            .ok_or("Total file size overflow")?;
    }

    let client = build_client(300)?;
    let uploaded_counter = Arc::new(AtomicU64::new(0));
    let all_done = Arc::new(AtomicBool::new(false));

    let monitor_handle = if show_progress {
        Some(spawn_byte_progress_monitor(
            "UPLOAD",
            uploaded_counter.clone(),
            all_done.clone(),
            total_bytes,
            300,
        ))
    } else {
        None
    };

    let semaphore = Arc::new(Semaphore::new(concurrency));
    let mut join_set = JoinSet::new();

    for (local_path, hdfs_dest_path) in file_pairs {
        let permit = semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| e.to_string())?;
        while let Some(result) = join_set.try_join_next() {
            result.map_err(|e| e.to_string())??;
        }
        let c_client = client.clone();
        let endpoint = endpoint.clone();
        let c_counter = uploaded_counter.clone();

        join_set.spawn(async move {
            let res = upload_single_file_hdfs(
                c_client,
                endpoint,
                local_path,
                hdfs_dest_path,
                overwrite,
                c_counter,
            )
            .await;
            drop(permit);
            res
        });
    }

    while let Some(res) = join_set.join_next().await {
        res.map_err(|e| e.to_string())??;
    }

    all_done.store(true, Ordering::Relaxed);
    if let Some(h) = monitor_handle {
        let _ = h.await;
        py_print_progress(&format!(
            "[UPLOAD  ] {} 100.0% | {:.2}/{:.2} MB - Selesai!",
            render_bar(100.0),
            total_bytes as f64 / (1024.0 * 1024.0),
            total_bytes as f64 / (1024.0 * 1024.0)
        ));
    }

    Ok(total_bytes)
}
