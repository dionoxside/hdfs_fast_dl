//! Shared metadata, temporary storage and download scheduling for both ZIP APIs.
use crate::{
    archive::zip_builder::ArchiveOptions,
    core::{http::build_client, progress::py_print_progress},
    hdfs::{
        client::{get_file_size, HdfsEndpoint},
        downloader::Downloader,
    },
};
use futures_util::{stream, StreamExt, TryStreamExt};
use reqwest::Client;
use std::{
    path::{Path, PathBuf},
    sync::{atomic::AtomicU64, Arc},
};
use tempfile::TempDir;
use tokio::sync::Semaphore;

pub(crate) struct DownloadRequest {
    pub endpoint: HdfsEndpoint,
    pub paths: Vec<String>,
    pub output_zip_path: String,
    pub inner_names: Option<Vec<String>>,
    pub chunk_size: u64,
    pub concurrency: usize,
    pub archive: ArchiveOptions,
    pub show_progress: bool,
}

pub(crate) struct DownloadPlan {
    client: Client,
    endpoint: HdfsEndpoint,
    files: Vec<(String, u64)>,
    pub total_bytes: u64,
}

pub(crate) struct Downloads {
    pub directory: TempDir,
    pub entries: Vec<(PathBuf, String)>,
}

impl DownloadPlan {
    pub async fn prepare(
        endpoint: HdfsEndpoint,
        paths: Vec<String>,
        show_progress: bool,
    ) -> Result<Self, String> {
        if paths.is_empty() {
            return Err("hdfs_paths list cannot be empty".into());
        }
        if show_progress {
            py_print_progress(&format!("Checking metadata for {} file(s)...", paths.len()));
        }
        let client = build_client(60)?;
        let mut files = Vec::with_capacity(paths.len());
        let mut total_bytes = 0u64;
        for path in paths {
            let size = get_file_size(&client, &endpoint, &path).await?;
            total_bytes = total_bytes
                .checked_add(size)
                .ok_or("Total file size overflow")?;
            files.push((path, size));
        }
        Ok(Self {
            client,
            endpoint,
            files,
            total_bytes,
        })
    }

    pub async fn download(
        self,
        output: &str,
        chunk_size: u64,
        concurrency: usize,
        counter: Arc<AtomicU64>,
    ) -> Result<Downloads, String> {
        let parent = Path::new(output)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| e.to_string())?;
        let directory = tempfile::Builder::new()
            .prefix(".hdfs-fast-dl-")
            .tempdir_in(parent)
            .map_err(|e| format!("Cannot stage files in {}: {}", parent.display(), e))?;
        let downloader = Downloader {
            client: self.client,
            endpoint: self.endpoint,
            chunk_size,
            semaphore: Arc::new(Semaphore::new(concurrency)),
            downloaded_counter: counter,
        };
        let mut entries = Vec::with_capacity(self.files.len());
        for (idx, (path, _)) in self.files.iter().enumerate() {
            let name = Path::new(path)
                .file_name()
                .and_then(|s| s.to_str())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("file_{}", idx));
            entries.push((directory.path().join(idx.to_string()), name));
        }

        // Limit open files as well as the number of active HTTP chunks.
        stream::iter(self.files.into_iter().zip(&entries))
            .map(|((path, size), (temp_path, _))| {
                downloader.download_single_file_to_temp(path, temp_path, size)
            })
            .buffer_unordered(concurrency)
            .try_for_each(|_| async { Ok(()) })
            .await?;
        Ok(Downloads { directory, entries })
    }
}
