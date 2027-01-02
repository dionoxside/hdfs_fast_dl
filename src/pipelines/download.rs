//! Shared metadata, resource-aware downloader, and staging for both ZIP APIs.
use crate::{
    archive::zip_builder::ArchiveOptions,
    core::{
        error::{Error, Kind, Result},
        http::build_client,
        progress::py_print_progress,
        resources::Operation,
    },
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

pub(crate) struct DownloadRequest {
    pub endpoint: HdfsEndpoint,
    pub paths: Vec<String>,
    pub output_zip_path: String,
    pub inner_names: Option<Vec<String>>,
    pub chunk_size: u64,
    pub concurrency: usize,
    pub archive: ArchiveOptions,
    pub show_progress: bool,
    pub op: Arc<Operation>,
    pub streaming: bool,
}
pub(crate) struct DownloadPlan {
    client: Client,
    endpoint: HdfsEndpoint,
    pub files: Vec<(String, u64)>,
    pub total_bytes: u64,
}
pub(crate) struct Downloads {
    pub directory: TempDir,
    pub entries: Vec<(PathBuf, String)>,
}

pub(crate) fn stage(output: &str) -> Result<TempDir> {
    let parent = Path::new(output)
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    Ok(tempfile::Builder::new()
        .prefix(".hdfs-fast-dl-")
        .tempdir_in(parent)?)
}
pub(crate) fn filename(path: &str, idx: usize) -> String {
    Path::new(path)
        .file_name()
        .and_then(|s| s.to_str())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("file_{}", idx))
}
impl DownloadPlan {
    pub async fn prepare(
        endpoint: HdfsEndpoint,
        paths: Vec<String>,
        show_progress: bool,
        op: &Operation,
    ) -> Result<Self> {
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
            let size = op
                .retry_read("GETFILESTATUS", None, || {
                    get_file_size(&client, &endpoint, &path)
                })
                .await?;
            total_bytes = total_bytes
                .checked_add(size)
                .ok_or_else(|| Error::new(Kind::Resource, "Total file size overflow"))?;
            files.push((path, size));
        }
        Ok(Self {
            client,
            endpoint,
            files,
            total_bytes,
        })
    }
    pub fn downloader(
        &self,
        chunk_size: u64,
        concurrency: usize,
        counter: Arc<AtomicU64>,
        op: Arc<Operation>,
    ) -> Downloader {
        // HDFS ranges may be resized; external API multipart chunks are not.
        let chunk_size = chunk_size.min(op.budget as u64);
        Downloader {
            client: self.client.clone(),
            endpoint: self.endpoint.clone(),
            chunk_size,
            concurrency: concurrency.min(64),
            downloaded_counter: counter,
            op,
        }
    }
    pub async fn download(self, output: &str, downloader: &Downloader) -> Result<Downloads> {
        let directory = stage(output)?;
        let entries: Vec<_> = self
            .files
            .iter()
            .enumerate()
            .map(|(idx, (path, _))| (directory.path().join(idx.to_string()), filename(path, idx)))
            .collect();
        let jobs = self
            .files
            .into_iter()
            .zip(entries.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>());
        let d = downloader.clone();
        stream::iter(jobs)
            .map(move |((path, size), temp)| {
                let d = d.clone();
                async move { d.download_single_file_to_temp(path, &temp, size).await }
            })
            .buffer_unordered(downloader.concurrency.min(4))
            .try_for_each(|_| async { Ok(()) })
            .await?;
        Ok(Downloads { directory, entries })
    }
}
