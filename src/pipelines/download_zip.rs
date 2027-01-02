use super::download::{filename, stage, DownloadPlan, DownloadRequest};
use crate::{
    archive::{
        row_splitter::{write_split_rows_to_zip, RowSplit},
        zip_builder::{write_archive, write_reader},
    },
    core::{
        error::{Error, Kind, Result},
        progress::py_print_progress,
    },
};
use std::{
    fs::File,
    io::Read,
    sync::{atomic::AtomicU64, Arc},
};

pub(crate) async fn run_standard_pipeline(request: DownloadRequest) -> Result<u64> {
    Ok(run(request, None).await?.0)
}
pub(crate) async fn run(request: DownloadRequest, split: Option<RowSplit>) -> Result<(u64, usize)> {
    if split.as_ref().is_some_and(|s| s.rows_per_file == 0) {
        return Err("rows_per_file must be greater than 0".into());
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
        op,
        streaming,
    } = request;
    let plan = DownloadPlan::prepare(endpoint, paths, show_progress, &op).await?;
    let total = plan.total_bytes;
    let counter = Arc::new(AtomicU64::new(0));
    let compressed = Arc::new(AtomicU64::new(0));
    let downloader = plan.downloader(chunk_size, concurrency, counter.clone(), op.clone());
    let _progress = if show_progress {
        Some(super::Monitor::new("DOWNLOAD", counter.clone(), total, 250))
    } else {
        None
    };
    let custom = inner_names.unwrap_or_default();
    let mut sources: Vec<(Box<dyn Read + Send>, String)> = Vec::new();
    // Streaming readers are lazy; no raw files or parallel range prefetch.
    let directory;
    if streaming {
        directory = stage(&output_zip_path)?;
        for (idx, (path, size)) in plan.files.into_iter().enumerate() {
            let name = filename(&path, idx);
            sources.push((Box::new(downloader.reader(path, size)), name));
        }
    } else {
        let downloads = plan.download(&output_zip_path, &downloader).await?;
        directory = downloads.directory;
        // Open each file only when it is needed (see paths below).
        for (path, name) in downloads.entries {
            sources.push((Box::new(LazyFile { path, file: None }), name));
        }
    }
    let _stream_download_progress = if streaming {
        _progress
    } else {
        drop(_progress);
        None
    };
    let _zip_progress = if show_progress && split.is_some() {
        Some(super::Monitor::rows(compressed.clone()))
    } else if show_progress {
        Some(super::Monitor::new("ZIP", compressed.clone(), total, 250))
    } else {
        None
    };
    // One compression job per process: leave blocking workers free for Tokio file I/O.
    static ZIP_SLOT: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
    let _zip_permit = op
        .interruptible(async {
            ZIP_SLOT
                .get_or_init(|| tokio::sync::Semaphore::new(1))
                .acquire()
                .await
                .map_err(|_| Error::new(Kind::Resource, "ZIP worker closed"))
        })
        .await?;
    let op2 = op.clone();
    let parts = tokio::task::spawn_blocking(move || {
        write_archive(directory.path(), &output_zip_path, &op2, |zip| {
            let mut parts = 0;
            for (idx, (reader, name)) in sources.into_iter().enumerate() {
                op2.check()?;
                let inner = custom
                    .get(idx)
                    .filter(|n| !n.trim().is_empty())
                    .map(String::as_str);
                if let Some(split) = &split {
                    parts += write_split_rows_to_zip(
                        zip,
                        reader,
                        &name,
                        inner,
                        split,
                        &archive,
                        &compressed,
                        &op2,
                    )?;
                } else {
                    write_reader(
                        zip,
                        reader,
                        inner.unwrap_or(&name),
                        &archive,
                        &compressed,
                        &op2,
                    )?;
                }
            }
            Ok(parts)
        })
    })
    .await
    .map_err(|e| Error::new(Kind::Internal, e.to_string()))??;
    if show_progress {
        py_print_progress(&format!(
            "[SELESAI] {} bytes downloaded; ZIP published",
            total
        ));
    }
    op.log(
        "archive_published",
        serde_json::json!({"bytes":total,"parts":parts,"streaming":streaming}),
    );
    Ok((total, parts))
}
struct LazyFile {
    path: std::path::PathBuf,
    file: Option<File>,
}
impl Read for LazyFile {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.file.is_none() {
            self.file = Some(File::open(&self.path)?);
        }
        self.file.as_mut().unwrap().read(buf)
    }
}
