use crate::{
    core::{
        error::{Error, Kind, Result},
        http::build_client,
        progress::py_print_progress,
        resources::{Operation, MIB},
    },
    hdfs::{client::HdfsEndpoint, uploader::upload_single_file_hdfs},
};
use futures_util::{stream, StreamExt, TryStreamExt};
use std::sync::{atomic::AtomicU64, Arc};

pub(crate) async fn run_upload_pipeline(
    endpoint: HdfsEndpoint,
    file_pairs: Vec<(String, String)>,
    overwrite: bool,
    concurrency: usize,
    show_progress: bool,
    op: Arc<Operation>,
) -> Result<u64> {
    if file_pairs.is_empty() {
        return Err("file_pairs list cannot be empty".into());
    }
    let mut total = 0u64;
    for (path, _) in &file_pairs {
        op.check()?;
        let meta = tokio::fs::metadata(path).await?;
        if !meta.is_file() {
            return Err(Error::new(Kind::Io, "Not a regular file"));
        }
        total = total
            .checked_add(meta.len())
            .ok_or_else(|| Error::new(Kind::Resource, "Total file size overflow"))?;
    }
    let client = build_client(300)?;
    let counter = Arc::new(AtomicU64::new(0));
    let _progress = if show_progress {
        Some(super::Monitor::new("UPLOAD", counter.clone(), total, 300))
    } else {
        None
    };
    stream::iter(file_pairs)
        .map(|(local, dest)| {
            let op = op.clone();
            let client = client.clone();
            let endpoint = endpoint.clone();
            let counter = counter.clone();
            async move {
                let _lease = op.reserve(MIB).await?;
                op.interruptible(upload_single_file_hdfs(
                    client, endpoint, local, dest, overwrite, counter,
                ))
                .await?;
                Ok::<(), Error>(())
            }
        })
        .buffer_unordered(concurrency.min(64))
        .try_for_each(|_| async { Ok(()) })
        .await?;
    if show_progress {
        py_print_progress("[UPLOAD] 100% - Selesai!");
    }
    Ok(total)
}
