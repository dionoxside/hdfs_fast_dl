use crate::core::http::build_client;
use crate::core::{
    error::{Error, Kind, Result},
    resources::Operation,
};
use futures_util::{stream, StreamExt, TryFutureExt, TryStreamExt};
use reqwest::{
    multipart::{Form, Part},
    Client,
};
use std::path::Path;
use std::sync::Arc;
use tokio::{fs::File, io::AsyncReadExt};

async fn upload_single_file_api(
    client: &Client,
    file_path: String,
    url_upload: &str,
    token: &str,
    site_url: &str,
    file_dst: String,
    chunk_size_bytes: usize,
    op: &Arc<Operation>,
) -> Result<String> {
    let path = Path::new(&file_path);
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| format!("invalid file name: {}", file_path))?;
    let content_type = mime_guess::from_path(path).first_or_octet_stream();

    let mut file = File::open(path).await?;

    let meta = file.metadata().await?;
    if !meta.is_file() {
        return Err(Error::new(
            Kind::Io,
            format!("Not a regular file: {}", file_path),
        ));
    }

    let mut remaining = meta.len();
    while remaining > 0 {
        let len = remaining.min(chunk_size_bytes as u64) as usize;
        let _lease = op.reserve(len).await?;
        let mut buf = Vec::new();
        buf.try_reserve_exact(len)
            .map_err(|_| Error::new(Kind::Resource, "Cannot allocate upload buffer"))?;
        buf.resize(len, 0);
        file.read_exact(&mut buf).await?;

        let part = Part::bytes(buf)
            .file_name(file_name.to_owned())
            .mime_str(content_type.as_ref())?;
        let form = Form::new()
            .text("site_url", site_url.to_owned())
            .text("file_path", file_dst.clone())
            .part("file", part);

        let res = op
            .interruptible(async {
                Ok(client
                    .post(url_upload)
                    .bearer_auth(token)
                    .multipart(form)
                    .send()
                    .await?)
            })
            .await?;

        if !res.status().is_success() {
            return Err(Error::http(
                res.status(),
                &format!("API upload offset {}", meta.len() - remaining),
            ));
        }
        remaining -= len as u64;
    }
    Ok(file_dst)
}

pub(crate) async fn run_api_upload_pipeline(
    files: Vec<(String, String)>,
    url_upload: String,
    token: String,
    site_url: String,
    chunk_size_bytes: usize,
    max_concurrency: usize,
    op: Arc<Operation>,
) -> Result<Vec<String>> {
    let client = build_client(300)?;
    let mut completed: Vec<_> = stream::iter(files.into_iter().enumerate())
        .map(|(index, (path, dst))| {
            upload_single_file_api(
                &client,
                path,
                &url_upload,
                &token,
                &site_url,
                dst,
                chunk_size_bytes,
                &op,
            )
            .map_ok(move |dst| (index, dst))
        })
        .buffer_unordered(max_concurrency.min(64))
        .try_collect()
        .await?;
    completed.sort_unstable_by_key(|(index, _)| *index);
    Ok(completed.into_iter().map(|(_, dst)| dst).collect())
}
