use reqwest::{
    multipart::{Form, Part},
    Client,
};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{
    fs::File,
    io::{AsyncReadExt, BufReader as tBufReader},
    sync::Semaphore,
    task::JoinSet,
};

async fn upload_single_file_api(
    client: Client,
    file_path: String,
    url_upload: String,
    token: String,
    site_url: String,
    file_dst: String,
    chunk_size_bytes: usize,
) -> Result<String, String> {
    let path = Path::new(&file_path);
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string();

    let content_type = mime_guess::from_path(path)
        .first_or_octet_stream()
        .to_string();

    let file = File::open(path)
        .await
        .map_err(|e| format!("Gagal membuka {}: {}", file_path, e))?;
    let mut reader = tBufReader::with_capacity(chunk_size_bytes, file);
    let mut buf = vec![0u8; chunk_size_bytes];

    loop {
        let n = reader
            .read(&mut buf)
            .await
            .map_err(|e| format!("Gagal membaca chunk {}: {}", file_path, e))?;
        if n == 0 {
            break;
        }

        let part = Part::bytes(buf[..n].to_vec())
            .file_name(file_name.clone())
            .mime_str(&content_type)
            .map_err(|e| e.to_string())?;

        let form = Form::new()
            .text("site_url", site_url.clone())
            .text("file_path", file_dst.clone())
            .part("file", part);

        let res = client
            .post(&url_upload)
            .bearer_auth(&token)
            .multipart(form)
            .send()
            .await
            .map_err(|e| format!("Request error pada {}: {:?}", file_path, e))?;

        if !res.status().is_success() {
            let status = res.status();
            let err_body = res.text().await.unwrap_or_default();
            return Err(format!(
                "HTTP {} saat upload {}: {}",
                status, file_path, err_body
            ));
        }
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
) -> Result<Vec<String>, String> {
    let client = Client::builder()
        .no_proxy()
        .danger_accept_invalid_certs(true) // <-- izinkan sertifikat SSL internal/self-signed
        .timeout(Duration::from_secs(300))
        .build()
        .map_err(|e| e.to_string())?;

    let semaphore = Arc::new(Semaphore::new(max_concurrency.max(1)));
    let mut join_set = JoinSet::new();

    for (file_path, file_dst) in files {
        let permit = semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| e.to_string())?;

        let c_client = client.clone();
        let c_url = url_upload.clone();
        let c_token = token.clone();
        let c_site = site_url.clone();

        join_set.spawn(async move {
            let res = upload_single_file_api(
                c_client,
                file_path,
                c_url,
                c_token,
                c_site,
                file_dst,
                chunk_size_bytes,
            )
            .await;
            drop(permit);
            res
        });
    }

    let mut completed = Vec::with_capacity(join_set.len());
    while let Some(task_res) = join_set.join_next().await {
        let dst = task_res.map_err(|e| e.to_string())??;
        completed.push(dst);
    }

    Ok(completed)
}
