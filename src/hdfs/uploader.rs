use crate::core::auth::get_spnego_header;
use futures_util::stream;
use reqwest::{
    header::{AUTHORIZATION, LOCATION},
    Client,
};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use tokio::{fs::File, io::AsyncReadExt};

pub(crate) async fn upload_single_file_hdfs(
    client: Client,
    host: String,
    port: u16,
    local_path: String,
    hdfs_dest_path: String,
    overwrite: bool,
    use_https: bool,
    uploaded_counter: Arc<AtomicU64>,
) -> Result<u64, String> {
    let scheme = if use_https { "https" } else { "http" };
    let nn_url = format!(
        "{}://{}:{}/webhdfs/v1{}?op=CREATE&overwrite={}",
        scheme, host, port, hdfs_dest_path, overwrite
    );
    let auth = get_spnego_header(&host)?;

    let nn_res = client
        .put(&nn_url)
        .header(AUTHORIZATION, auth)
        .send()
        .await
        .map_err(|e| e.to_string())?;

    if nn_res.status().as_u16() != 307 {
        let status = nn_res.status();
        let err_body = nn_res.text().await.unwrap_or_default();
        return Err(format!(
            "Expected 307 redirect from NameNode, got {}: {}",
            status, err_body
        ));
    }

    let datanode_url = nn_res
        .headers()
        .get(LOCATION)
        .ok_or("Missing Location header in 307 redirect")?
        .to_str()
        .map_err(|e| e.to_string())?
        .to_string();

    let file = File::open(&local_path)
        .await
        .map_err(|e| format!("Gagal membuka file lokal '{}': {}", local_path, e))?;
    let file_size = file.metadata().await.map_err(|e| e.to_string())?.len();
    let counter_clone = uploaded_counter.clone();

    let stream = stream::unfold(file, move |mut f| {
        let c = counter_clone.clone();
        async move {
            let mut buf = vec![0u8; 1024 * 1024];
            match f.read(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    buf.truncate(n);
                    c.fetch_add(n as u64, Ordering::Relaxed);
                    Some((Ok::<Vec<u8>, std::io::Error>(buf), f))
                }
                Err(e) => Some((Err(e), f)),
            }
        }
    });

    let body = reqwest::Body::wrap_stream(stream);
    let dn_res = client
        .put(&datanode_url)
        .header("Content-Type", "application/octet-stream")
        .body(body)
        .send()
        .await
        .map_err(|e| e.to_string())?
        .error_for_status()
        .map_err(|e| format!("DataNode upload error: {}", e))?;

    if dn_res.status().as_u16() != 201 {
        return Err(format!("Expected 201 Created, got {}", dn_res.status()));
    }

    Ok(file_size)
}
