use super::client::HdfsEndpoint;
use crate::core::auth::spnego_header;
use crate::core::error::{Error, Kind, Result};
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
    endpoint: HdfsEndpoint,
    local_path: String,
    hdfs_dest_path: String,
    overwrite: bool,
    uploaded_counter: Arc<AtomicU64>,
) -> Result<u64> {
    let mut nn_url = endpoint.url(&hdfs_dest_path, "CREATE")?;
    nn_url
        .query_pairs_mut()
        .append_pair("overwrite", &overwrite.to_string());
    let auth = spnego_header(&endpoint.host).await?;

    let nn_res = client
        .put(nn_url)
        .header(AUTHORIZATION, auth)
        .send()
        .await?;

    if nn_res.status().as_u16() != 307 {
        return Err(Error::http(
            nn_res.status(),
            "expected 307 NameNode redirect",
        ));
    }

    let datanode_url = nn_res
        .headers()
        .get(LOCATION)
        .ok_or("Missing Location header in 307 redirect")?
        .to_str()
        .map_err(|_| Error::new(Kind::Integrity, "Invalid Location header"))?
        .to_string();

    let file = File::open(&local_path).await?;
    let file_size = file.metadata().await?.len();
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
        .header(reqwest::header::CONTENT_LENGTH, file_size)
        .body(body)
        .send()
        .await?;

    if dn_res.status().as_u16() != 201 {
        return Err(Error::http(dn_res.status(), "expected 201 Created"));
    }

    Ok(file_size)
}
