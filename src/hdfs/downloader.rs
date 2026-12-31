use super::client::HdfsEndpoint;
use crate::core::auth::get_spnego_header;
use reqwest::{
    header::{AUTHORIZATION, LOCATION},
    Client,
};
use std::{
    io::SeekFrom,
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::{
    fs::{File, OpenOptions},
    io::{AsyncSeekExt, AsyncWriteExt},
    sync::{Mutex, Semaphore},
    task::JoinSet,
};

async fn download_chunk(
    client: Client,
    endpoint: HdfsEndpoint,
    hdfs_path: String,
    offset: u64,
    length: u64,
    out_file: Arc<Mutex<File>>,
    downloaded_counter: Arc<AtomicU64>,
) -> Result<(), String> {
    let mut nn_url = endpoint.url(&hdfs_path, "OPEN")?;
    nn_url
        .query_pairs_mut()
        .append_pair("offset", &offset.to_string())
        .append_pair("length", &length.to_string());
    let auth = get_spnego_header(&endpoint.host)?;

    let nn_res = client
        .get(nn_url)
        .header(AUTHORIZATION, auth)
        .send()
        .await
        .map_err(|e| e.to_string())?;

    if nn_res.status().as_u16() != 307 {
        return Err(format!("Expected 307 redirect, got {}", nn_res.status()));
    }

    let datanode_url = nn_res
        .headers()
        .get(LOCATION)
        .ok_or("Missing Location header in 307 redirect")?
        .to_str()
        .map_err(|e| e.to_string())?
        .to_string();

    let dn_res = client
        .get(&datanode_url)
        .send()
        .await
        .map_err(|e| e.without_url().to_string())?;

    let bytes = checked_chunk(dn_res, offset, length).await?;

    let mut file = out_file.lock().await;
    file.seek(SeekFrom::Start(offset))
        .await
        .map_err(|e| e.to_string())?;
    file.write_all(&bytes).await.map_err(|e| e.to_string())?;

    downloaded_counter.fetch_add(length, Ordering::Relaxed);
    Ok(())
}

async fn checked_chunk(
    response: reqwest::Response,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>, String> {
    if response.status() != reqwest::StatusCode::OK {
        return Err(format!(
            "DataNode returned {} at offset {}",
            response.status(),
            offset
        ));
    }
    let mut response = response;
    let mut bytes = Vec::new();
    while let Some(block) = response
        .chunk()
        .await
        .map_err(|e| e.without_url().to_string())?
    {
        if block.len() as u64 > length - bytes.len() as u64 {
            return Err(format!(
                "DataNode sent more than {} bytes at offset {}",
                length, offset
            ));
        }
        bytes.extend_from_slice(&block);
    }
    if bytes.len() as u64 != length {
        return Err(format!(
            "Incomplete chunk at offset {}: expected {} bytes, received {}",
            offset,
            length,
            bytes.len()
        ));
    }
    Ok(bytes)
}

pub(crate) struct Downloader {
    pub client: Client,
    pub endpoint: HdfsEndpoint,
    pub chunk_size: u64,
    pub semaphore: Arc<Semaphore>,
    pub downloaded_counter: Arc<AtomicU64>,
}

impl Downloader {
    pub async fn download_single_file_to_temp(
        &self,
        hdfs_path: String,
        temp_path: &Path,
        total_size: u64,
    ) -> Result<(), String> {
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(temp_path)
            .await
            .map_err(|e| e.to_string())?;
        file.set_len(total_size).await.map_err(|e| e.to_string())?;
        let shared_file = Arc::new(Mutex::new(file));

        let mut join_set = JoinSet::new();
        let mut offset = 0;

        while offset < total_size {
            let len = self.chunk_size.min(total_size - offset);
            let permit = self
                .semaphore
                .clone()
                .acquire_owned()
                .await
                .map_err(|e| e.to_string())?;

            while let Some(result) = join_set.try_join_next() {
                result.map_err(|e| e.to_string())??;
            }
            let c_client = self.client.clone();
            let endpoint = self.endpoint.clone();
            let c_path = hdfs_path.clone();
            let c_file = shared_file.clone();
            let c_counter = self.downloaded_counter.clone();

            join_set.spawn(async move {
                let res =
                    download_chunk(c_client, endpoint, c_path, offset, len, c_file, c_counter)
                        .await;
                drop(permit);
                res
            });

            offset += len;
        }

        while let Some(task_res) = join_set.join_next().await {
            task_res.map_err(|e| e.to_string())??;
        }

        shared_file
            .lock()
            .await
            .flush()
            .await
            .map_err(|e| e.to_string())?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{io::AsyncReadExt, net::TcpListener};

    async fn response(status: u16) -> reqwest::Response {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 1024];
            let _ = socket.read(&mut request).await.unwrap();
            let header = format!(
                "HTTP/1.1 {} Test\r\nContent-Length: 3\r\nConnection: close\r\n\r\nabc",
                status
            );
            socket.write_all(header.as_bytes()).await.unwrap();
        });
        Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .get(format!("http://{}/data", addr))
            .send()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn exact_chunk_is_accepted() {
        let data = checked_chunk(response(200).await, 7, 3).await.unwrap();
        assert_eq!(data, b"abc");
    }

    #[tokio::test]
    async fn short_and_long_chunks_are_rejected() {
        for length in [2, 4] {
            let error = checked_chunk(response(200).await, 7, length)
                .await
                .unwrap_err();
            assert!(error.contains("offset 7"));
        }
    }

    #[tokio::test]
    async fn another_redirect_is_not_file_data() {
        let error = checked_chunk(response(307).await, 0, 3).await.unwrap_err();
        assert!(error.contains("307"));
    }
}
