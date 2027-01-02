use super::client::HdfsEndpoint;
use crate::core::{
    auth::spnego_header,
    error::{Error, Kind, Result},
    resources::{Lease, Operation},
};
use futures_util::{stream, StreamExt, TryStreamExt};
use reqwest::{
    header::{AUTHORIZATION, LOCATION},
    Client,
};
use std::{
    io::{Read, SeekFrom},
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::{
    fs::OpenOptions,
    io::{AsyncSeekExt, AsyncWriteExt},
    runtime::Handle,
    sync::Mutex,
};

async fn fetch_chunk(
    client: &Client,
    endpoint: &HdfsEndpoint,
    path: &str,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>> {
    let mut url = endpoint.url(path, "OPEN")?;
    url.query_pairs_mut()
        .append_pair("offset", &offset.to_string())
        .append_pair("length", &length.to_string());
    let auth = spnego_header(&endpoint.host).await?;
    let nn = client.get(url).header(AUTHORIZATION, auth).send().await?;
    if nn.status().as_u16() != 307 {
        return Err(Error::http(nn.status(), "expected 307 NameNode redirect"));
    }
    let location = nn
        .headers()
        .get(LOCATION)
        .ok_or_else(|| Error::new(Kind::Integrity, "Missing Location in 307 redirect"))?
        .to_str()
        .map_err(|_| Error::new(Kind::Integrity, "Invalid Location header"))?;
    let dn = client.get(location).send().await?;
    checked_chunk(dn, offset, length).await
}
async fn checked_chunk(
    mut response: reqwest::Response,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>> {
    if response.status() != reqwest::StatusCode::OK {
        return Err(Error::http(
            response.status(),
            &format!("DataNode offset {}", offset),
        ));
    }
    let mut bytes = Vec::new();
    let len = usize::try_from(length).map_err(|_| Error::new(Kind::Resource, "Chunk too large"))?;
    bytes
        .try_reserve_exact(len)
        .map_err(|_| Error::new(Kind::Resource, "Cannot allocate download buffer"))?;
    while let Some(block) = response.chunk().await? {
        if block.len() > len - bytes.len() {
            return Err(Error::new(
                Kind::Integrity,
                format!(
                    "DataNode sent more than {} bytes at offset {}",
                    length, offset
                ),
            ));
        }
        bytes.extend_from_slice(&block);
    }
    if bytes.len() != len {
        return Err(Error::transient(
            Kind::Integrity,
            format!(
                "Incomplete chunk at offset {}: expected {}, received {}",
                offset,
                length,
                bytes.len()
            ),
        ));
    }
    Ok(bytes)
}
#[derive(Clone)]
pub(crate) struct Downloader {
    pub client: Client,
    pub endpoint: HdfsEndpoint,
    pub chunk_size: u64,
    pub concurrency: usize,
    pub downloaded_counter: Arc<AtomicU64>,
    pub op: Arc<Operation>,
}
impl Downloader {
    pub async fn chunk(&self, path: &str, offset: u64, len: u64) -> Result<(Vec<u8>, Lease)> {
        let lease = self.op.reserve(len as usize).await?;
        let bytes = self
            .op
            .retry_read("OPEN", Some(offset), || {
                fetch_chunk(&self.client, &self.endpoint, path, offset, len)
            })
            .await?;
        Ok((bytes, lease))
    }
    pub async fn download_single_file_to_temp(
        &self,
        hdfs_path: String,
        temp_path: &Path,
        total_size: u64,
    ) -> Result<()> {
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(temp_path)
            .await?;
        file.set_len(total_size).await?;
        let file = Mutex::new(file);
        // No detached download tasks: dropping the stream cancels outstanding GETs.
        let file = Arc::new(file);
        let file_for_work = file.clone();
        let downloader = self.clone();
        stream::iter((0..total_size).step_by(self.chunk_size as usize))
            .map(move |offset| {
                let file = file_for_work.clone();
                let d = downloader.clone();
                let path = hdfs_path.clone();
                async move {
                    let len = d.chunk_size.min(total_size - offset);
                    let (bytes, _lease) = d.chunk(&path, offset, len).await?;
                    d.op.check()?;
                    let mut f = file.lock().await;
                    f.seek(SeekFrom::Start(offset)).await?;
                    f.write_all(&bytes).await?;
                    d.downloaded_counter.fetch_add(len, Ordering::Relaxed);
                    Ok::<(), Error>(())
                }
            })
            .buffer_unordered(self.concurrency)
            .try_for_each(|_| async { Ok(()) })
            .await?;
        file.lock().await.flush().await?;
        Ok(())
    }
    pub fn reader(&self, path: String, size: u64) -> ChunkReader {
        ChunkReader {
            downloader: self.clone(),
            path,
            size,
            offset: 0,
            cursor: 0,
            bytes: Vec::new(),
            lease: None,
            handle: Handle::current(),
        }
    }
}
// Used only on a blocking compression thread. A range is fetched, validated,
// then consumed in order before requesting the next range.
pub(crate) struct ChunkReader {
    downloader: Downloader,
    path: String,
    size: u64,
    offset: u64,
    cursor: usize,
    bytes: Vec<u8>,
    lease: Option<Lease>,
    handle: Handle,
}
impl Read for ChunkReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let to_io = |e| std::io::Error::new(std::io::ErrorKind::Other, e);
        self.downloader.op.check().map_err(to_io)?;
        if out.is_empty() {
            return Ok(0);
        }
        if self.cursor == self.bytes.len() {
            self.bytes = Vec::new();
            self.lease = None;
            if self.offset == self.size {
                return Ok(0);
            }
            let len = self.downloader.chunk_size.min(self.size - self.offset);
            let (bytes, lease) = self
                .handle
                .block_on(self.downloader.chunk(&self.path, self.offset, len))
                .map_err(to_io)?;
            self.offset += len;
            self.downloader
                .downloaded_counter
                .fetch_add(len, Ordering::Relaxed);
            self.bytes = bytes;
            self.lease = Some(lease);
            self.cursor = 0;
        }
        let n = out.len().min(self.bytes.len() - self.cursor);
        out[..n].copy_from_slice(&self.bytes[self.cursor..self.cursor + n]);
        self.cursor += n;
        Ok(n)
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
            assert!(error.message.contains("offset 7"));
        }
    }

    #[tokio::test]
    async fn another_redirect_is_not_file_data() {
        let error = checked_chunk(response(307).await, 0, 3).await.unwrap_err();
        assert!(error.message.contains("307"));
    }
}
