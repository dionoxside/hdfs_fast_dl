use crate::core::auth::get_spnego_header;
use reqwest::{
    header::{AUTHORIZATION, LOCATION},
    Client,
};
use std::{
    io::SeekFrom,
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
    host: String,
    port: u16,
    hdfs_path: String,
    offset: u64,
    length: u64,
    out_file: Arc<Mutex<File>>,
    use_https: bool,
    downloaded_counter: Arc<AtomicU64>,
) -> Result<(), String> {
    let scheme = if use_https { "https" } else { "http" };
    let nn_url = format!(
        "{}://{}:{}/webhdfs/v1{}?op=OPEN&offset={}&length={}",
        scheme, host, port, hdfs_path, offset, length
    );
    let auth = get_spnego_header(&host)?;

    let nn_res = client
        .get(&nn_url)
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
        .map_err(|e| e.to_string())?
        .error_for_status()
        .map_err(|e| e.to_string())?;

    let bytes = dn_res.bytes().await.map_err(|e| e.to_string())?;
    let chunk_len = bytes.len() as u64;

    let mut file = out_file.lock().await;
    file.seek(SeekFrom::Start(offset))
        .await
        .map_err(|e| e.to_string())?;
    file.write_all(&bytes).await.map_err(|e| e.to_string())?;

    downloaded_counter.fetch_add(chunk_len, Ordering::Relaxed);
    Ok(())
}

pub(crate) async fn download_single_file_to_temp(
    client: Client,
    host: String,
    port: u16,
    hdfs_path: String,
    temp_path: String,
    total_size: u64,
    chunk_size: u64,
    semaphore: Arc<Semaphore>,
    use_https: bool,
    downloaded_counter: Arc<AtomicU64>,
) -> Result<(), String> {
    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&temp_path)
        .await
        .map_err(|e| e.to_string())?;
    file.set_len(total_size).await.map_err(|e| e.to_string())?;
    let shared_file = Arc::new(Mutex::new(file));

    let mut join_set = JoinSet::new();
    let mut offset = 0;

    while offset < total_size {
        let len = std::cmp::min(chunk_size, total_size - offset);
        let permit = semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| e.to_string())?;

        let c_client = client.clone();
        let c_host = host.clone();
        let c_path = hdfs_path.clone();
        let c_file = shared_file.clone();
        let c_counter = downloaded_counter.clone();

        join_set.spawn(async move {
            let res = download_chunk(
                c_client, c_host, port, c_path, offset, len, c_file, use_https, c_counter,
            )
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
