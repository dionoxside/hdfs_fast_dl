use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use flate2::read::MultiGzDecoder;
use futures_util::stream;
use libloading::{Library, Symbol};
use mime_guess;
use pyo3::exceptions::PyRuntimeError;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use reqwest::{
    header::{HeaderValue, AUTHORIZATION, LOCATION},
    multipart::{Form, Part},
    redirect::Policy,
    Client,
};
use serde::Deserialize;
use std::{
    ffi::c_void,
    format,
    fs::File as StdFile,
    io::{BufRead, BufReader, BufWriter, Read, SeekFrom, Write},
    path::Path,
    ptr,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::{
    fs::{File, OpenOptions},
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader as tBufReader},
    runtime::Builder,
    sync::{Mutex, Semaphore},
    task::{spawn_blocking, JoinSet},
};
use zip::unstable::write::FileOptionsExt;
use zip::{write::SimpleFileOptions, AesMode, CompressionMethod, ZipWriter};
#[repr(C)]
struct GssBufferDesc {
    length: usize,
    value: *mut c_void,
}

#[repr(C)]
struct GssOidDesc {
    length: u32,
    elements: *mut c_void,
}

static HOSTBASED_SERVICE_OID_BYTES: [u8; 10] =
    [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x01, 0x04];

type GssImportNameFn = unsafe extern "C" fn(
    minor_status: *mut u32,
    input_name_buffer: *const GssBufferDesc,
    input_name_type: *const GssOidDesc,
    output_name: *mut *mut c_void,
) -> u32;

type GssInitSecContextFn = unsafe extern "C" fn(
    minor_status: *mut u32,
    initiator_cred_handle: *mut c_void,
    context_handle: *mut *mut c_void,
    target_name: *mut c_void,
    mech_type: *const GssOidDesc,
    req_flags: u32,
    time_req: u32,
    input_chan_bindings: *const c_void,
    input_token: *const GssBufferDesc,
    actual_mech_type: *mut *mut GssOidDesc,
    output_token: *mut GssBufferDesc,
    ret_flags: *mut u32,
    time_rec: *mut u32,
) -> u32;

type GssReleaseBufferFn = unsafe extern "C" fn(*mut u32, *mut GssBufferDesc) -> u32;
type GssReleaseNameFn = unsafe extern "C" fn(*mut u32, *mut *mut c_void) -> u32;
type GssDeleteSecContextFn =
    unsafe extern "C" fn(*mut u32, *mut *mut c_void, *mut GssBufferDesc) -> u32;

fn py_print_progress(msg: &str) {
    Python::with_gil(|py| {
        if let Ok(builtins) = py.import("builtins") {
            let kwargs = pyo3::types::PyDict::new(py);
            let _ = kwargs.set_item("flush", true);
            let _ = builtins.call_method("print", (msg.trim(),), Some(kwargs));
        }
    });
}

fn get_spnego_header(host: &str) -> Result<HeaderValue, String> {
    unsafe {
        let lib = Library::new("libgssapi_krb5.so.2")
            .or_else(|_| Library::new("libgssapi_krb5.so"))
            .map_err(|e| {
                format!(
                    "Could not load system Kerberos library (libgssapi_krb5.so.2): {}",
                    e
                )
            })?;

        let gss_import_name: Symbol<GssImportNameFn> =
            lib.get(b"gss_import_name").map_err(|e| e.to_string())?;
        let gss_init_sec_context: Symbol<GssInitSecContextFn> = lib
            .get(b"gss_init_sec_context")
            .map_err(|e| e.to_string())?;
        let gss_release_buffer: Symbol<GssReleaseBufferFn> =
            lib.get(b"gss_release_buffer").map_err(|e| e.to_string())?;
        let gss_release_name: Symbol<GssReleaseNameFn> =
            lib.get(b"gss_release_name").map_err(|e| e.to_string())?;
        let gss_delete_sec_context: Symbol<GssDeleteSecContextFn> = lib
            .get(b"gss_delete_sec_context")
            .map_err(|e| e.to_string())?;

        let mut service_bytes = format!("HTTP@{}", host).into_bytes();
        let input_buf = GssBufferDesc {
            length: service_bytes.len(),
            value: service_bytes.as_mut_ptr() as *mut c_void,
        };
        let oid = GssOidDesc {
            length: HOSTBASED_SERVICE_OID_BYTES.len() as u32,
            elements: HOSTBASED_SERVICE_OID_BYTES.as_ptr() as *mut c_void,
        };

        let mut minor: u32 = 0;
        let mut target_name: *mut c_void = ptr::null_mut();

        let major = gss_import_name(&mut minor, &input_buf, &oid, &mut target_name);
        if major != 0 {
            return Err(format!(
                "gss_import_name failed (major={}, minor={})",
                major, minor
            ));
        }

        let mut ctx: *mut c_void = ptr::null_mut();
        let mut out_token = GssBufferDesc {
            length: 0,
            value: ptr::null_mut(),
        };

        let major = gss_init_sec_context(
            &mut minor,
            ptr::null_mut(),
            &mut ctx,
            target_name,
            ptr::null(),
            0,
            0,
            ptr::null(),
            ptr::null(),
            ptr::null_mut(),
            &mut out_token,
            ptr::null_mut(),
            ptr::null_mut(),
        );

        if major != 0 && major != 1 {
            gss_release_name(&mut minor, &mut target_name);
            return Err(format!(
                "gss_init_sec_context failed (major={}, minor={}). Did you run kinit?",
                major, minor
            ));
        }

        let token_slice =
            std::slice::from_raw_parts(out_token.value as *const u8, out_token.length);
        let encoded = BASE64.encode(token_slice);

        gss_release_buffer(&mut minor, &mut out_token);
        if !ctx.is_null() {
            gss_delete_sec_context(&mut minor, &mut ctx, ptr::null_mut());
        }
        gss_release_name(&mut minor, &mut target_name);

        HeaderValue::from_str(&format!("Negotiate {}", encoded)).map_err(|e| e.to_string())
    }
}

#[derive(Debug, Deserialize)]
struct FileStatusWrapper {
    #[serde(rename = "FileStatus")]
    file_status: FileStatus,
}

#[derive(Debug, Deserialize)]
struct FileStatus {
    length: u64,
}

#[derive(Debug, Deserialize)]
struct ListStatusWrapper {
    #[serde(rename = "FileStatuses")]
    file_statuses: FileStatuses,
}

#[derive(Debug, Deserialize)]
struct FileStatuses {
    #[serde(rename = "FileStatus")]
    file_status: Vec<HdfsEntryStatus>,
}

#[derive(Debug, Deserialize)]
struct HdfsEntryStatus {
    #[serde(rename = "pathSuffix")]
    path_suffix: String,
    #[serde(rename = "type")]
    entry_type: String, // "FILE" atau "DIRECTORY"
    length: u64,
}

async fn fetch_hdfs_file_details(
    host: String,
    port: u16,
    hdfs_dir: String,
    suffix_filter: Option<Vec<String>>,
    recursive: bool,
    use_https: bool,
) -> Result<Vec<(String, String, u64)>, String> {
    let client = Client::builder()
        .no_proxy()
        .danger_accept_invalid_certs(true)
        .redirect(Policy::none())
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| e.to_string())?;

    let scheme = if use_https { "https" } else { "http" };
    let trimmed = hdfs_dir.trim().trim_end_matches('/');
    let clean_root = if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{}", trimmed)
    };
    let mut dirs_to_scan = vec![clean_root];
    // let mut results = Vec::new();
    let mut results: Vec<(String, String, u64)> = Vec::new();
    while let Some(current_dir) = dirs_to_scan.pop() {
        let api_dir = if current_dir.is_empty() {
            "/"
        } else {
            &current_dir
        };
        let url = format!(
            "{}://{}:{}/webhdfs/v1{}?op=LISTSTATUS",
            scheme, host, port, api_dir
        );
        let auth = get_spnego_header(&host)?;

        let res = client
            .get(&url)
            .header(AUTHORIZATION, auth)
            .send()
            .await
            .map_err(|e| e.to_string())?
            .error_for_status()
            .map_err(|e| format!("Gagal LISTSTATUS pada '{}': {}", api_dir, e))?;

        let wrapper: ListStatusWrapper = res.json().await.map_err(|e| e.to_string())?;

        for item in wrapper.file_statuses.file_status {
            let full_path = format!("{}/{}", current_dir, item.path_suffix);

            if item.entry_type == "DIRECTORY" {
                if recursive {
                    dirs_to_scan.push(full_path);
                }
            } else if item.entry_type == "FILE" {
                let match_suffix = match &suffix_filter {
                    Some(filters) if !filters.is_empty() => {
                        filters.iter().any(|sfx| item.path_suffix.ends_with(sfx))
                    }
                    _ => true,
                };
                if match_suffix {
                    results.push((full_path, item.path_suffix, item.length));
                }
            }
        }
    }

    // Urutkan berdasarkan full_path agar rapi
    results.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(results)
}

async fn get_file_size(
    client: &Client,
    host: &str,
    port: u16,
    hdfs_path: &str,
    use_https: bool,
) -> Result<u64, String> {
    let scheme = if use_https { "https" } else { "http" };
    let url = format!(
        "{}://{}:{}/webhdfs/v1{}?op=GETFILESTATUS",
        scheme, host, port, hdfs_path
    );
    let auth = get_spnego_header(host)?;

    let res = client
        .get(&url)
        .header(AUTHORIZATION, auth)
        .send()
        .await
        .map_err(|e| e.to_string())?
        .error_for_status()
        .map_err(|e| e.to_string())?;

    let meta: FileStatusWrapper = res.json().await.map_err(|e| e.to_string())?;
    Ok(meta.file_status.length)
}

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

async fn download_single_file_to_temp(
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

async fn upload_single_file_api(
    client: reqwest::Client,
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
            .map_err(|e| format!("Request error pada {}: {}", file_path, e))?;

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

fn render_bar(pct: f64) -> String {
    let width: usize = 25;
    let filled = ((pct / 100.0) * width as f64).round() as usize;
    let empty = width.saturating_sub(filled);
    format!("[{}{}]", "=".repeat(filled), "-".repeat(empty))
}

// ============================================================================
// METHOD 1: DOWNLOAD & ZIP BIASA (1 atau banyak file -> 1 file .zip)
// ============================================================================
fn create_zip_archive(
    entries: Vec<(String, String)>,
    output_path: String,
    compression_level: i64,
    password: Option<String>,
    encryption: Option<String>,
    compressed_counter: Arc<AtomicU64>,
) -> Result<(), String> {
    let output_file = StdFile::create(&output_path).map_err(|e| e.to_string())?;
    let writer = BufWriter::with_capacity(1024 * 1024, output_file);
    let mut zip = ZipWriter::new(writer);
    let method = if compression_level == 0 {
        CompressionMethod::Stored
    } else {
        CompressionMethod::Deflated
    };
    let mut options = SimpleFileOptions::default()
        .compression_method(method)
        .compression_level(if compression_level == 0 {
            None
        } else {
            Some(compression_level)
        })
        .large_file(true);
    if let Some(ref pwd) = password {
        let is_aes = encryption
            .map(|e| e.eq_ignore_ascii_case("aes"))
            .unwrap_or(false);
        if is_aes {
            options = options.with_aes_encryption(AesMode::Aes256, pwd);
        } else {
            options = options.with_deprecated_encryption(pwd.as_bytes());
        }
    }
    let mut buf = vec![0u8; 1024 * 1024];
    for (raw_path, inner_filename) in entries {
        let input_file = StdFile::open(&raw_path).map_err(|e| e.to_string())?;
        let mut reader = BufReader::with_capacity(1024 * 1024, input_file);
        zip.start_file(&inner_filename, options)
            .map_err(|e| e.to_string())?;
        loop {
            let n = Read::read(&mut reader, &mut buf).map_err(|e| e.to_string())?;
            if n == 0 {
                break;
            }
            Write::write_all(&mut zip, &buf[..n]).map_err(|e| e.to_string())?;
            compressed_counter.fetch_add(n as u64, Ordering::Relaxed);
        }
    }
    zip.finish().map_err(|e| e.to_string())?;
    Ok(())
}
async fn run_standard_pipeline(
    host: String,
    port: u16,
    hdfs_paths: Vec<String>,
    output_zip_path: String,
    inner_names: Option<Vec<String>>,
    chunk_size_mb: u64,
    concurrency: usize,
    compression_level: i64,
    password: Option<String>,
    encryption: Option<String>,
    use_https: bool,
    show_progress: bool,
) -> Result<u64, String> {
    if hdfs_paths.is_empty() {
        return Err("hdfs_paths list cannot be empty".to_string());
    }
    if !(0..=9).contains(&compression_level) {
        return Err("compression_level must be between 0 and 9".to_string());
    }
    let chunk_size = chunk_size_mb * 1024 * 1024;
    let client = Client::builder()
        .no_proxy()
        .danger_accept_invalid_certs(true)
        .redirect(Policy::none())
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| e.to_string())?;
    if show_progress {
        py_print_progress(&format!(
            "Checking metadata for {} file(s)...",
            hdfs_paths.len()
        ));
    }
    let mut file_metas = Vec::new();
    let mut total_bytes: u64 = 0;
    let custom_name = inner_names.unwrap_or_default();
    for (idx, path) in hdfs_paths.into_iter().enumerate() {
        let size = get_file_size(&client, &host, port, &path, use_https).await?;
        total_bytes += size;
        let inner_name = custom_name
            .get(idx)
            .filter(|n| !n.trim().is_empty())
            .cloned()
            .unwrap_or_else(|| {
                Path::new(&path)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| format!("file_{}", idx))
            });
        file_metas.push((idx, path, inner_name, size));
    }
    let downloaded_counter = Arc::new(AtomicU64::new(0));
    let dl_done = Arc::new(AtomicBool::new(false));
    let monitor_handle = if show_progress {
        let c_counter = downloaded_counter.clone();
        let c_done = dl_done.clone();
        Some(tokio::spawn(async move {
            let start = Instant::now();
            let mut last_pct: i32 = -10;
            while !c_done.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(250)).await;
                let done_bytes = c_counter.load(Ordering::Relaxed);
                let pct = if total_bytes > 0 {
                    (done_bytes as f64 / total_bytes as f64) * 100.0
                } else {
                    100.0
                };
                let pct_int = pct as i32;
                if pct_int >= last_pct + 10 {
                    last_pct = pct_int;
                    let elapsed = start.elapsed().as_secs_f64().max(0.001);
                    let speed_mb = (done_bytes as f64 / (1024.0 * 1024.0)) / elapsed;
                    let msg = format!(
                        "[DOWNLOAD] {} {:5.1}% | {:.2}/{:.2} MB ({:.2} MB/s)",
                        render_bar(pct),
                        pct,
                        done_bytes as f64 / (1024.0 * 1024.0),
                        total_bytes as f64 / (1024.0 * 1024.0),
                        speed_mb
                    );
                    py_print_progress(&msg);
                }
            }
        }))
    } else {
        None
    };
    let semaphore = Arc::new(Semaphore::new(concurrency));
    let mut file_tasks = JoinSet::new();
    let mut temp_entries = Vec::new();
    for (idx, hdfs_path, inner_filename, size) in file_metas {
        let temp_raw_path = format!("{}.{}.tmp", output_zip_path, idx);
        temp_entries.push((idx, temp_raw_path.clone(), inner_filename));
        let c_client = client.clone();
        let c_host = host.clone();
        let c_sem = semaphore.clone();
        let c_counter = downloaded_counter.clone();
        file_tasks.spawn(async move {
            download_single_file_to_temp(
                c_client,
                c_host,
                port,
                hdfs_path,
                temp_raw_path,
                size,
                chunk_size,
                c_sem,
                use_https,
                c_counter,
            )
            .await
        });
    }
    while let Some(res) = file_tasks.join_next().await {
        res.map_err(|e| e.to_string())??;
    }
    dl_done.store(true, Ordering::Relaxed);
    if let Some(h) = monitor_handle {
        let _ = h.await;
        py_print_progress(&format!(
            "[DOWNLOAD] {} 100.0% | {:.2}/{:.2} MB - Selesai!",
            render_bar(100.0),
            total_bytes as f64 / (1024.0 * 1024.0),
            total_bytes as f64 / (1024.0 * 1024.0)
        ));
    }
    temp_entries.sort_by_key(|(idx, _, _)| *idx);
    let zip_entries: Vec<(String, String)> = temp_entries
        .iter()
        .map(|(_, temp, name)| (temp.clone(), name.clone()))
        .collect();
    let compressed_counter = Arc::new(AtomicU64::new(0));
    let zip_done = Arc::new(AtomicBool::new(false));
    let zip_monitor = if show_progress {
        let c_counter = compressed_counter.clone();
        let c_done = zip_done.clone();
        Some(tokio::spawn(async move {
            let start = Instant::now();
            let mut last_pct: i32 = -10;
            while !c_done.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(250)).await;
                let done_bytes = c_counter.load(Ordering::Relaxed);
                let pct = if total_bytes > 0 {
                    (done_bytes as f64 / total_bytes as f64) * 100.0
                } else {
                    100.0
                };
                let pct_int = pct as i32;
                if pct_int >= last_pct + 10 {
                    last_pct = pct_int;
                    let elapsed = start.elapsed().as_secs_f64().max(0.001);
                    let speed_mb = (done_bytes as f64 / (1024.0 * 1024.0)) / elapsed;
                    let msg = format!(
                        "[ZIPPING ] {} {:5.1}% | {:.2}/{:.2} MB ({:.2} MB/s)",
                        render_bar(pct),
                        pct,
                        done_bytes as f64 / (1024.0 * 1024.0),
                        total_bytes as f64 / (1024.0 * 1024.0),
                        speed_mb
                    );
                    py_print_progress(&msg);
                }
            }
        }))
    } else {
        None
    };
    let out_clone = output_zip_path.clone();
    let c_counter = compressed_counter.clone();
    spawn_blocking(move || {
        create_zip_archive(
            zip_entries,
            out_clone,
            compression_level,
            password,
            encryption.clone(),
            c_counter,
        )
    })
    .await
    .map_err(|e| e.to_string())??;
    zip_done.store(true, Ordering::Relaxed);
    if let Some(h) = zip_monitor {
        let _ = h.await;
        py_print_progress(&format!(
            "[ZIPPING ] {} 100.0% | {:.2}/{:.2} MB - Selesai!",
            render_bar(100.0),
            total_bytes as f64 / (1024.0 * 1024.0),
            total_bytes as f64 / (1024.0 * 1024.0)
        ));
    }
    for (_, temp_path, _) in temp_entries {
        let _ = tokio::fs::remove_file(&temp_path).await;
    }
    Ok(total_bytes)
}
// ============================================================================
// METHOD 2: DOWNLOAD & SPLIT PER ROW -> 1 FILE .ZIP TUNGGAL
// ============================================================================
fn write_split_rows_to_zip<W: Write + std::io::Seek>(
    zip: &mut ZipWriter<W>,
    raw_path: &str,
    source_filename: &str,
    custom_inner_names: Option<&str>,
    rows_per_file: usize,
    has_header: bool,
    compression_level: i64,
    password: Option<&str>,
    encryption: Option<String>,
    rows_counter: &Arc<AtomicU64>,
) -> Result<usize, String> {
    let is_gz = source_filename.to_lowercase().ends_with(".gz")
        || source_filename.to_lowercase().ends_with(".gzip");
    let clean_name = if is_gz {
        source_filename
            .strip_suffix(".gz")
            .or_else(|| source_filename.strip_suffix(".GZ"))
            .or_else(|| source_filename.strip_suffix(".gzip"))
            .or_else(|| source_filename.strip_suffix(".GZIP"))
            .unwrap_or(source_filename)
    } else {
        source_filename
    };
    let clean_path = Path::new(clean_name);
    let default_stem = clean_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("output");
    let default_ext = clean_path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("");
    let (base_stem, inner_text) = match custom_inner_names
        .map(|n| n.trim())
        .filter(|n| !n.is_empty())
    {
        Some(custom) => {
            let cp = Path::new(custom);
            let stem = cp.file_stem().and_then(|s| s.to_str()).unwrap_or(custom);
            let ext = cp
                .extension()
                .and_then(|e| e.to_str())
                .unwrap_or(default_ext);
            (stem, ext)
        }
        None => (default_stem, default_ext),
    };
    let method = if compression_level == 0 {
        CompressionMethod::Stored
    } else {
        CompressionMethod::Deflated
    };
    let mut options = SimpleFileOptions::default()
        .compression_method(method)
        .compression_level(if compression_level == 0 {
            None
        } else {
            Some(compression_level)
        })
        .large_file(true);
    if let Some(pwd) = password {
        let is_aes = encryption
            .map(|e| e.eq_ignore_ascii_case("aes"))
            .unwrap_or(false);
        if is_aes {
            options = options.with_aes_encryption(AesMode::Aes256, pwd);
        } else {
            options = options.with_deprecated_encryption(pwd.as_bytes());
        }
    }
    let input_file = StdFile::open(raw_path).map_err(|e| e.to_string())?;
    let raw_reader = BufReader::with_capacity(1024 * 1024, input_file);
    let boxed_read: Box<dyn Read> = if is_gz {
        Box::new(MultiGzDecoder::new(raw_reader))
    } else {
        Box::new(raw_reader)
    };
    let mut line_reader = BufReader::with_capacity(1024 * 1024, boxed_read);
    let mut header_bytes: Option<Vec<u8>> = None;
    let mut line_buf = Vec::with_capacity(8192);
    if has_header {
        let n = line_reader
            .read_until(b'\n', &mut line_buf)
            .map_err(|e| e.to_string())?;
        if n == 0 {
            return Ok(0);
        }
        header_bytes = Some(line_buf.clone());
        line_buf.clear();
    }
    let mut part_num: usize = 0;
    let mut rows_in_current_part: usize = 0;
    loop {
        line_buf.clear();
        let n = line_reader
            .read_until(b'\n', &mut line_buf)
            .map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        if part_num == 0 || rows_in_current_part >= rows_per_file {
            part_num += 1;
            let inner_filename = if inner_text.is_empty() {
                format!("{}_part{:03}", base_stem, part_num)
            } else {
                format!("{}_part{:03}.{}", base_stem, part_num, inner_text)
            };
            zip.start_file(&inner_filename, options)
                .map_err(|e| e.to_string())?;
            if let Some(ref hdr) = header_bytes {
                zip.write_all(hdr).map_err(|e| e.to_string())?;
            }
            rows_in_current_part = 0;
        }
        zip.write_all(&line_buf).map_err(|e| e.to_string())?;
        rows_in_current_part += 1;
        rows_counter.fetch_add(1, Ordering::Relaxed);
    }
    Ok(part_num)
}
async fn run_row_split_pipeline(
    host: String,
    port: u16,
    hdfs_paths: Vec<String>,
    output_zip_path: String,
    custom_inner_name: Option<Vec<String>>,
    rows_per_file: usize,
    has_header: bool,
    chunk_size_mb: u64,
    concurrency: usize,
    compression_level: i64,
    password: Option<String>,
    encryption: Option<String>,
    use_https: bool,
    show_progress: bool,
) -> Result<usize, String> {
    if hdfs_paths.is_empty() {
        return Err("hdfs_paths list cannot be empty".to_string());
    }
    if rows_per_file == 0 {
        return Err("rows_per_file must be greater than 0".to_string());
    }
    if !(0..=9).contains(&compression_level) {
        return Err("compression_level must be between 0 and 9".to_string());
    }
    let chunk_size = chunk_size_mb * 1024 * 1024;
    let client = Client::builder()
        .no_proxy()
        .danger_accept_invalid_certs(true)
        .redirect(Policy::none())
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| e.to_string())?;
    if show_progress {
        py_print_progress(&format!(
            "Checking metadata for {} file(s)...",
            hdfs_paths.len()
        ));
    }
    let mut file_metas = Vec::new();
    let mut total_bytes: u64 = 0;
    let custom_list = custom_inner_name.unwrap_or_default();
    for (idx, path) in hdfs_paths.into_iter().enumerate() {
        let size = get_file_size(&client, &host, port, &path, use_https).await?;
        total_bytes += size;
        let filename = Path::new(&path)
            .file_name()
            .and_then(|n| n.to_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("file_{}", idx));
        file_metas.push((idx, path, filename, size));
    }
    let downloaded_counter = Arc::new(AtomicU64::new(0));
    let rows_counter = Arc::new(AtomicU64::new(0));
    let all_done = Arc::new(AtomicBool::new(false));
    let monitor_handle = if show_progress {
        let c_dl = downloaded_counter.clone();
        let c_rows = rows_counter.clone();
        let c_done = all_done.clone();
        Some(tokio::spawn(async move {
            let start = Instant::now();
            while !c_done.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let dl_bytes = c_dl.load(Ordering::Relaxed);
                let processed_rows = c_rows.load(Ordering::Relaxed);
                let dl_pct = if total_bytes > 0 {
                    (dl_bytes as f64 / total_bytes as f64) * 100.0
                } else {
                    100.0
                };
                let elapsed = start.elapsed().as_secs_f64().max(0.001);
                let dl_speed = (dl_bytes as f64 / (1024.0 * 1024.0)) / elapsed;
                let msg = format!(
"[PROGRESS] DL: {:5.1}% ({:.1}/{:.1} MB @ {:.1} MB/s) | Rows split & zipped: {} rows",
dl_pct,
dl_bytes as f64 / (1024.0 * 1024.0),
total_bytes as f64 / (1024.0 * 1024.0),
dl_speed,
processed_rows
);
                py_print_progress(&msg);
            }
        }))
    } else {
        None
    };
    let semaphore = Arc::new(Semaphore::new(concurrency));
    let mut file_tasks = JoinSet::new();
    let mut temp_entries = Vec::new();
    for (idx, hdfs_path, source_filename, size) in file_metas {
        let temp_raw_path = format!("{}.{}.tmp", output_zip_path, idx);
        temp_entries.push((idx, temp_raw_path.clone(), source_filename));
        let c_client = client.clone();
        let c_host = host.clone();
        let c_sem = semaphore.clone();
        let c_dl = downloaded_counter.clone();
        file_tasks.spawn(async move {
            download_single_file_to_temp(
                c_client,
                c_host,
                port,
                hdfs_path,
                temp_raw_path,
                size,
                chunk_size,
                c_sem,
                use_https,
                c_dl,
            )
            .await
        });
    }
    while let Some(res) = file_tasks.join_next().await {
        res.map_err(|e| e.to_string())??;
    }
    temp_entries.sort_by_key(|(idx, _, _)| *idx);
    let zip_out_clone = output_zip_path.clone();
    let entries_clone = temp_entries.clone();
    let c_rows = rows_counter.clone();
    let total_parts = spawn_blocking(move || {
        let out_file = StdFile::create(&zip_out_clone).map_err(|e| e.to_string())?;
        let writer = BufWriter::with_capacity(1024 * 1024, out_file);
        let mut zip = ZipWriter::new(writer);
        let mut parts_count = 0;
        for (file_idx, temp_path, source_filename) in entries_clone {
            let custom_for_file = custom_list.get(file_idx).map(|s| s.as_str());
            parts_count += write_split_rows_to_zip(
                &mut zip,
                &temp_path,
                &source_filename,
                custom_for_file,
                rows_per_file,
                has_header,
                compression_level,
                password.as_deref(),
                encryption.clone(),
                &c_rows,
            )?;
        }
        zip.finish().map_err(|e| e.to_string())?;
        Ok::<usize, String>(parts_count)
    })
    .await
    .map_err(|e| e.to_string())??;
    all_done.store(true, Ordering::Relaxed);
    if let Some(h) = monitor_handle {
        let _ = h.await;
        let final_rows = rows_counter.load(Ordering::Relaxed);
        py_print_progress(&format!(
            "[SELESAI ] DL: 100.0% ({:.1}/{:.1} MB) | Total {} rows -> {} part(s) di dalam {}",
            total_bytes as f64 / (1024.0 * 1024.0),
            total_bytes as f64 / (1024.0 * 1024.0),
            final_rows,
            total_parts,
            output_zip_path
        ));
    }
    for (_, temp_path, _) in temp_entries {
        let _ = tokio::fs::remove_file(&temp_path).await;
    }
    Ok(total_parts)
}
// ============================================================================
// METHOD 3: UPLOAD FILES KE HDFS (Async Streaming + Multi-file Parallel)
// ============================================================================
async fn upload_single_file(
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
                    Some((Ok::<Vec<u8>, std::io::Error>(buf.to_vec()), f))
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
async fn run_upload_pipeline(
    host: String,
    port: u16,
    file_pairs: Vec<(String, String)>,
    overwrite: bool,
    concurrency: usize,
    use_https: bool,
    show_progress: bool,
) -> Result<u64, String> {
    if file_pairs.is_empty() {
        return Err("file_pairs list cannot be empty".to_string());
    }
    let mut total_bytes: u64 = 0;
    for (local_path, _) in &file_pairs {
        let meta = std::fs::metadata(local_path)
            .map_err(|e| format!("File tidak ditemukan '{}': {}", local_path, e))?;
        total_bytes += meta.len();
    }
    let client = Client::builder()
        .no_proxy()
        .danger_accept_invalid_certs(true)
        .redirect(Policy::none())
        .timeout(Duration::from_secs(300))
        .build()
        .map_err(|e| e.to_string())?;
    let uploaded_counter = Arc::new(AtomicU64::new(0));
    let all_done = Arc::new(AtomicBool::new(false));
    let monitor_handle = if show_progress {
        let c_up = uploaded_counter.clone();
        let c_done = all_done.clone();
        Some(tokio::spawn(async move {
            let start = Instant::now();
            let mut last_pct: i32 = -10;
            while !c_done.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(300)).await;
                let done_bytes = c_up.load(Ordering::Relaxed);
                let pct = if total_bytes > 0 {
                    (done_bytes as f64 / total_bytes as f64) * 100.0
                } else {
                    100.0
                };
                let pct_int = pct as i32;
                if pct_int >= last_pct + 10 {
                    last_pct = pct_int;
                    let elapsed = start.elapsed().as_secs_f64().max(0.001);
                    let speed_mb = (done_bytes as f64 / (1024.0 * 1024.0)) / elapsed;
                    let msg = format!(
                        "[UPLOAD  ] {} {:5.1}% | {:.2}/{:.2} MB ({:.2} MB/s)",
                        render_bar(pct),
                        pct,
                        done_bytes as f64 / (1024.0 * 1024.0),
                        total_bytes as f64 / (1024.0 * 1024.0),
                        speed_mb
                    );
                    py_print_progress(&msg);
                }
            }
        }))
    } else {
        None
    };
    let semaphore = Arc::new(Semaphore::new(concurrency));
    let mut join_set = JoinSet::new();
    for (local_path, hdfs_dest_path) in file_pairs {
        let permit = semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|e| e.to_string())?;
        let c_client = client.clone();
        let c_host = host.clone();
        let c_counter = uploaded_counter.clone();
        join_set.spawn(async move {
            let res = upload_single_file(
                c_client,
                c_host,
                port,
                local_path,
                hdfs_dest_path,
                overwrite,
                use_https,
                c_counter,
            )
            .await;
            drop(permit);
            res
        });
    }
    while let Some(res) = join_set.join_next().await {
        res.map_err(|e| e.to_string())??;
    }
    all_done.store(true, Ordering::Relaxed);
    if let Some(h) = monitor_handle {
        let _ = h.await;
        py_print_progress(&format!(
            "[UPLOAD  ] {} 100.0% | {:.2}/{:.2} MB - Selesai!",
            render_bar(100.0),
            total_bytes as f64 / (1024.0 * 1024.0),
            total_bytes as f64 / (1024.0 * 1024.0)
        ));
    }
    Ok(total_bytes)
}

// ============================================================================
// PYTHON BINDINGS (3 METHOD LENGKAP)
// ============================================================================
#[pyfunction]
#[pyo3(signature = (
host,
port,
hdfs_paths,
output_zip_path,
inner_names,
chunk_size_mb=16,
concurrency=8,
compression_level=6,
password=None,
encryption=None,
use_https=true,
show_progress=true,
))]
fn download_and_zip(
    py: Python<'_>,
    host: String,
    port: u16,
    hdfs_paths: Vec<String>,
    output_zip_path: String,
    inner_names: Option<Vec<String>>,
    chunk_size_mb: u64,
    concurrency: usize,
    compression_level: i64,
    password: Option<String>,
    encryption: Option<String>,
    use_https: bool,
    show_progress: bool,
) -> PyResult<u64> {
    py.allow_threads(|| {
        let rt = Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        rt.block_on(run_standard_pipeline(
            host,
            port,
            hdfs_paths,
            output_zip_path,
            inner_names,
            chunk_size_mb,
            concurrency,
            compression_level,
            password,
            encryption.clone(),
            use_https,
            show_progress,
        ))
        .map_err(PyRuntimeError::new_err)
    })
}
#[pyfunction]
#[pyo3(signature = (
host,
port,
hdfs_paths,
output_zip_path,
inner_name=None,
rows_per_file=500000,
has_header=true,
chunk_size_mb=16,
concurrency=8,
compression_level=6,
password=None,
encryption=None,
use_https=true,
show_progress=true
))]
fn download_and_split_rows(
    py: Python<'_>,
    host: String,
    port: u16,
    hdfs_paths: Vec<String>,
    output_zip_path: String,
    inner_name: Option<Vec<String>>,
    rows_per_file: usize,
    has_header: bool,
    chunk_size_mb: u64,
    concurrency: usize,
    compression_level: i64,
    password: Option<String>,
    encryption: Option<String>,
    use_https: bool,
    show_progress: bool,
) -> PyResult<usize> {
    py.allow_threads(|| {
        let rt = Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        rt.block_on(run_row_split_pipeline(
            host,
            port,
            hdfs_paths,
            output_zip_path,
            inner_name,
            rows_per_file,
            has_header,
            chunk_size_mb,
            concurrency,
            compression_level,
            password,
            encryption,
            use_https,
            show_progress,
        ))
        .map_err(PyRuntimeError::new_err)
    })
}
#[pyfunction]
#[pyo3(signature = (
host,
port,
file_pairs,
overwrite=true,
concurrency=4,
use_https=true,
show_progress=true
))]
fn upload_files(
    py: Python<'_>,
    host: String,
    port: u16,
    file_pairs: Vec<(String, String)>,
    overwrite: bool,
    concurrency: usize,
    use_https: bool,
    show_progress: bool,
) -> PyResult<u64> {
    py.allow_threads(|| {
        let rt = Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        rt.block_on(run_upload_pipeline(
            host,
            port,
            file_pairs,
            overwrite,
            concurrency,
            use_https,
            show_progress,
        ))
        .map_err(PyRuntimeError::new_err)
    })
}
#[pyfunction]
#[pyo3(signature = (
    host,
    port,
    hdfs_dir,
    suffix_filter=None,
    recursive=false,
    use_https=true
))]
fn list_files(
    py: Python<'_>,
    host: String,
    port: u16,
    hdfs_dir: String,
    suffix_filter: Option<Vec<String>>,
    recursive: bool,
    use_https: bool,
) -> PyResult<Vec<(String, String, u64)>> {
    py.allow_threads(|| {
        let rt = Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

        rt.block_on(fetch_hdfs_file_details(
            host,
            port,
            hdfs_dir,
            suffix_filter,
            recursive,
            use_https,
        ))
        .map_err(PyRuntimeError::new_err)
    })
}
#[pyfunction]
#[pyo3(signature = (
    files,
    url_upload,
    token,
    site_url,
    chunk_size_mb = 4,
    max_concurrency = 4,
))]
fn upload_files_api(
    py: Python<'_>,
    files: Vec<(String, String)>,
    url_upload: String,
    token: String,
    site_url: String,
    chunk_size_mb: usize,
    max_concurrency: usize,
) -> PyResult<Vec<String>> {
    let chunk_size_bytes: usize = chunk_size_mb
        .checked_mul(1024 * 1024)
        .ok_or_else(|| PyValueError::new_err("chunk_size terlalu besar"))?;
    if chunk_size_bytes == 0 {
        return Err(PyValueError::new_err(
            "chunk_size_mb harus lebih besar dari 0",
        ));
    }
    if files.is_empty() {
        return Ok(vec![]);
    }
    py.allow_threads(|| {
        let rt = tokio::runtime::Runtime::new()
            .map_err(|e| PyRuntimeError::new_err(format!("Gagal membuat runtime tokio: {}", e)))?;
        rt.block_on(async move {
            let client = reqwest::Client::new();
            let semaphore = Arc::new(Semaphore::new(max_concurrency.max(1)));
            let mut tasks = Vec::with_capacity(files.len());

            for (file_path, file_dst) in files {
                let permit = semaphore
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;

                let client = client.clone();
                let url_upload = url_upload.clone();
                let token = token.clone();
                let site_url = site_url.clone();

                tasks.push(tokio::spawn(async move {
                    let _permit = permit;
                    upload_single_file_api(
                        client,
                        file_path,
                        url_upload,
                        token,
                        site_url,
                        file_dst,
                        chunk_size_bytes,
                    )
                    .await
                }));
            }
            let mut completed = Vec::with_capacity(tasks.len());
            for task in tasks {
                let dst = task
                    .await
                    .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
                    .map_err(PyRuntimeError::new_err)?;
                completed.push(dst);
            }
            Ok(completed)
        })
    })
}
#[pymodule]
fn hdfs_fast_dl(py: Python<'_>, m: &PyModule) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(download_and_zip, m)?)?;
    m.add_function(wrap_pyfunction!(download_and_split_rows, m)?)?;
    m.add_function(wrap_pyfunction!(upload_files, m)?)?;
    m.add_function(wrap_pyfunction!(list_files, m)?)?;
    m.add_function(wrap_pyfunction!(upload_files_api, m)?)?;
    Ok(())
}
