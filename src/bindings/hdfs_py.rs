use super::{operation, run, streaming_mode, validate_concurrency};
use crate::core::resources::CancellationToken;
use crate::{
    archive::{row_splitter::RowSplit, zip_builder::ArchiveOptions},
    hdfs::client::{fetch_hdfs_file_details, HdfsEndpoint},
    pipelines::{
        download::DownloadRequest, download_split::run_row_split_pipeline,
        download_zip::run_standard_pipeline, hdfs_upload::run_upload_pipeline,
    },
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

fn download_chunk_bytes(chunk_size_mb: u64, concurrency: usize) -> PyResult<u64> {
    validate_concurrency("concurrency", concurrency)?;
    chunk_size_mb
        .checked_mul(1024 * 1024)
        .filter(|&size| size != 0)
        .ok_or_else(|| PyValueError::new_err("chunk_size_mb must be positive and fit in u64 bytes"))
}

fn resolve_alias<T>(old: Option<T>, new: Option<T>, names: &str) -> PyResult<Option<T>> {
    match (old, new) {
        (Some(_), Some(_)) => Err(PyValueError::new_err(format!(
            "Specify only one of {}",
            names
        ))),
        (old, new) => Ok(old.or(new)),
    }
}

/// Download WebHDFS files into a local ZIP; return total source bytes.
/// Disk mode stages raw files; streaming reads one range at a time.
/// memory_budget_mb bounds managed payload reservations, not total RAM.
/// See README for keyword-only resource, retry and cancellation options.
#[pyfunction]
#[pyo3(signature = (
    host,
    port,
    hdfs_paths,
    output_zip_path,
    inner_names=None,
    chunk_size_mb=16,
    concurrency=8,
    compression_level=6,
    password=None,
    encryption=None,
    use_https=true,
    show_progress=true,
    *,
    zip_mode="disk", memory_budget_mb=64, adaptive=true, download_retries=3, log_json=false, cancel_token=None
))]
pub(crate) fn download_and_zip(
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
    zip_mode: &str,
    memory_budget_mb: usize,
    adaptive: bool,
    download_retries: usize,
    log_json: bool,
    cancel_token: Option<Py<CancellationToken>>,
) -> PyResult<u64> {
    let op = operation(
        py,
        memory_budget_mb,
        adaptive,
        download_retries,
        log_json,
        cancel_token,
        concurrency,
    )?;
    let request = DownloadRequest {
        endpoint: HdfsEndpoint {
            host,
            port,
            use_https,
        },
        paths: hdfs_paths,
        output_zip_path,
        inner_names,
        chunk_size: download_chunk_bytes(chunk_size_mb, concurrency)?,
        concurrency,
        archive: ArchiveOptions::new(compression_level, password, encryption)
            .map_err(PyValueError::new_err)?,
        show_progress,
        op: op.clone(),
        streaming: streaming_mode(zip_mode)?,
    };
    run(py, op, run_standard_pipeline(request))
}

/// Split plain or gzip sources by physical lines into a ZIP; return part count.
/// Repeat the first line of each source when has_header=True.
/// Both disk and sequential streaming modes are supported.
/// Not a CSV-aware parser; individual lines and headers are bounded.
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
    show_progress=true,
    *,
    inner_names=None,
    zip_mode="disk", memory_budget_mb=64, adaptive=true, download_retries=3, log_json=false, cancel_token=None
))]
pub(crate) fn download_and_split_rows(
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
    inner_names: Option<Vec<String>>,
    zip_mode: &str,
    memory_budget_mb: usize,
    adaptive: bool,
    download_retries: usize,
    log_json: bool,
    cancel_token: Option<Py<CancellationToken>>,
) -> PyResult<usize> {
    let op = operation(
        py,
        memory_budget_mb,
        adaptive,
        download_retries,
        log_json,
        cancel_token,
        concurrency,
    )?;
    let inner_names = resolve_alias(inner_name, inner_names, "inner_name, inner_names")?;
    let request = DownloadRequest {
        endpoint: HdfsEndpoint {
            host,
            port,
            use_https,
        },
        paths: hdfs_paths,
        output_zip_path,
        inner_names,
        chunk_size: download_chunk_bytes(chunk_size_mb, concurrency)?,
        concurrency,
        archive: ArchiveOptions::new(compression_level, password, encryption)
            .map_err(PyValueError::new_err)?,
        show_progress,
        op: op.clone(),
        streaming: streaming_mode(zip_mode)?,
    };
    run(
        py,
        op,
        run_row_split_pipeline(
            request,
            RowSplit {
                rows_per_file,
                has_header,
            },
        ),
    )
}

/// Upload local files to WebHDFS; return uploaded bytes.
/// Supports resource admission and cooperative cancellation, not automatic retry.
#[pyfunction]
#[pyo3(signature = (
    host,
    port,
    file_pairs,
    overwrite=true,
    concurrency=4,
    use_https=true,
    show_progress=true,
    *, memory_budget_mb=64, adaptive=true, log_json=false, cancel_token=None
))]
pub(crate) fn upload_files(
    py: Python<'_>,
    host: String,
    port: u16,
    file_pairs: Vec<(String, String)>,
    overwrite: bool,
    concurrency: usize,
    use_https: bool,
    show_progress: bool,
    memory_budget_mb: usize,
    adaptive: bool,
    log_json: bool,
    cancel_token: Option<Py<CancellationToken>>,
) -> PyResult<u64> {
    validate_concurrency("concurrency", concurrency)?;
    let op = operation(
        py,
        memory_budget_mb,
        adaptive,
        0,
        log_json,
        cancel_token,
        concurrency,
    )?;
    run(
        py,
        op.clone(),
        run_upload_pipeline(
            HdfsEndpoint {
                host,
                port,
                use_https,
            },
            file_pairs,
            overwrite,
            concurrency,
            show_progress,
            op,
        ),
    )
}

/// List WebHDFS files as (path, filename, size_bytes) tuples.
/// Use suffix_filter or suffix_filters, not both.
#[pyfunction]
#[pyo3(signature = (
    host,
    port,
    hdfs_dir,
    suffix_filter=None,
    recursive=false,
    use_https=true,
    *,
    suffix_filters=None, log_json=false, cancel_token=None
))]
pub(crate) fn list_files(
    py: Python<'_>,
    host: String,
    port: u16,
    hdfs_dir: String,
    suffix_filter: Option<Vec<String>>,
    recursive: bool,
    use_https: bool,
    suffix_filters: Option<Vec<String>>,
    log_json: bool,
    cancel_token: Option<Py<CancellationToken>>,
) -> PyResult<Vec<(String, String, u64)>> {
    let suffix_filter = resolve_alias(
        suffix_filter,
        suffix_filters,
        "suffix_filter, suffix_filters",
    )?;
    let op = operation(py, 64, true, 0, log_json, cancel_token, 1)?;
    run(
        py,
        op.clone(),
        op.interruptible(fetch_hdfs_file_details(
            HdfsEndpoint {
                host,
                port,
                use_https,
            },
            hdfs_dir,
            suffix_filter,
            recursive,
        )),
    )
}
