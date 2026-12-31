use super::{build_runtime, validate_concurrency};
use crate::{
    archive::{row_splitter::RowSplit, zip_builder::ArchiveOptions},
    hdfs::client::{fetch_hdfs_file_details, HdfsEndpoint},
    pipelines::{
        download::DownloadRequest, download_split::run_row_split_pipeline,
        download_zip::run_standard_pipeline, hdfs_upload::run_upload_pipeline,
    },
};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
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
) -> PyResult<u64> {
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
    };
    py.allow_threads(|| {
        let rt = build_runtime()?;
        rt.block_on(run_standard_pipeline(request))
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
    show_progress=true,
    *,
    inner_names=None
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
) -> PyResult<usize> {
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
    };
    py.allow_threads(|| {
        let rt = build_runtime()?;
        rt.block_on(run_row_split_pipeline(
            request,
            RowSplit {
                rows_per_file,
                has_header,
            },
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
pub(crate) fn upload_files(
    py: Python<'_>,
    host: String,
    port: u16,
    file_pairs: Vec<(String, String)>,
    overwrite: bool,
    concurrency: usize,
    use_https: bool,
    show_progress: bool,
) -> PyResult<u64> {
    validate_concurrency("concurrency", concurrency)?;
    py.allow_threads(|| {
        let rt = build_runtime()?;
        rt.block_on(run_upload_pipeline(
            HdfsEndpoint {
                host,
                port,
                use_https,
            },
            file_pairs,
            overwrite,
            concurrency,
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
    use_https=true,
    *,
    suffix_filters=None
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
) -> PyResult<Vec<(String, String, u64)>> {
    let suffix_filter = resolve_alias(
        suffix_filter,
        suffix_filters,
        "suffix_filter, suffix_filters",
    )?;
    py.allow_threads(|| {
        let rt = build_runtime()?;
        rt.block_on(fetch_hdfs_file_details(
            HdfsEndpoint {
                host,
                port,
                use_https,
            },
            hdfs_dir,
            suffix_filter,
            recursive,
        ))
        .map_err(PyRuntimeError::new_err)
    })
}
