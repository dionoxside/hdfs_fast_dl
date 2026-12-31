use super::build_runtime;
use crate::{
    hdfs::client::fetch_hdfs_file_details,
    pipelines::{
        download_split::run_row_split_pipeline, download_zip::run_standard_pipeline,
        hdfs_upload::run_upload_pipeline,
    },
};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;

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
    py.allow_threads(|| {
        let rt = build_runtime()?;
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
) -> PyResult<usize> {
    py.allow_threads(|| {
        let rt = build_runtime()?;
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
    py.allow_threads(|| {
        let rt = build_runtime()?;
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
pub(crate) fn list_files(
    py: Python<'_>,
    host: String,
    port: u16,
    hdfs_dir: String,
    suffix_filter: Option<Vec<String>>,
    recursive: bool,
    use_https: bool,
) -> PyResult<Vec<(String, String, u64)>> {
    py.allow_threads(|| {
        let rt = build_runtime()?;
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
