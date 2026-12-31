use super::{build_runtime, validate_concurrency};
use crate::api::uploader::run_api_upload_pipeline;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;

#[pyfunction]
#[pyo3(signature = (
    files,
    url_upload,
    token,
    site_url,
    chunk_size_mb = 4,
    max_concurrency = 4,
))]
pub(crate) fn upload_files_api(
    py: Python<'_>,
    files: Vec<(String, String)>,
    url_upload: String,
    token: String,
    site_url: String,
    chunk_size_mb: usize,
    max_concurrency: usize,
) -> PyResult<Vec<String>> {
    validate_concurrency("max_concurrency", max_concurrency)?;
    let chunk_size_bytes: usize = chunk_size_mb
        .checked_mul(1024 * 1024)
        .filter(|&size| size <= isize::MAX as usize)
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
        let rt = build_runtime()?;
        rt.block_on(run_api_upload_pipeline(
            files,
            url_upload,
            token,
            site_url,
            chunk_size_bytes,
            max_concurrency,
        ))
        .map_err(PyRuntimeError::new_err)
    })
}
