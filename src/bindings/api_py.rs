use super::{operation, run, validate_concurrency};
use crate::api::uploader::run_api_upload_pipeline;
use crate::core::resources::CancellationToken;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

/// Upload local files using multipart POST; return destinations in input order.
/// Empty files are skipped. No automatic retry or remote rollback.
/// API chunk size is fixed; memory budget must accommodate it.
#[pyfunction]
#[pyo3(signature = (
    files,
    url_upload,
    token,
    site_url,
    chunk_size_mb = 4,
    max_concurrency = 4,
    *, memory_budget_mb=64, adaptive=true, log_json=false, cancel_token=None
))]
pub(crate) fn upload_files_api(
    py: Python<'_>,
    files: Vec<(String, String)>,
    url_upload: String,
    token: String,
    site_url: String,
    chunk_size_mb: usize,
    max_concurrency: usize,
    memory_budget_mb: usize,
    adaptive: bool,
    log_json: bool,
    cancel_token: Option<Py<CancellationToken>>,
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

    let op = operation(
        py,
        memory_budget_mb,
        adaptive,
        0,
        log_json,
        cancel_token,
        max_concurrency,
    )?;
    if chunk_size_bytes > op.budget {
        return Err(PyValueError::new_err("chunk_size_mb exceeds memory_budget_mb; API chunk size will not be changed automatically"));
    }
    run(
        py,
        op.clone(),
        run_api_upload_pipeline(
            files,
            url_upload,
            token,
            site_url,
            chunk_size_bytes,
            max_concurrency,
            op,
        ),
    )
}
