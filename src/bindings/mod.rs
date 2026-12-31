pub(crate) mod api_py;
pub(crate) mod hdfs_py;

use pyo3::exceptions::PyRuntimeError;
use pyo3::PyResult;
use tokio::runtime::{Builder, Runtime};

/// Helper internal untuk membangun Tokio multi-thread runtime
pub(crate) fn build_runtime() -> PyResult<Runtime> {
    Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| PyRuntimeError::new_err(format!("Gagal membuat runtime tokio: {}", e)))
}

fn validate_concurrency(name: &str, value: usize) -> PyResult<()> {
    if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&value) {
        return Err(pyo3::exceptions::PyValueError::new_err(format!(
            "{} must be between 1 and {}",
            name,
            tokio::sync::Semaphore::MAX_PERMITS
        )));
    }
    Ok(())
}
