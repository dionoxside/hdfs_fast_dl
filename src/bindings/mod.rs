pub(crate) mod api_py;
pub(crate) mod hdfs_py;

use crate::core::{
    error::{Error, Result},
    resources::{CancellationToken, Operation},
};
use pyo3::{
    exceptions::{PyRuntimeError, PyValueError},
    prelude::*,
};
use std::{
    future::Future,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, OnceLock,
    },
    time::Duration,
};
use tokio::runtime::{Builder, Runtime};

static RUNTIME: OnceLock<std::result::Result<Runtime, String>> = OnceLock::new();
static OWNER: AtomicU32 = AtomicU32::new(0);
fn runtime() -> PyResult<&'static Runtime> {
    let pid = std::process::id();
    let owner = OWNER
        .compare_exchange(0, pid, Ordering::AcqRel, Ordering::Acquire)
        .unwrap_or_else(|old| old);
    if owner != 0 && owner != pid {
        return Err(PyRuntimeError::new_err("Runtime inherited after fork; initialize hdfs_fast_dl only inside child processes (or use spawn)"));
    }
    RUNTIME
        .get_or_init(|| {
            Builder::new_multi_thread()
                .worker_threads(1)
                .max_blocking_threads(8)
                .enable_all()
                .build()
                .map_err(|e| e.to_string())
        })
        .as_ref()
        .map_err(|e| PyRuntimeError::new_err(e.clone()))
}
fn validate_concurrency(name: &str, value: usize) -> PyResult<()> {
    // Existing accepted range retained, scheduling caps active futures separately.
    if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&value) {
        return Err(PyValueError::new_err(format!(
            "{} must be positive and fit in Tokio permits",
            name
        )));
    }
    Ok(())
}
fn operation(
    py: Python<'_>,
    budget: usize,
    adaptive: bool,
    retries: usize,
    log_json: bool,
    cancel_token: Option<Py<CancellationToken>>,
    concurrency: usize,
) -> PyResult<Arc<Operation>> {
    let token = cancel_token.map(|t| t.borrow(py).clone());
    Operation::new(budget, adaptive, retries, log_json, token, concurrency)
        .map_err(|e| PyValueError::new_err(e.message))
}
// Poll Python signals on the calling thread. Never drop a blocking ZIP task on
// interrupt; first ask it to stop and wait for staging cleanup to complete.
fn run<T: Send>(
    py: Python<'_>,
    op: Arc<Operation>,
    future: impl Future<Output = Result<T>> + Send,
) -> PyResult<T> {
    let rt = runtime()?;
    op.check().map_err(Error::into_py)?;
    let mut future = Box::pin(future);
    let mut signal = None;
    loop {
        let result=py.allow_threads(||rt.block_on(async{
            tokio::select!{v=&mut future=>Some(v),_=tokio::time::sleep(Duration::from_millis(100))=>None}
        }));
        if let Some(result) = result {
            if let Err(e) = &result {
                op.log(
                    "operation_error",
                    serde_json::json!({"kind":format!("{:?}",e.kind)}),
                );
            }
            op.finish();
            if let Some(e) = signal {
                return Err(e);
            }
            return result.map_err(Error::into_py);
        }
        op.refresh();
        if signal.is_none() {
            if let Err(e) = py.check_signals() {
                op.cancel();
                signal = Some(e);
            }
        }
    }
}
fn streaming_mode(mode: &str) -> PyResult<bool> {
    match mode {
        "disk" => Ok(false),
        "streaming" => Ok(true),
        _ => Err(PyValueError::new_err(
            "zip_mode must be 'disk' or 'streaming'",
        )),
    }
}
