use pyo3::prelude::*;

mod api;
mod archive;
mod bindings;
mod core;
mod hdfs;
mod pipelines;

#[pymodule]
fn hdfs_fast_dl(_py: Python<'_>, m: &PyModule) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(bindings::hdfs_py::download_and_zip, m)?)?;
    m.add_function(wrap_pyfunction!(
        bindings::hdfs_py::download_and_split_rows,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(bindings::hdfs_py::upload_files, m)?)?;
    m.add_function(wrap_pyfunction!(bindings::hdfs_py::list_files, m)?)?;
    m.add_function(wrap_pyfunction!(bindings::api_py::upload_files_api, m)?)?;

    Ok(())
}
