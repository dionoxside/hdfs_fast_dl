use pyo3::prelude::*;

mod api;
mod archive;
mod bindings;
mod core;
mod hdfs;
mod pipelines;

#[pymodule]
fn hdfs_fast_dl(py: Python<'_>, m: &PyModule) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(bindings::hdfs_py::download_and_zip, m)?)?;
    m.add_function(wrap_pyfunction!(
        bindings::hdfs_py::download_and_split_rows,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(bindings::hdfs_py::upload_files, m)?)?;
    m.add_function(wrap_pyfunction!(bindings::hdfs_py::list_files, m)?)?;
    m.add_function(wrap_pyfunction!(bindings::api_py::upload_files_api, m)?)?;

    core::error::register(py, m)?;
    m.add_class::<core::resources::CancellationToken>()?;
    m.add_function(wrap_pyfunction!(core::resources::resource_snapshot, m)?)?;
    // String enum works with legacy Option<String> bindings and Python 3.7.
    let members = pyo3::types::PyDict::new(py);
    for (key, value) in [
        ("NONE", "none"),
        ("ZIPCRYPTO", "zipcrypto"),
        ("ZCRYPTO", "zipcrypto"),
        ("AES128", "aes128"),
        ("AES192", "aes192"),
        ("AES256", "aes256"),
        ("AES", "aes256"),
    ] {
        members.set_item(key, value)?;
    }
    let kw = pyo3::types::PyDict::new(py);
    kw.set_item("type", py.get_type::<pyo3::types::PyString>())?;
    kw.set_item("module", "hdfs_fast_dl")?;
    let encryption = py
        .import("enum")?
        .getattr("Enum")?
        .call(("Encryption", members), Some(kw))?;
    m.add("Encryption", encryption)?;
    Ok(())
}
