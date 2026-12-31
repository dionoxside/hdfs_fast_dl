use pyo3::prelude::*;

pub(crate) fn py_print_progress(msg: &str) {
    Python::with_gil(|py| {
        if let Ok(builtins) = py.import("builtins") {
            let kwargs = pyo3::types::PyDict::new(py);
            let _ = kwargs.set_item("flush", true);
            let _ = builtins.call_method("print", (msg.trim(),), Some(kwargs));
        }
    });
}

pub(crate) fn render_bar(pct: f64) -> String {
    let width: usize = 25;
    let filled = ((pct / 100.0) * width as f64).round() as usize;
    let empty = width.saturating_sub(filled);
    format!("[{}{}]", "=".repeat(filled), "-".repeat(empty))
}
