use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

/// Compact a JSON request and return the result as JSON text.
#[pyfunction]
fn compact(request_json: &str) -> PyResult<String> {
    ctx_reap_core::compact_json(request_json)
        .map_err(|error| PyValueError::new_err(error.to_string()))
}

#[pymodule]
fn ctx_reap(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(compact, module)?)
}
