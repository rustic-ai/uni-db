//! The types of the `uni_db` package, for tests in an interpreter without it.

use std::ffi::CString;
use std::sync::{Mutex, MutexGuard, PoisonError};

use pyo3::prelude::*;
use pyo3::types::PyDict;

const NAME: &str = "uni_db._temporal";

/// The tests of a process share its interpreter, and so its modules.
static MODULES: Mutex<()> = Mutex::new(());

fn modules(py: Python<'_>) -> Bound<'_, PyDict> {
    let modules = py.import("sys").unwrap().getattr("modules").unwrap();
    modules.cast_into::<PyDict>().unwrap()
}

/// Makes the types importable until the guard is dropped.
pub(crate) fn installed() -> MutexGuard<'static, ()> {
    let guard = without();
    Python::attach(|py| {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../bindings/uni-db/uni_db/_temporal.py"
        );
        let source = CString::new(std::fs::read_to_string(path).unwrap()).unwrap();
        // Enters itself among the modules under its name.
        PyModule::from_code(py, &source, c"_temporal.py", c"uni_db._temporal").unwrap();
        assert!(modules(py).contains(NAME).unwrap());
    });
    guard
}

/// Makes the types missing until the guard is dropped.
pub(crate) fn without() -> MutexGuard<'static, ()> {
    // A test that failed under the lock leaves nothing broken behind.
    let guard = MODULES.lock().unwrap_or_else(PoisonError::into_inner);
    Python::initialize();
    // `None` stands for a module that cannot be imported.
    Python::attach(|py| modules(py).set_item(NAME, py.None()).unwrap());
    guard
}
