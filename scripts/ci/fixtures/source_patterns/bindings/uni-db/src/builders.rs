//! binding-lock, binding-future and raw-seconds violations and exemptions.

pub struct Writer {
    pub(crate) inner: std::sync::Mutex<Option<Slot>>,
    shared: Arc<std::sync::Mutex<Slot>>,
    short: Mutex<Slot>,
    pl: parking_lot::Mutex<Slot>,
    tasks: Arc<tokio::sync::Mutex<Slot>>,
    good: Shared<Slot>,
}

// in_prose: std::sync::Mutex<Slot> and Duration::from_secs_f64(1.0)

fn timeout(seconds: f64) -> Duration {
    Duration::from_secs_f64(seconds)
}

fn hand_checked(seconds: f64) -> Option<Duration> {
    Duration::try_from_secs_f64(seconds).ok()
}

fn uncounted(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async { Ok(()) })
}

fn counted(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    crate::completion::future_into_py(py, async { Ok(()) })
}

#[cfg(test)]
mod tests {
    struct T {
        in_unit_test: std::sync::Mutex<u8>,
    }
    fn t() {
        Duration::from_secs_f64(2.0);
    }
}
