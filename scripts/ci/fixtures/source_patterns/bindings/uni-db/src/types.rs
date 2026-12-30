//! An allowlisted field passes.

pub struct PyLocyResult {
    pub lazy: std::sync::Mutex<Option<Lazy>>,
}
