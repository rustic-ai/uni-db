//! An allowlisted field passes; an allowlist entry without its field does not.

pub struct PyCommitStream {
    pub(crate) inner: std::sync::Mutex<Option<Stream>>,
}
