//! The wrapper itself is exempt from binding-lock.

pub(crate) struct Shared<T> {
    slot: Mutex<T>,
}
