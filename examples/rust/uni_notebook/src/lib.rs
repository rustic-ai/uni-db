//! `uni-db`, `uni-locy` and `tokio` as one shared library, for Rust notebooks.
//!
//! The notebook kernel builds each cell as a library of its own and links every
//! dependency into it, so each cell would have its own `tokio`, with its own
//! current runtime. A database opened in one cell would then panic in the next
//! with "there is no reactor running". A dependency that is itself a shared
//! library is loaded once, and so are the crates in it.

// Rust guideline compliant

#[doc(no_inline)]
pub use tokio;
#[doc(no_inline)]
pub use uni_db;
#[doc(no_inline)]
pub use uni_locy;
