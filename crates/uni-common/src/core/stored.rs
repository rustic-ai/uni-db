// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Reading the files a store keeps beside its tables.

// Rust guideline compliant

use std::fmt::Display;

use anyhow::Result;
use serde::de::DeserializeOwned;

/// A file of the store that was read, but does not hold what it should.
///
/// Tells damage from a read that failed: the same read may succeed the next
/// time, and what it would have found must not be taken for absent.
#[derive(Debug, thiserror::Error)]
#[error("the store's file `{path}` {kind}: {source}. Restore it from a backup")]
pub struct DamagedFile {
    path: String,
    kind: &'static str,
    source: serde_json::Error,
}

impl DamagedFile {
    /// The file, as a path below the root of the store.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }
}

/// The value in `bytes`, the content of the store's JSON file `path`.
///
/// Every such file is parsed here, so that an error says which one is damaged:
/// a file left empty or cut by a power loss made an open fail with nothing but
/// `EOF while parsing a value at line 1 column 0`.
///
/// # Errors
///
/// A [`DamagedFile`] if `bytes` is not the JSON of a `T`. The outermost text, all many callers
/// show, names `path` and the reason.
///
/// # Examples
///
/// ```
/// # use uni_common::core::stored::parse_stored;
/// assert_eq!(parse_stored::<u64>(&"catalog/horizon.json", b"7").unwrap(), 7);
/// let damaged = parse_stored::<u64>(&"catalog/horizon.json", b"").unwrap_err();
/// assert!(damaged.to_string().contains("catalog/horizon.json"));
/// ```
pub fn parse_stored<T: DeserializeOwned>(path: &impl Display, bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|source| {
        let kind = if bytes.is_empty() {
            "is empty"
        } else {
            "is damaged"
        };
        anyhow::Error::new(DamagedFile {
            path: path.to_string(),
            kind,
            source,
        })
    })
}
