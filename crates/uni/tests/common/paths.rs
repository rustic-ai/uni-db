// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Paths as tests need them, on every platform.

// Rust guideline compliant

use std::path::Path;

/// `path` with `/` between its parts, which every platform takes: for a string
/// in a statement, where `\\` starts an escape, and to compare with.
///
/// A resolved path of Windows loses the `\\?\` before its drive.
pub(crate) fn slashed(path: impl AsRef<Path>) -> String {
    let text = path.as_ref().display().to_string();
    if cfg!(windows) {
        text.trim_start_matches(r"\\?\").replace('\\', "/")
    } else {
        text
    }
}

/// The absolute `path` as a `file://` address, with nothing in it escaped.
pub(crate) fn file_uri(path: impl AsRef<Path>) -> String {
    let path = slashed(path);
    format!("file://{}{path}", if cfg!(windows) { "/" } else { "" })
}

/// Copies the store at `from` to `to` as a crash leaves it.
///
/// Lock files stay behind: they say nothing about a store that is not open, and
/// Windows lets nobody read one while it is held.
pub(crate) fn copy_store(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_store(&entry.path(), &target)?;
        } else if entry.path().extension().is_none_or(|kind| kind != "lock") {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}
