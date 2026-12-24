//! Filesystem host fns — gated by [`Capability::Filesystem`].
//!
//! `uni_fs_read(path) -> string` reads a UTF-8 file; `uni_fs_write(path, data)`
//! writes one. Enforcement is layered:
//!
//! - **Layer 2 (link-time):** the fns are only registered on engines whose
//!   effective capability set holds a `Filesystem` variant.
//! - **Layer 3a (lexical):** each call's `path` is normalized via
//!   [`uni_plugin::normalize_capability_path`] — relative paths and `..`
//!   escapes above the root are refused — and the **normalized** path is
//!   matched against the grant's `read` / `write` allow-list *before* any
//!   filesystem access (so a disallowed path cannot even probe existence).
//! - **Layer 3b (links):** the path is resolved
//!   ([`uni_common::confined::resolve`]), following links to the real target
//!   and refusing one whose target does not exist, and the **resolved** path is
//!   matched again.
//! - **Layer 3c (open):** the resolved path is opened without following any
//!   link, component by component, so a link put in place after 3b is refused
//!   and not followed. Only regular files are opened.

#![cfg(feature = "rhai-runtime")]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rhai::Engine;
use uni_common::confined;
use uni_plugin::{Capability, CapabilitySet, normalize_capability_path};

use crate::host_fn_impls::rt_err;
use crate::host_fns::{RhaiHostFnRegistry, RhaiHostFnSpec};
use crate::loader::RhaiLoader;

/// Register `uni_fs_read` and `uni_fs_write` on the loader's host-fn
/// registry. The engine factory only registers them on engines whose
/// effective capability set contains a `Filesystem` variant.
pub fn register(loader: &mut RhaiLoader) {
    let placeholder = Capability::Filesystem {
        read: uni_plugin::AllowList::everything(),
        write: uni_plugin::AllowList::everything(),
    };
    loader.host_fns_mut().register(RhaiHostFnSpec::gated(
        "uni.fs.read",
        placeholder.clone(),
        "Read a UTF-8 file from the host filesystem.",
        register_fs_read,
    ));
    loader.host_fns_mut().register(RhaiHostFnSpec::gated(
        "uni.fs.write",
        placeholder,
        "Write a UTF-8 string to a host filesystem path.",
        register_fs_write,
    ));
}

fn register_fs_read(engine: &mut Engine, caps: &CapabilitySet) {
    let caps = caps.clone();
    engine.register_fn(
        "uni_fs_read",
        move |path: &str| -> Result<String, Box<rhai::EvalAltResult>> {
            read(&caps, path).map_err(|e| rt_err(format!("uni.fs.read: {e}")))
        },
    );
}

fn register_fs_write(engine: &mut Engine, caps: &CapabilitySet) {
    let caps = caps.clone();
    engine.register_fn(
        "uni_fs_write",
        move |path: &str, data: &str| -> Result<(), Box<rhai::EvalAltResult>> {
            write(&caps, path, data).map_err(|e| rt_err(format!("uni.fs.write: {e}")))
        },
    );
}

fn read(caps: &CapabilitySet, path: &str) -> Result<String, String> {
    let resolved = resolve_granted(path, "read", |p| {
        caps.iter().any(|c| c.filesystem_read_allows(p))
    })?;
    let bytes = confined::read(&resolved).map_err(|e| format!("`{path}`: {e}"))?;
    String::from_utf8(bytes).map_err(|_| format!("`{path}` is not UTF-8"))
}

fn write(caps: &CapabilitySet, path: &str, data: &str) -> Result<(), String> {
    let resolved = resolve_granted(path, "write", |p| {
        caps.iter().any(|c| c.filesystem_write_allows(p))
    })?;
    confined::write(&resolved, data.as_bytes()).map_err(|e| format!("`{path}`: {e}"))
}

/// Resolves `path` to the real path of a file that `granted` admits.
///
/// Order matters: the allow-list is matched on the lexically normalized path
/// *before* any filesystem access, so that errors do not tell which files exist
/// outside it, and again on the resolved path, so that a link inside an allowed
/// directory does not lead out of it.
///
/// # Errors
///
/// Returns a message when `path` is relative or escapes the root, is outside
/// the `kind` allow-list before or after resolution, or does not resolve (its
/// directory is missing, or it is a link to a path that does not exist).
fn resolve_granted(
    path: &str,
    kind: &str,
    granted: impl Fn(&Path) -> bool,
) -> Result<PathBuf, String> {
    let normal = normalize_capability_path(path)
        .ok_or_else(|| format!("path `{path}` is not an absolute, traversal-free path"))?;
    if !granted(&normal) {
        return Err(format!(
            "path `{path}` not in granted Filesystem {kind} allow-list"
        ));
    }
    let resolved = confined::resolve(&normal).map_err(|e| format!("`{path}`: {e}"))?;
    if !granted(&resolved) {
        return Err(format!(
            "path `{path}` resolves outside the granted Filesystem {kind} allow-list"
        ));
    }
    Ok(resolved)
}

/// Test-only: register `uni_fs_read` directly into a registry without a
/// full `RhaiLoader`.
#[doc(hidden)]
pub fn _register_for_test(reg: &mut RhaiHostFnRegistry) {
    let cap = Capability::Filesystem {
        read: uni_plugin::AllowList::everything(),
        write: uni_plugin::AllowList::nothing(),
    };
    reg.register(RhaiHostFnSpec {
        name: "uni.fs.read".into(),
        required_capability: Some(cap),
        docs: String::new(),
        register: Arc::new(register_fs_read),
    });
}
