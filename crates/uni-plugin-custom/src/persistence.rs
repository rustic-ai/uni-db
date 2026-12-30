// Rust guideline compliant
//! Persistence backends for declared-plugin records.
//!
//! A declaration made through `uni.plugin.declare*` survives a restart. The
//! [`DeclaredPluginStore`](super::DeclaredPluginStore) holds it in memory; a
//! [`Persistence`] backend keeps it:
//!
//! - [`NullPersistence`] keeps nothing.
//! - [`JsonFilePersistence`] keeps the [`DeclaredPlugin`] records in a JSON
//!   file under the database's directory.
//!
//! The host's backend adds a `_DeclaredPlugin` graph record of each
//! declaration.

use std::io;
use std::path::PathBuf;
use std::sync::Mutex;

use thiserror::Error;
use uni_sidecar::{SidecarIoError, SystemSidecar};

use crate::DeclaredPlugin;

/// Errors raised by [`Persistence`] backends.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PersistenceError {
    /// I/O failure while reading or writing the sidecar.
    #[error("persistence I/O: {0}")]
    Io(#[from] io::Error),

    /// JSON encode / decode failure.
    #[error("persistence serde: {0}")]
    Serde(#[from] serde_json::Error),
}

impl From<SidecarIoError> for PersistenceError {
    fn from(e: SidecarIoError) -> Self {
        // The sidecar's variants already carry path + cause in their Display;
        // fold them into the I/O arm (the message preserves the detail).
        PersistenceError::Io(io::Error::other(e.to_string()))
    }
}

/// A persistence backend for declared-plugin records.
///
/// Implementations must be `Send + Sync` because the
/// [`crate::CustomPlugin`] holds an `Arc<dyn Persistence>` shared
/// across procedure invocations on every session thread.
pub trait Persistence: Send + Sync + std::fmt::Debug {
    /// Persist a freshly-declared plugin record.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] on I/O or serialization failure.
    fn save(&self, plugin: &DeclaredPlugin) -> Result<(), PersistenceError>;

    /// Remove a previously persisted record by qname.
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] on I/O or serialization failure.
    fn delete(&self, qname: &str) -> Result<(), PersistenceError>;

    /// Replay every persisted declaration (in any order — callers
    /// must topologically sort if dependency ordering matters).
    ///
    /// # Errors
    ///
    /// Returns [`PersistenceError`] on I/O or deserialization failure.
    fn load_all(&self) -> Result<Vec<DeclaredPlugin>, PersistenceError>;

    /// Whether a declaration also has a graph record, which the declaring
    /// transaction writes with its own rows.
    fn has_graph_records(&self) -> bool {
        false
    }

    /// Writes a graph record outside the declaring transaction, best effort.
    fn publish(&self, _record: &uni_plugin::host::SystemRecord) {}
}

/// In-memory persistence that drops every record on the floor.
///
/// Used by tests and by `CustomPlugin::new_in_memory()` when the host
/// does not provide a data directory.
#[derive(Debug, Default)]
pub struct NullPersistence;

impl Persistence for NullPersistence {
    fn save(&self, _plugin: &DeclaredPlugin) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn delete(&self, _qname: &str) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn load_all(&self) -> Result<Vec<DeclaredPlugin>, PersistenceError> {
        Ok(Vec::new())
    }
}

/// On-disk JSON-sidecar persistence.
///
/// Records are stored as a JSON array on a single file under the
/// configured path. Reads parse the whole file; writes serialize the
/// whole array. This is intentionally simple — declared plugins are
/// metadata, not throughput-sensitive.
///
/// File format (proposal §9.7 schema, JSON-encoded):
///
/// ```json
/// [
///   {
///     "qname": "mycorp.fullName",
///     "kind": "Function",
///     "body": "$first + ' ' + $last",
///     "signature_json": "{...}",
///     "dependencies": [],
///     "declared_by": "alice",
///     "active": true
///   }
/// ]
/// ```
#[derive(Debug)]
pub struct JsonFilePersistence {
    /// Atomic JSON IO (temp + fsync + rename + parent-dir fsync), shared with
    /// the `uni-plugin-host` persisters via [`uni_sidecar`].
    sidecar: SystemSidecar<Vec<DeclaredPlugin>>,
    /// Serializes the read-modify-write in `save` / `delete`.
    write_guard: Mutex<()>,
}

impl JsonFilePersistence {
    /// Construct a persistence backend at the exact `path`.
    ///
    /// The file is created on first write. If it does not exist at
    /// construction time, [`Self::load_all`] returns an empty vector. The path
    /// is used verbatim (via [`SystemSidecar::at_path`]) so existing
    /// `declared_plugins.json` files keep loading across an upgrade.
    #[must_use]
    pub fn new(path: PathBuf) -> Self {
        Self {
            sidecar: SystemSidecar::at_path(path),
            write_guard: Mutex::new(()),
        }
    }

    /// The stored records; none if there is no file.
    ///
    /// An empty file is damage: [`SystemSidecar::store`] puts a complete one
    /// in place. Taken for "no declarations", as the other sidecars take it, it
    /// opened the store without its triggers and functions, and the next
    /// declaration replaced what a backup might still have restored.
    fn read(&self) -> Result<Vec<DeclaredPlugin>, PersistenceError> {
        let path = self.sidecar.path();
        match std::fs::metadata(path) {
            Ok(found) if found.len() == 0 => Err(PersistenceError::Io(io::Error::other(format!(
                "`{}` is empty, which no write leaves: restore it from a backup, or remove it if \
                 the database has no declarations",
                path.display()
            )))),
            // A missing file and a failed read are for the load to tell apart.
            _ => Ok(self.sidecar.load()?),
        }
    }
}

impl Persistence for JsonFilePersistence {
    fn save(&self, plugin: &DeclaredPlugin) -> Result<(), PersistenceError> {
        let _guard = self.write_guard.lock().expect("persistence mutex poisoned");
        let mut plugins = self.read()?;
        if let Some(slot) = plugins.iter_mut().find(|p| p.qname == plugin.qname) {
            *slot = plugin.clone();
        } else {
            plugins.push(plugin.clone());
        }
        self.sidecar.store(&plugins)?;
        Ok(())
    }

    fn delete(&self, qname: &str) -> Result<(), PersistenceError> {
        let _guard = self.write_guard.lock().expect("persistence mutex poisoned");
        let mut plugins = self.read()?;
        plugins.retain(|p| p.qname != qname);
        self.sidecar.store(&plugins)?;
        Ok(())
    }

    fn load_all(&self) -> Result<Vec<DeclaredPlugin>, PersistenceError> {
        let _guard = self.write_guard.lock().expect("persistence mutex poisoned");
        self.read()
    }
}
