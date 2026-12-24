// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Where declared plugins are kept.
//!
//! A declaration made through `uni.plugin.declare*` survives a restart in two
//! places. The sidecar `<data_path>/_system/declared_plugins.json` is what
//! startup reads; it is replaced atomically, and backups of the directory
//! include it. A `_DeclaredPlugin` graph record shows it to `MATCH` and is
//! written in the declaring statement's own transaction (see
//! [`uni_plugin::host::TransactionEffects`]).
//!
//! The backend is in this crate because the graph record needs the host.

// Rust guideline compliant

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use uni_plugin::host::SystemRecord;
use uni_plugin_custom::{DeclaredPlugin, JsonFilePersistence, Persistence, PersistenceError};

use crate::host::HostCypherExecutor;

/// Lazy bridge from a `Persistence` backend to the host's executor.
///
/// Backends constructed at `register_builtin_plugins` time hold one of
/// these. The host's `Uni::build` flow calls [`Self::set_host_executor`]
/// **after** the host is fully constructed, at which point
/// [`Self::write_record`] writes through the host.
///
/// Holds the executor as a strong `Arc<dyn HostCypherExecutor>`; the
/// executor itself only weakly references the host, so the
/// persistence ↔ host cycle doesn't leak. A record written before
/// the wiring is skipped.
#[derive(Debug, Default)]
pub struct LazyCypherSink {
    host_executor: OnceLock<Arc<dyn HostCypherExecutor>>,
}

impl LazyCypherSink {
    /// Construct an unwired sink.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Wire the host-side Cypher executor. Idempotent.
    pub fn set_host_executor(&self, exec: Arc<dyn HostCypherExecutor>) {
        let _ = self.host_executor.set(exec);
    }

    /// Writes a graph record in a transaction of its own.
    ///
    /// Best effort: the durable copy is the caller's sidecar file, so a
    /// failure is logged and nothing else.
    pub fn write_record(&self, record: &SystemRecord) {
        let written = match self.host_executor.get() {
            Some(executor) => executor
                .write_system_record(record)
                .map_err(|e| e.to_string()),
            None => Err("the database is still opening".to_owned()),
        };
        if let Err(reason) = written {
            tracing::debug!(
                label = record.label,
                key = %record.key,
                %reason,
                "graph record not written",
            );
        }
    }
}

/// Persistence backend for the host's declared-plugin records.
///
/// A JSON sidecar at `<data_path>/_system/declared_plugins.json`, written as
/// [`JsonFilePersistence`] writes it, plus graph records for declarations made
/// outside a transaction.
#[derive(Debug)]
pub struct SystemLabelPersistence {
    inner: JsonFilePersistence,
    sidecar_path: PathBuf,
    /// Writes a graph record in a transaction of its own, for a
    /// declaration whose own transaction cannot hold it (one on a fork).
    /// `load_all` never reads the graph: the sink is not wired yet when it
    /// runs.
    cypher_sink: Arc<LazyCypherSink>,
}

impl SystemLabelPersistence {
    /// Construct rooted at `data_path/_system/declared_plugins.json`.
    ///
    /// `data_path` is the database's filesystem root (the URI passed
    /// to `Uni::open` for local-disk instances).
    /// For in-memory / object-store instances where no local root
    /// exists, callers fall back to
    /// [`uni_plugin_custom::NullPersistence`].
    ///
    /// # Examples
    ///
    /// ```
    /// # use std::path::PathBuf;
    /// # use uni_plugin_host::persistence::SystemLabelPersistence;
    /// let p = SystemLabelPersistence::new(PathBuf::from("/tmp/mydb"));
    /// assert!(p.sidecar_path().ends_with("declared_plugins.json"));
    /// ```
    #[must_use]
    pub fn new(data_path: impl Into<PathBuf>) -> Self {
        let mut sidecar_path = data_path.into();
        sidecar_path.push("_system");
        sidecar_path.push("declared_plugins.json");
        let inner = JsonFilePersistence::new(sidecar_path.clone());
        Self {
            inner,
            sidecar_path,
            cypher_sink: Arc::new(LazyCypherSink::new()),
        }
    }

    /// Borrow the underlying sidecar path (for diagnostics + tests).
    #[must_use]
    pub fn sidecar_path(&self) -> &Path {
        &self.sidecar_path
    }

    /// Borrow the lazy cypher sink so the host can wire it after
    /// `Uni::build` completes.
    #[must_use]
    pub fn cypher_sink(&self) -> &Arc<LazyCypherSink> {
        &self.cypher_sink
    }
}

impl Persistence for SystemLabelPersistence {
    fn save(&self, plugin: &DeclaredPlugin) -> Result<(), PersistenceError> {
        self.inner.save(plugin)
    }

    fn delete(&self, qname: &str) -> Result<(), PersistenceError> {
        self.inner.delete(qname)
    }

    fn load_all(&self) -> Result<Vec<DeclaredPlugin>, PersistenceError> {
        // The file is what a restart reads; the graph record is a projection.
        self.inner.load_all()
    }

    fn has_graph_records(&self) -> bool {
        true
    }

    fn publish(&self, record: &SystemRecord) {
        self.cypher_sink.write_record(record);
    }
}

/// Choose the appropriate persistence backend for a `Uni` instance.
///
/// Returns [`SystemLabelPersistence`] when `data_path` is a local
/// filesystem path; falls back to [`uni_plugin_custom::NullPersistence`]
/// when the instance is in-memory / object-store-backed (no local
/// root for the JSON sidecar).
///
/// The optional second tuple element is the [`LazyCypherSink`] held by
/// the `SystemLabelPersistence` (none for the null backend). The
/// host's `Uni::build` flow stashes it and calls
/// [`LazyCypherSink::set_host_executor`] after the host is constructed,
/// at which point `publish` can write `_DeclaredPlugin` records.
#[must_use]
pub fn persistence_for_data_path(
    data_path: Option<&Path>,
) -> (Arc<dyn Persistence>, Option<Arc<LazyCypherSink>>) {
    match data_path {
        Some(path) => {
            let p = Arc::new(SystemLabelPersistence::new(path.to_owned()));
            let sink = Arc::clone(p.cypher_sink());
            (p as Arc<dyn Persistence>, Some(sink))
        }
        None => (Arc::new(uni_plugin_custom::NullPersistence), None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn fixture_plugin() -> DeclaredPlugin {
        DeclaredPlugin {
            qname: "mycorp.fullName".to_owned(),
            kind: "function".to_owned(),
            body: "$first + ' ' + $last".to_owned(),
            signature_json: "{}".to_owned(),
            dependencies: vec![],
            declared_by: "alice".to_owned(),
            active: true,
        }
    }

    #[test]
    fn sidecar_lives_under_system_subdir() {
        let p = SystemLabelPersistence::new("/tmp/mydb");
        assert!(p.sidecar_path().to_string_lossy().contains("/_system/"));
        assert!(p.sidecar_path().ends_with("declared_plugins.json"));
    }

    #[test]
    fn save_and_load_round_trip() {
        let tmp = TempDir::new().unwrap();
        let p = SystemLabelPersistence::new(tmp.path().to_path_buf());
        let plugin = fixture_plugin();
        p.save(&plugin).expect("save");
        let loaded = p.load_all().expect("load_all");
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0], plugin);
    }

    #[test]
    fn delete_removes_the_record() {
        let tmp = TempDir::new().unwrap();
        let p = SystemLabelPersistence::new(tmp.path().to_path_buf());
        let plugin = fixture_plugin();
        p.save(&plugin).expect("save");
        p.delete(&plugin.qname).expect("delete");
        let loaded = p.load_all().expect("load_all");
        assert!(loaded.is_empty());
    }

    #[test]
    fn save_then_close_reopen_survives() {
        let tmp = TempDir::new().unwrap();
        {
            let p = SystemLabelPersistence::new(tmp.path().to_path_buf());
            p.save(&fixture_plugin()).expect("save");
        }
        // New instance pointing at the same root.
        let p = SystemLabelPersistence::new(tmp.path().to_path_buf());
        let loaded = p.load_all().expect("load_all");
        assert_eq!(loaded.len(), 1, "declaration must survive close+reopen");
    }

    #[test]
    fn persistence_for_in_memory_returns_null() {
        let (p, sink) = persistence_for_data_path(None);
        assert!(sink.is_none(), "NullPersistence has no cypher sink");
        assert!(p.load_all().expect("load_all").is_empty());
        p.save(&fixture_plugin()).expect("null save is ok");
        assert!(
            p.load_all().expect("load_all").is_empty(),
            "NullPersistence drops on the floor"
        );
    }

    #[test]
    fn persistence_for_local_path_returns_sink() {
        let tmp = TempDir::new().unwrap();
        let (_p, sink) = persistence_for_data_path(Some(tmp.path()));
        assert!(
            sink.is_some(),
            "local-path persistence must expose a cypher sink"
        );
    }

    /// Declarations are replayed before the database can take a write.
    #[test]
    fn a_record_published_while_the_database_opens_is_skipped() {
        let tmp = TempDir::new().unwrap();
        let p = SystemLabelPersistence::new(tmp.path().to_path_buf());
        assert!(p.has_graph_records());
        p.publish(&SystemRecord {
            label: "_DeclaredPlugin",
            key: "mycorp.fullName".to_owned(),
            properties: None,
        });
        assert!(p.load_all().expect("load_all").is_empty());
    }
}
