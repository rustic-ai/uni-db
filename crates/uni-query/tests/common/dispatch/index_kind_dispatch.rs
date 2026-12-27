#![allow(dead_code, unused_imports, clippy::all)]
//! `IndexKindProvider` registrations are refused by the registrar, because
//! no DDL path ever built or probed an index through one.
//
// Rust guideline compliant

use std::sync::Arc;

use arrow_array::RecordBatch;
use uni_plugin::traits::index::{IndexBuild, IndexHandle, IndexKind, IndexKindProvider};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, PluginRegistry};

#[derive(Debug)]
struct StubProvider;

impl IndexKindProvider for StubProvider {
    fn kind(&self) -> IndexKind {
        IndexKind::new("test_stub")
    }
    fn build(&self, _src: &RecordBatch, _opts: &str) -> Result<Box<dyn IndexBuild>, FnError> {
        Err(FnError::new(0, "stub"))
    }
    fn open(&self, _bytes: &[u8]) -> Result<Box<dyn IndexHandle>, FnError> {
        Err(FnError::new(0, "stub"))
    }
}

/// Index kinds are refused at registration: no DDL path builds or probes an
/// index through an `IndexKindProvider`, so a registered kind would never be
/// consulted. Nothing reaches the registry.
#[test]
fn index_kind_registration_is_refused() {
    let registry = Arc::new(PluginRegistry::default());
    let plugin_id = PluginId::new("test_idx");
    let caps = CapabilitySet::from_iter_of([Capability::Index]);
    let mut r = PluginRegistrar::new(plugin_id, &caps, &registry);
    let err = r
        .index_kind(IndexKind::new("test_stub"), Arc::new(StubProvider))
        .expect_err("index kinds are refused at registration");
    assert!(
        matches!(err, uni_plugin::PluginError::SurfaceUnsupported { .. }),
        "got {err:?}"
    );
    r.commit_to_registry().unwrap();
    assert!(registry.index_kind(&IndexKind::new("test_stub")).is_none());
    assert!(registry.iter_index_kinds().is_empty());
}
