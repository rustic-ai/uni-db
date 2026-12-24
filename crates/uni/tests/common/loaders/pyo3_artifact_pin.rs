// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The host artifact hash-pin allowlist binds both PyO3 load paths.
//!
//! `PluginTrustConfig::pinned_artifacts` promises that every byte-carrying
//! loader rejects a payload whose Blake3 digest is not in the set.
//! `Uni::load_python_plugin` checked it; `Session::add_python_plugin` loaded
//! any module, so a pinned instance accepted arbitrary Python through a
//! session. Each test pins a digest, loads through one path, and asserts the
//! outcome and that a refused module registered nothing.

#![cfg(feature = "pyo3-plugins")]

use std::collections::BTreeSet;

use pyo3::Python;
use uni_db::Uni;
use uni_db::api::plugin_trust::PluginTrustConfig;
use uni_plugin::{Capability, CapabilitySet};
use uni_plugin_pyo3::PythonPluginLoader;

const PLUGIN_ID: &str = "ai.example.pinned";

const MODULE: &str = r#"
db.set_plugin_id("ai.example.pinned")
db.set_version("0.1.0")

@db.scalar_fn("pinned_score", args=["float"], returns="float", determinism="pure")
def pinned_score(x):
    return x * 2.0
"#;

/// A Blake3 hex digest that no test payload has.
const FOREIGN_DIGEST: &str = "0000000000000000000000000000000000000000000000000000000000000000";

async fn open_pinned(digest: &str) -> anyhow::Result<Uni> {
    let mut trust = PluginTrustConfig::default();
    trust.pinned_artifacts = Some(BTreeSet::from([digest.to_string()]));
    Ok(Uni::in_memory().plugin_trust(trust).build().await?)
}

fn caps() -> CapabilitySet {
    CapabilitySet::from_iter_of([Capability::ScalarFn])
}

/// The digest the loader computed, read from a mismatch error's `actual`.
fn actual_digest(message: &str) -> String {
    let tail = message
        .split("actual ")
        .nth(1)
        .unwrap_or_else(|| panic!("no actual digest in: {message}"));
    tail.chars().take_while(char::is_ascii_hexdigit).collect()
}

async fn score_visible(session: &uni_db::Session) -> bool {
    session
        .query_with("RETURN pinned_score(1.0) AS s")
        .fetch_all()
        .await
        .is_ok()
}

#[tokio::test]
async fn session_load_refuses_an_unpinned_module() -> anyhow::Result<()> {
    Python::initialize();
    let db = open_pinned(FOREIGN_DIGEST).await?;
    let session = db.session();
    let loader = PythonPluginLoader::with_default_plugin_id(PLUGIN_ID);

    let err =
        Python::attach(|py| session.add_python_plugin(py, &loader, MODULE, PLUGIN_ID, &caps()))
            .expect_err("a module outside the allowlist must be refused");
    let message = err.to_string();
    assert!(
        message.contains("hash mismatch"),
        "unexpected error: {message}"
    );
    assert!(
        !score_visible(&session).await,
        "a refused module must register nothing"
    );
    Ok(())
}

#[tokio::test]
async fn session_load_accepts_a_pinned_module() -> anyhow::Result<()> {
    Python::initialize();
    let loader = PythonPluginLoader::with_default_plugin_id(PLUGIN_ID);

    // Learn the module's digest from a refusal, then pin exactly it.
    let probe = open_pinned(FOREIGN_DIGEST).await?;
    let probe_session = probe.session();
    let err = Python::attach(|py| {
        probe_session.add_python_plugin(py, &loader, MODULE, PLUGIN_ID, &caps())
    })
    .expect_err("probe load is refused");
    let digest = actual_digest(&err.to_string());
    assert_eq!(digest.len(), 64, "Blake3 hex digest, got {digest:?}");

    let db = open_pinned(&digest).await?;
    let session = db.session();
    let outcome =
        Python::attach(|py| session.add_python_plugin(py, &loader, MODULE, PLUGIN_ID, &caps()))?;
    assert_eq!(outcome.scalars_registered.len(), 1);
    assert!(score_visible(&session).await);
    Ok(())
}

#[tokio::test]
async fn instance_and_session_loads_compute_the_same_digest() -> anyhow::Result<()> {
    Python::initialize();
    let db = open_pinned(FOREIGN_DIGEST).await?;
    let session = db.session();
    let loader = PythonPluginLoader::with_default_plugin_id(PLUGIN_ID);

    let instance_err =
        Python::attach(|py| db.load_python_plugin(py, &loader, MODULE, PLUGIN_ID, &caps()))
            .expect_err("instance load of an unpinned module is refused");
    let session_err =
        Python::attach(|py| session.add_python_plugin(py, &loader, MODULE, PLUGIN_ID, &caps()))
            .expect_err("session load of an unpinned module is refused");
    assert_eq!(
        actual_digest(&instance_err.to_string()),
        actual_digest(&session_err.to_string()),
        "both paths must pin the same payload bytes"
    );
    Ok(())
}
