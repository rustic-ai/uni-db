// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A procedure that yields no columns can be called.
//!
//! The Rhai and Python procedure adapters assemble the guest's rows into an
//! Arrow batch with `RecordBatch::try_new`, which takes the row count from the
//! first column and refuses a batch without columns ("must either specify a
//! row count or at least one column"). A procedure declared with `yields: []`
//! (a void procedure) was accepted at registration and failed at every call.
//! The zero-argument side of the same defect (the WASM and Extism adapters
//! pack the arguments into a batch the same way) is pinned in the loader
//! crates' own tests.

// Rust guideline compliant

use uni_db::Uni;
use uni_plugin::{Capability, CapabilitySet};

#[cfg(feature = "rhai-plugins")]
#[tokio::test]
async fn a_rhai_procedure_without_yields_is_callable() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let script = r#"
        fn uni_manifest() {
            #{
                id: "t.rv",
                version: "0.1.0",
                determinism: "pure",
                procedures: [ #{ name: "nothing", args: [], yields: [], mode: "read" } ],
            }
        }
        fn nothing() { [#{}, #{}] }
    "#;
    db.load_rhai_plugin(
        &uni_plugin_rhai::RhaiLoader::new(),
        script,
        &CapabilitySet::from_iter_of([Capability::Procedure]),
    )?;
    let rows = db
        .session()
        .query("CALL t.rv.nothing() RETURN 1 AS one")
        .await?;
    // One output row per row the procedure produced.
    assert_eq!(rows.rows().len(), 2);
    Ok(())
}

#[cfg(feature = "pyo3-plugins")]
#[tokio::test]
async fn a_python_procedure_without_yields_is_callable() -> anyhow::Result<()> {
    use pyo3::Python;
    const MODULE: &str = r#"
db.set_plugin_id("t.pv")
db.set_version("0.1.0")

@db.procedure("void", args=[], yields=[], mode="read")
def void():
    return [{}, {}]
"#;
    Python::initialize();
    let db = Uni::in_memory().build().await?;
    let loader = uni_plugin_pyo3::PythonPluginLoader::with_default_plugin_id("t.pv");
    let caps = CapabilitySet::from_iter_of([Capability::Procedure]);
    Python::attach(|py| db.load_python_plugin(py, &loader, MODULE, "t.pv", &caps))?;
    let rows = db
        .session()
        .query("CALL t.pv.void() RETURN 1 AS one")
        .await?;
    assert_eq!(rows.rows().len(), 2);
    Ok(())
}
