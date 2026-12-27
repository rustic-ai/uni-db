// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A Locy program sees the procedures registered on its session.
//!
//! `session.query` resolves a procedure in the session's plugin registry, then
//! in the instance registry. A Locy program run on the same session did not:
//! it ran against the instance registry alone, so a session-registered
//! procedure could not be called from it, and the Locy gates (the
//! session-level refusal of schema / administrative procedures, the
//! authorization verbs) looked the procedure's mode up in the instance
//! registry only.

// Rust guideline compliant

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Result;
use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use uni_db::{Session, Uni, Value};
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::procedure::{
    ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

use super::text;

/// `sess.<name>()`: counts its calls and yields `n = 1`.
struct Counter {
    calls: Arc<AtomicUsize>,
    signature: ProcedureSignature,
}

impl ProcedurePlugin for Counter {
    fn signature(&self) -> &ProcedureSignature {
        &self.signature
    }

    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        _args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let arr = Arc::new(Int64Array::from(vec![1_i64])) as Arc<dyn Array>;
        let batch = RecordBatch::try_new(schema, vec![arr])
            .map_err(|e| FnError::new(0x600, format!("counter: {e}")))?;
        Ok(batch_into_stream(batch))
    }
}

fn signature(mode: ProcedureMode) -> ProcedureSignature {
    ProcedureSignature {
        args: vec![],
        yields: vec![Field::new("n", DataType::Int64, false)],
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        mode,
        side_effects: uni_plugin::SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Counts its calls.".to_owned(),
    }
}

/// Register `sess.<name>()` with `mode` in `session`'s own plugin registry.
fn register(session: &Session, name: &str, mode: ProcedureMode) -> Result<Arc<AtomicUsize>> {
    let calls = Arc::new(AtomicUsize::new(0));
    let caps = CapabilitySet::from_iter_of([Capability::Procedure, Capability::ProcedureSchema]);
    let mut r = PluginRegistrar::new(PluginId::new("sess"), &caps, session.plugin_registry());
    r.procedure(
        QName::new("sess", name),
        signature(mode),
        Arc::new(Counter {
            calls: Arc::clone(&calls),
            signature: signature(mode),
        }),
    )?;
    r.commit_to_registry()?;
    Ok(calls)
}

#[tokio::test]
async fn a_session_procedure_is_callable_from_locy() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let calls = register(&session, "read", ProcedureMode::Read)?;
    let cypher = "CALL sess.read() YIELD n RETURN n";

    // The control: Cypher on the session resolves it.
    let rows = session.query(cypher).await?;
    assert_eq!(rows.rows()[0].value("n"), Some(&Value::Int(1)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    session.locy(cypher).await?;
    assert_eq!(calls.load(Ordering::SeqCst), 2, "session.locy");
    session.locy_with(cypher).run().await?;
    assert_eq!(calls.load(Ordering::SeqCst), 3, "session.locy_with.run");
    session.locy_with(cypher).profile().await?;
    assert_eq!(calls.load(Ordering::SeqCst), 4, "session.locy_with.profile");

    // Another session does not see it.
    let other = db.session();
    assert!(
        other.locy(cypher).await.is_err(),
        "another session's procedure"
    );
    Ok(())
}

#[tokio::test]
async fn a_session_schema_procedure_is_refused_in_a_session_level_program() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let calls = register(&session, "ddl", ProcedureMode::Schema)?;
    let err = session
        .locy("CALL sess.ddl() YIELD n RETURN n")
        .await
        .expect_err("a schema procedure cannot run in a session-level Locy program");
    assert!(
        text(&err).contains("cannot run in a session-level Locy program"),
        "{}",
        text(&err)
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "the refused procedure must not run"
    );
    Ok(())
}
