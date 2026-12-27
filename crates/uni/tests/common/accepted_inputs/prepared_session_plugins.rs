// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A statement prepared on a session sees the plugins registered on it.
//!
//! `session.query` and `session.locy` resolve a procedure or scalar function
//! in the session's plugin registry first, then in the instance registry.
//! `session.prepare` and `session.prepare_locy` did not: they executed
//! against the instance registry alone, so a session-registered procedure or
//! function was unknown to the prepared statement while the same text ran
//! through `session.query`.

// Rust guideline compliant

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Result;
use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use datafusion::scalar::ScalarValue;
use uni_db::{Session, Uni, Value};
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::procedure::{
    ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

/// `sess.count()`: counts its calls and yields `n = 1`.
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

fn procedure_signature() -> ProcedureSignature {
    ProcedureSignature {
        args: vec![],
        yields: vec![Field::new("n", DataType::Int64, false)],
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        mode: ProcedureMode::Read,
        side_effects: uni_plugin::SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Counts its calls.".to_owned(),
    }
}

/// `sess.seven()`: returns 7.
struct Seven;

fn scalar_signature() -> FnSignature {
    FnSignature {
        args: vec![],
        returns: ArgType::Primitive(DataType::Int64),
        volatility: Volatility::Immutable,
        null_handling: NullHandling::PropagateNulls,
    }
}

impl ScalarPluginFn for Seven {
    fn signature(&self) -> &FnSignature {
        static SIG: std::sync::OnceLock<FnSignature> = std::sync::OnceLock::new();
        SIG.get_or_init(scalar_signature)
    }

    fn invoke(&self, _args: &[ColumnarValue], _rows: usize) -> Result<ColumnarValue, FnError> {
        Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(7))))
    }
}

/// Register `sess.count()` and `sess.seven()` in `session`'s own registry.
fn register(session: &Session) -> Result<Arc<AtomicUsize>> {
    let calls = Arc::new(AtomicUsize::new(0));
    let caps = CapabilitySet::from_iter_of([Capability::Procedure, Capability::ScalarFn]);
    let mut r = PluginRegistrar::new(PluginId::new("sess"), &caps, session.plugin_registry());
    r.procedure(
        QName::new("sess", "count"),
        procedure_signature(),
        Arc::new(Counter {
            calls: Arc::clone(&calls),
            signature: procedure_signature(),
        }),
    )?;
    r.scalar_fn(
        QName::new("sess", "seven"),
        scalar_signature(),
        Arc::new(Seven),
    )?;
    r.commit_to_registry()?;
    Ok(calls)
}

#[tokio::test]
async fn a_prepared_query_sees_session_procedures() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let calls = register(&session)?;
    let cypher = "CALL sess.count() YIELD n RETURN n";

    // The control: the live path resolves it.
    let rows = session.query(cypher).await?;
    assert_eq!(rows.rows()[0].value("n"), Some(&Value::Int(1)));

    let prepared = session.prepare(cypher).await?;
    for run in 1..=2 {
        let rows = prepared.execute(&[]).await?;
        assert_eq!(rows.rows()[0].value("n"), Some(&Value::Int(1)), "run {run}");
    }
    let rows = prepared.bind().execute().await?;
    assert_eq!(rows.rows()[0].value("n"), Some(&Value::Int(1)), "binder");
    assert_eq!(calls.load(Ordering::SeqCst), 4);

    // A statement prepared on another session does not see it.
    let other = db.session();
    let refused = match other.prepare(cypher).await {
        Ok(p) => p.execute(&[]).await.is_err(),
        Err(_) => true,
    };
    assert!(refused, "another session's procedure must stay unknown");
    Ok(())
}

#[tokio::test]
async fn a_prepared_query_sees_session_scalar_functions() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    register(&session)?;
    let cypher = "RETURN sess.seven() AS v";

    let rows = session
        .query(cypher)
        .await
        .map_err(|e| anyhow::anyhow!("control, session.query: {e}"))?;
    assert_eq!(rows.rows()[0].value("v"), Some(&Value::Int(7)), "control");

    let prepared = session.prepare(cypher).await?;
    let rows = prepared.execute(&[]).await?;
    assert_eq!(rows.rows()[0].value("v"), Some(&Value::Int(7)));
    Ok(())
}

#[tokio::test]
async fn a_prepared_locy_program_sees_session_plugins() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let calls = register(&session)?;

    let prepared = session
        .prepare_locy("CALL sess.count() YIELD n RETURN n")
        .await?;
    prepared.execute(&[]).await?;
    prepared.bind().execute().await?;
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let prepared = session.prepare_locy("RETURN sess.seven() AS v").await?;
    let result = prepared.execute(&[]).await?;
    let rows = result
        .command_results()
        .iter()
        .find_map(|c| match c {
            uni_locy::CommandResult::Cypher(rows) => Some(rows),
            _ => None,
        })
        .expect("the program's Cypher command yields rows");
    assert_eq!(rows[0].get("v"), Some(&Value::Int(7)));
    Ok(())
}
