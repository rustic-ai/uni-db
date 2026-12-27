// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A procedure's declared `side_effects` is honoured or refused.
//!
//! - `SideEffects::Writes` on a `Read`-mode procedure contradicts the mode,
//!   which is what decides whether the procedure gets a writer: it is refused
//!   at registration.
//! - `SideEffects::ExternalIo` says the procedure acts outside the database,
//!   where no rollback reaches. It is refused where the engine discards what
//!   a command did: an `ASSUME` body and a session-level Locy program (whose
//!   overlay is dropped and whose writes only reach the graph through
//!   `tx.apply`). The same contexts refuse schema and administrative
//!   procedures for the same reason.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(procedure_side_effects)'

// Rust guideline compliant

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Result;
use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use uni_db::{Uni, UniError};
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::procedure::{
    ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::{
    Capability, CapabilitySet, FnError, PluginError, PluginId, PluginRegistrar, QName, SideEffects,
};

/// `probe.ping()`: yields `ok = true` and counts its invocations.
struct Ping {
    signature: ProcedureSignature,
    calls: Arc<AtomicUsize>,
}

fn signature(mode: ProcedureMode, side_effects: SideEffects) -> ProcedureSignature {
    ProcedureSignature {
        args: vec![],
        yields: vec![Field::new("ok", DataType::Boolean, false)],
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        mode,
        side_effects,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Yields true; stands in for a call to an outside service.".to_owned(),
    }
}

impl ProcedurePlugin for Ping {
    fn signature(&self) -> &ProcedureSignature {
        &self.signature
    }

    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        _args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "ok",
            DataType::Boolean,
            false,
        )]));
        let arr = Arc::new(BooleanArray::from(vec![true])) as Arc<dyn Array>;
        let batch = RecordBatch::try_new(schema, vec![arr])
            .map_err(|e| FnError::new(0x600, format!("probe.ping: {e}")))?;
        Ok(batch_into_stream(batch))
    }
}

/// Registers `probe.ping` with `mode` and `side_effects` on `db`.
fn register(
    db: &Uni,
    mode: ProcedureMode,
    side_effects: SideEffects,
) -> Result<Arc<AtomicUsize>, PluginError> {
    let calls = Arc::new(AtomicUsize::new(0));
    let caps = CapabilitySet::from_iter_of([Capability::Procedure, Capability::ProcedureWrites]);
    let mut r = PluginRegistrar::new(PluginId::new("probe"), &caps, db.plugin_registry());
    r.procedure(
        QName::new("probe", "ping"),
        signature(mode, side_effects),
        Arc::new(Ping {
            signature: signature(mode, side_effects),
            calls: Arc::clone(&calls),
        }),
    )?;
    r.commit_to_registry()?;
    Ok(calls)
}

async fn external_io_db() -> Result<(Uni, Arc<AtomicUsize>)> {
    let db = Uni::in_memory().build().await?;
    let calls = register(&db, ProcedureMode::Read, SideEffects::ExternalIo)?;
    Ok((db, calls))
}

fn assert_external_io_refused(result: Result<uni_db::locy::LocyResult, UniError>, place: &str) {
    match result {
        Err(e) => {
            let msg = e.to_string();
            for needle in ["probe.ping", "external", place] {
                assert!(msg.contains(needle), "message lacks {needle:?}: {msg}");
            }
        }
        Ok(_) => panic!("an external-I/O procedure ran in {place}"),
    }
}

#[tokio::test]
async fn read_mode_procedure_declaring_writes_is_refused_at_registration() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let err = register(&db, ProcedureMode::Read, SideEffects::Writes)
        .expect_err("a Read-mode procedure cannot write");
    match &err {
        PluginError::ProcedureSignatureInvalid { procedure, reason } => {
            assert_eq!(procedure, "probe.ping");
            assert!(reason.contains("ProcedureMode::Write"), "{reason}");
        }
        other => panic!("expected ProcedureSignatureInvalid, got {other:?}"),
    }
    // Nothing was registered.
    assert!(
        db.session()
            .query("CALL probe.ping() YIELD ok RETURN ok")
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn external_io_procedure_refused_in_assume_body() -> Result<()> {
    let (db, calls) = external_io_db().await?;
    let tx = db.session().tx().await?;
    let result = tx
        .locy(
            "ASSUME { CREATE (:Marker {name: 'm'}) } THEN {\n\
             CALL probe.ping() YIELD ok RETURN ok\n\
             }",
        )
        .await;
    assert_external_io_refused(result, "an ASSUME body");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the procedure ran");
    Ok(())
}

#[tokio::test]
async fn external_io_procedure_refused_in_session_level_program() -> Result<()> {
    let (db, calls) = external_io_db().await?;
    let result = db
        .session()
        .locy("CALL probe.ping() YIELD ok RETURN ok")
        .await;
    assert_external_io_refused(result, "a session-level Locy program");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the procedure ran");
    Ok(())
}

#[tokio::test]
async fn external_io_procedure_runs_where_its_effect_is_not_discarded() -> Result<()> {
    let (db, calls) = external_io_db().await?;
    // A transaction's Locy program: its commands act for real.
    let tx = db.session().tx().await?;
    tx.locy("CALL probe.ping() YIELD ok RETURN ok").await?;
    tx.commit().await?;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    // A plain query.
    let rows = db
        .session()
        .query("CALL probe.ping() YIELD ok RETURN ok")
        .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    Ok(())
}
