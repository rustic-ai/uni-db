// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Every entry point of a session resolves the plugins registered on it.
//!
//! A procedure or scalar function registered in `session.plugin_registry()`
//! is resolved there first, then in the instance registry, whichever way the
//! statement reaches the engine: `query`, `query_with` (rows, cursor, explain,
//! profile), `run`, a transaction's `query` / `query_with` / `execute` /
//! `execute_with` / `prepare` / `locy` / `prepare_locy`, and the Locy builders.
//! A transaction scoped the instance registry alone, so a statement run in
//! `session.tx()` did not see the session's plugins while the same text ran
//! through `session.query`.
//!
//! The Locy compiler's oracles (is a recursive `FOLD` aggregate monotone, which
//! way does it move for `REQUIRE`) resolve the same way: a monotone Locy
//! aggregate registered on the session is accepted in a recursive rule by every
//! path that compiles a program, not only by `session.compile_locy`.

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

use super::text;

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

const CALL: &str = "CALL sess.count() YIELD n RETURN n";
const SCALAR: &str = "RETURN sess.seven() AS v";

/// The first row's `column`, failing with `what` when it is not `expected`.
fn assert_first(rows: &uni_db::QueryResult, column: &str, expected: i64, what: &str) {
    assert_eq!(
        rows.rows().first().and_then(|r| r.value(column)),
        Some(&Value::Int(expected)),
        "{what}"
    );
}

#[tokio::test]
async fn session_statements_see_session_plugins() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let calls = register(&session)?;

    for cypher in [CALL, SCALAR] {
        let (column, value) = if cypher == CALL { ("n", 1) } else { ("v", 7) };
        let what = |entry: &str| format!("{entry}: {cypher}");
        let rows = session
            .query(cypher)
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("query")))?;
        assert_first(&rows, column, value, &what("query"));
        let rows = session
            .run(cypher)
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("run")))?;
        assert_first(&rows, column, value, &what("run"));
        let rows = session
            .query_with(cypher)
            .fetch_all()
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("query_with.fetch_all")))?;
        assert_first(&rows, column, value, &what("query_with.fetch_all"));
        let row = session
            .query_with(cypher)
            .fetch_one()
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("query_with.fetch_one")))?
            .expect("one row");
        assert_eq!(row.value(column), Some(&Value::Int(value)));
        let mut cursor = session
            .query_with(cypher)
            .cursor()
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("query_with.cursor")))?;
        let batch = cursor
            .next_batch()
            .await
            .expect("one batch")
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("query_with.cursor")))?;
        assert_eq!(batch[0].value(column), Some(&Value::Int(value)));
        let (rows, _) = session
            .query_with(cypher)
            .profile()
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("query_with.profile")))?;
        assert_first(&rows, column, value, &what("query_with.profile"));
        session
            .query_with(cypher)
            .explain()
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("query_with.explain")))?;
    }
    // query, run, fetch_all, fetch_one, cursor, profile.
    assert_eq!(calls.load(Ordering::SeqCst), 6);
    Ok(())
}

#[tokio::test]
async fn transaction_statements_see_session_plugins() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let calls = register(&session)?;

    for cypher in [CALL, SCALAR] {
        let (column, value) = if cypher == CALL { ("n", 1) } else { ("v", 7) };
        let what = |entry: &str| format!("tx.{entry}: {cypher}");
        let tx = session.tx().await?;
        let rows = tx
            .query(cypher)
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("query")))?;
        assert_first(&rows, column, value, &what("query"));
        let rows = tx
            .query_with(cypher)
            .fetch_all()
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("query_with.fetch_all")))?;
        assert_first(&rows, column, value, &what("query_with.fetch_all"));
        let mut cursor = tx
            .query_with(cypher)
            .cursor()
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("query_with.cursor")))?;
        let batch = cursor
            .next_batch()
            .await
            .expect("one batch")
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("query_with.cursor")))?;
        assert_eq!(batch[0].value(column), Some(&Value::Int(value)));
        let (rows, _) = tx
            .query_with(cypher)
            .profile()
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("query_with.profile")))?;
        assert_first(&rows, column, value, &what("query_with.profile"));
        tx.execute(cypher)
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("execute")))?;
        tx.execute_with(cypher)
            .run()
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("execute_with.run")))?;
        tx.execute_with(cypher)
            .profile()
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("execute_with.profile")))?;
        let prepared = tx
            .prepare(cypher)
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("prepare")))?;
        let rows = prepared
            .execute(&[])
            .await
            .map_err(|e| anyhow::anyhow!("{}: {e}", what("prepare.execute")))?;
        assert_first(&rows, column, value, &what("prepare.execute"));
        tx.rollback();
    }
    // query, fetch_all, cursor, profile, execute, execute_with (run, profile),
    // prepared.
    assert_eq!(calls.load(Ordering::SeqCst), 8);

    // A write run by `session.run` goes through a transaction too.
    session.run("CREATE (:T {v: sess.seven()})").await?;
    let rows = session.query("MATCH (t:T) RETURN t.v AS v").await?;
    assert_first(&rows, "v", 7, "session.run write path");
    Ok(())
}

#[tokio::test]
async fn transaction_locy_sees_session_plugins() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let calls = register(&session)?;

    let tx = session.tx().await?;
    tx.locy(CALL)
        .await
        .map_err(|e| anyhow::anyhow!("tx.locy: {e}"))?;
    tx.locy_with(CALL)
        .run()
        .await
        .map_err(|e| anyhow::anyhow!("tx.locy_with.run: {e}"))?;
    tx.locy_with(CALL)
        .profile()
        .await
        .map_err(|e| anyhow::anyhow!("tx.locy_with.profile: {e}"))?;
    let prepared = tx
        .prepare_locy(CALL)
        .await
        .map_err(|e| anyhow::anyhow!("tx.prepare_locy: {e}"))?;
    prepared
        .execute(&[])
        .await
        .map_err(|e| anyhow::anyhow!("tx.prepare_locy.execute: {e}"))?;
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    tx.rollback();

    // Another session's transaction does not see them.
    let other = db.session();
    let tx = other.tx().await?;
    let err = tx
        .query(CALL)
        .await
        .expect_err("another session's procedure must stay unknown");
    assert!(text(&err).contains("sess.count"), "{}", text(&err));
    Ok(())
}

/// `sess.MYSUM`: the built-in monotone `MSUM`, registered on a session under a
/// name of its own.
fn register_locy_aggregate(session: &Session) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::LocyAggregate]);
    let mut r = PluginRegistrar::new(PluginId::new("sess"), &caps, session.plugin_registry());
    r.locy_aggregate(
        QName::new("sess", "MYSUM"),
        Arc::new(uni_plugin_builtin::locy_aggregates::MSumAgg),
    )?;
    r.commit_to_registry()?;
    Ok(())
}

/// A recursive cost rollup folding with the session's aggregate.
const ROLLUP: &str = r#"
CREATE RULE assembly AS
  MATCH (p:P)-[:HAS]->(:P)
  YIELD KEY p
CREATE RULE roll AS
  MATCH (p:P)
  WHERE p IS NOT assembly
  YIELD KEY p, p.cost AS cost
CREATE RULE roll AS
  MATCH (p:P)-[e:HAS]->(c:P)
  WHERE c IS roll
  FOLD cost = sess.MYSUM(cost * e.q)
  YIELD KEY p, cost
QUERY roll RETURN p.sku AS sku, cost
"#;

#[tokio::test]
async fn every_locy_compile_path_sees_a_session_locy_aggregate() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    register_locy_aggregate(&session)?;
    let tx = session.tx().await?;
    tx.execute("CREATE (a:P {sku: 'a', cost: 0.0})-[:HAS {q: 2.0}]->(:P {sku: 'b', cost: 3.0})")
        .await?;
    tx.commit().await?;

    // The control: the session's compile entry point accepts it.
    session
        .compile_locy(ROLLUP)
        .map_err(|e| anyhow::anyhow!("control, session.compile_locy: {e}"))?;
    session
        .locy_with(ROLLUP)
        .explain()
        .map_err(|e| anyhow::anyhow!("session.locy_with.explain: {e}"))?;
    session
        .locy(ROLLUP)
        .await
        .map_err(|e| anyhow::anyhow!("session.locy: {e}"))?;
    session
        .locy_with(ROLLUP)
        .profile()
        .await
        .map_err(|e| anyhow::anyhow!("session.locy_with.profile: {e}"))?;
    session
        .prepare_locy(ROLLUP)
        .await
        .map_err(|e| anyhow::anyhow!("session.prepare_locy: {e}"))?
        .execute(&[])
        .await
        .map_err(|e| anyhow::anyhow!("session.prepare_locy.execute: {e}"))?;
    let tx = session.tx().await?;
    tx.locy(ROLLUP)
        .await
        .map_err(|e| anyhow::anyhow!("tx.locy: {e}"))?;
    tx.locy_with(ROLLUP)
        .profile()
        .await
        .map_err(|e| anyhow::anyhow!("tx.locy_with.profile: {e}"))?;
    tx.prepare_locy(ROLLUP)
        .await
        .map_err(|e| anyhow::anyhow!("tx.prepare_locy: {e}"))?
        .execute(&[])
        .await
        .map_err(|e| anyhow::anyhow!("tx.prepare_locy.execute: {e}"))?;
    tx.rollback();

    // Rule registration compiles against the same registries.
    session
        .rules()
        .register(ROLLUP.trim_end_matches("QUERY roll RETURN p.sku AS sku, cost\n"))
        .await
        .map_err(|e| anyhow::anyhow!("session.rules().register: {e}"))?;

    // Another session does not see the aggregate.
    let other = db.session();
    let err = other
        .compile_locy(ROLLUP)
        .expect_err("another session's aggregate must stay unknown");
    assert!(text(&err).contains("MYSUM"), "{}", text(&err));
    Ok(())
}

/// The row-at-a-time evaluators (a `CREATE` property value, a Locy `QUERY`
/// filter) resolve plugin scalars too: they consulted the legacy custom
/// function registry alone, so a plugin function the same session could
/// `RETURN` was "not implemented" there, instance-registered or not.
#[tokio::test]
async fn row_at_a_time_evaluators_see_session_scalars() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    register(&session)?;

    let tx = session.tx().await?;
    tx.execute("CREATE (:T {v: sess.seven()})")
        .await
        .map_err(|e| anyhow::anyhow!("CREATE property value: {e}"))?;
    tx.execute("MATCH (t:T) SET t.w = sess.seven() + 1")
        .await
        .map_err(|e| anyhow::anyhow!("SET property value: {e}"))?;
    tx.commit().await?;
    let rows = session
        .query("MATCH (t:T) RETURN t.v AS v, t.w AS w")
        .await?;
    assert_first(&rows, "v", 7, "CREATE property value");
    assert_first(&rows, "w", 8, "SET property value");

    let result = session
        .locy(
            "CREATE RULE r AS MATCH (t:T) YIELD KEY t, t.v AS v\n\
             QUERY r WHERE v = sess.seven() RETURN v",
        )
        .await
        .map_err(|e| anyhow::anyhow!("Locy QUERY filter: {e}"))?;
    let rows = result
        .command_results()
        .iter()
        .find_map(|c| match c {
            uni_locy::CommandResult::Query(rows) => Some(rows.clone()),
            _ => None,
        })
        .expect("the QUERY yields rows");
    assert_eq!(rows.len(), 1, "the filter kept the row: {rows:?}");
    Ok(())
}
