// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An unknown function is refused before any row is read, wherever it is
//! called.
//!
//! A `RETURN` or `WHERE` expression is compiled against the statement's
//! registered functions when the plan is built, so a misspelt name is refused
//! even over no rows. A property value of `CREATE`, `MERGE` or `SET` and a
//! standalone `CALL` argument are evaluated a row at a time instead, and their
//! names were looked up only when a row reached them: over an empty input the
//! statement succeeded, and the function was never checked. They are now
//! checked against the same registry (built-ins, plugin scalars of the
//! session and the database, `db.functions()` custom functions) before the
//! statement runs.

// Rust guideline compliant

use std::sync::{Arc, OnceLock};

use anyhow::Result;
use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use datafusion::scalar::ScalarValue;
use uni_db::{Uni, Value};
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::procedure::{
    NamedArgType, ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

use super::text;

/// Statements over an empty input whose only defect is an unknown function
/// in a row-evaluated position.
const OVER_NO_ROWS: [&str; 7] = [
    "MATCH (n:Nothing) CREATE (:Made {v: nosuch.fn(1)})",
    "MATCH (n:Nothing) SET n.v = nosuch.fn(1)",
    "MATCH (n:Nothing) SET n += {v: nosuch.fn(1)}",
    "MATCH (n:Nothing) MERGE (:Made {v: nosuch.fn(1)})",
    "MATCH (n:Nothing) MERGE (m:Made {k: 1}) ON CREATE SET m.v = nosuch.fn(1)",
    "MATCH (n:Nothing) FOREACH (x IN [1] | CREATE (:Made {v: nosuch.fn(x)}))",
    "UNWIND [] AS x CREATE (:Made {v: nosuch.fn(x)})",
];

#[tokio::test]
async fn an_unknown_function_in_a_row_evaluated_value_is_refused_over_no_rows() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    for cypher in OVER_NO_ROWS {
        let tx = session.tx().await?;
        let err = tx
            .execute(cypher)
            .await
            .expect_err("an unknown function must be refused, rows or none");
        let message = text(&err);
        assert!(
            message.contains("Unknown function 'nosuch.fn'"),
            "{cypher}: {message}"
        );
        tx.rollback();
    }
    Ok(())
}

/// A standalone `CALL` argument is checked as a whole before the call: a
/// branch no row evaluates is checked too, as it is in `RETURN`. The
/// vectorized procedure path (`uni.schema.labelInfo`) and the row path (a
/// plugin procedure) are both covered.
#[tokio::test]
async fn an_unknown_function_in_a_standalone_call_argument_is_refused_before_the_call() -> Result<()>
{
    let db = Uni::in_memory().build().await?;
    register_echo(db.plugin_registry())?;
    let session = db.session();
    for cypher in [
        "CALL uni.schema.labelInfo(nosuch.fn('x')) YIELD property RETURN property",
        "CALL ok.echo(CASE WHEN false THEN nosuch.fn(1) ELSE 1 END) YIELD n RETURN n",
        "RETURN CASE WHEN false THEN nosuch.fn(1) ELSE 1 END AS n",
    ] {
        let err = session
            .query(cypher)
            .await
            .expect_err("an unknown function must be refused, evaluated or not");
        let message = text(&err);
        assert!(
            message.contains("Unknown function 'nosuch.fn'"),
            "{cypher}: {message}"
        );
    }
    // A row-evaluated property value too.
    let tx = session.tx().await?;
    let err = tx
        .execute("CREATE (:Made {v: CASE WHEN false THEN nosuch.fn(1) ELSE 1 END})")
        .await
        .expect_err("an unknown function in an unevaluated branch must be refused");
    assert!(
        text(&err).contains("Unknown function 'nosuch.fn'"),
        "{}",
        text(&err)
    );
    tx.rollback();
    Ok(())
}

/// `ok.echo(v)`: yields its integer argument back as `n`.
struct Echo {
    signature: ProcedureSignature,
}

impl ProcedurePlugin for Echo {
    fn signature(&self) -> &ProcedureSignature {
        &self.signature
    }

    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        let v = match args.first() {
            Some(ColumnarValue::Scalar(ScalarValue::Int64(v))) => *v,
            other => return Err(FnError::new(0x600, format!("echo: got {other:?}"))),
        };
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let arr = Arc::new(Int64Array::from(vec![v])) as Arc<dyn Array>;
        let batch = RecordBatch::try_new(schema, vec![arr])
            .map_err(|e| FnError::new(0x600, format!("echo: {e}")))?;
        Ok(batch_into_stream(batch))
    }
}

fn register_echo(registry: &Arc<uni_plugin::PluginRegistry>) -> Result<()> {
    let signature = || ProcedureSignature {
        args: vec![NamedArgType {
            name: "v".into(),
            names: uni_plugin::traits::procedure::ArgNames::Nothing,
            ty: ArgType::Primitive(DataType::Int64),
            default: None,
            doc: "The value to yield.".to_owned(),
        }],
        yields: vec![Field::new("n", DataType::Int64, true)],
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        mode: ProcedureMode::Read,
        side_effects: uni_plugin::SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Yields its argument.".to_owned(),
    };
    let caps = CapabilitySet::from_iter_of([Capability::Procedure]);
    let mut r = PluginRegistrar::new(PluginId::new("ok"), &caps, registry);
    r.procedure(
        QName::new("ok", "echo"),
        signature(),
        Arc::new(Echo {
            signature: signature(),
        }),
    )?;
    r.commit_to_registry()?;
    Ok(())
}

/// `ok.one(x)`: returns 1.
struct One;

impl ScalarPluginFn for One {
    fn signature(&self) -> &FnSignature {
        static SIG: OnceLock<FnSignature> = OnceLock::new();
        SIG.get_or_init(|| FnSignature {
            args: vec![ArgType::Primitive(DataType::Int64)],
            returns: ArgType::Primitive(DataType::Int64),
            volatility: Volatility::Immutable,
            null_handling: NullHandling::PropagateNulls,
        })
    }

    fn invoke(&self, _args: &[ColumnarValue], _rows: usize) -> Result<ColumnarValue, FnError> {
        Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(1))))
    }
}

fn register_one(registry: &Arc<uni_plugin::PluginRegistry>, ns: &str) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let mut r = PluginRegistrar::new(PluginId::new(ns), &caps, registry);
    r.scalar_fn(
        QName::new(ns, "one"),
        One.signature().clone(),
        Arc::new(One),
    )?;
    r.commit_to_registry()?;
    Ok(())
}

/// The check refuses only what nothing registers: a built-in, a plugin scalar
/// of the database or of the session, and a `db.functions()` custom function
/// all pass, over no rows and over rows.
#[tokio::test]
async fn registered_functions_in_row_evaluated_values_are_accepted() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.functions()
        .register("tripled", |args| match args.first() {
            Some(Value::Int(n)) => Ok(Value::Int(n * 3)),
            _ => Ok(Value::Null),
        })?;
    register_one(db.plugin_registry(), "inst")?;
    let session = db.session();
    register_one(session.plugin_registry(), "sess")?;

    let tx = session.tx().await?;
    for f in ["abs(-1)", "inst.one(1)", "sess.one(1)", "tripled(1)"] {
        tx.execute(&format!("MATCH (n:Nothing) CREATE (:Made {{v: {f}}})"))
            .await
            .map_err(|e| anyhow::anyhow!("{f} over no rows: {}", text(&e)))?;
        tx.execute(&format!("CREATE (:Made {{f: '{f}', v: {f}}})"))
            .await
            .map_err(|e| anyhow::anyhow!("{f}: {}", text(&e)))?;
    }
    tx.commit().await?;
    let rows = session
        .query("MATCH (m:Made) RETURN m.f AS f, m.v AS v ORDER BY f")
        .await?;
    let got: Vec<(String, i64)> = rows
        .rows()
        .iter()
        .map(|r| Ok((r.get::<String>("f")?, r.get::<i64>("v")?)))
        .collect::<Result<_>>()?;
    assert_eq!(
        got,
        vec![
            ("abs(-1)".to_owned(), 1),
            ("inst.one(1)".to_owned(), 1),
            ("sess.one(1)".to_owned(), 1),
            ("tripled(1)".to_owned(), 3),
        ]
    );
    let value = session
        .query("CALL uni.schema.labelInfo(toUpper('made')) YIELD property RETURN count(*) AS c")
        .await;
    assert!(value.is_ok(), "{:?}", value.err().map(|e| text(&e)));
    Ok(())
}
