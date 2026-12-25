// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A `CALL` argument may call any function a `RETURN` may: a plugin scalar
//! registered on the instance or on the session, as well as a built-in.
//!
//! The procedure-argument evaluator admitted built-in functions only, so a
//! plugin scalar there failed with "Unsupported expression type for procedure
//! argument" while `RETURN` of the same call worked; an unknown function failed
//! the same way instead of being named.

// Rust guideline compliant

use std::sync::{Arc, OnceLock};

use anyhow::Result;
use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use datafusion::scalar::ScalarValue;
use uni_db::{Session, Uni, Value};
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::procedure::{
    NamedArgType, ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

use super::text;

/// `arg.echo(v)`: yields `v` back as `n`.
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

fn echo_signature() -> ProcedureSignature {
    ProcedureSignature {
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
    }
}

/// A scalar returning `value` for any one integer argument.
struct Constant(i64);

impl ScalarPluginFn for Constant {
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
        Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(self.0))))
    }
}

/// `inst.label(x)`: returns the label name `Doc` for any one integer.
struct LabelName;

impl ScalarPluginFn for LabelName {
    fn signature(&self) -> &FnSignature {
        static SIG: OnceLock<FnSignature> = OnceLock::new();
        SIG.get_or_init(|| FnSignature {
            args: vec![ArgType::Primitive(DataType::Int64)],
            returns: ArgType::Primitive(DataType::Utf8),
            volatility: Volatility::Immutable,
            null_handling: NullHandling::PropagateNulls,
        })
    }

    fn invoke(&self, _args: &[ColumnarValue], _rows: usize) -> Result<ColumnarValue, FnError> {
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
            "Doc".to_owned(),
        ))))
    }
}

/// Register the procedure `arg.echo` into `registry`.
fn register_echo(registry: &Arc<uni_plugin::PluginRegistry>) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::Procedure]);
    let mut r = PluginRegistrar::new(PluginId::new("arg"), &caps, registry);
    r.procedure(
        QName::new("arg", "echo"),
        echo_signature(),
        Arc::new(Echo {
            signature: echo_signature(),
        }),
    )?;
    r.commit_to_registry()?;
    Ok(())
}

/// Register the scalar `ns.local`, returning `value`, into `registry`.
fn register_scalar(
    registry: &Arc<uni_plugin::PluginRegistry>,
    ns: &str,
    local: &str,
    value: i64,
) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let mut r = PluginRegistrar::new(PluginId::new(ns), &caps, registry);
    let constant = Constant(value);
    r.scalar_fn(
        QName::new(ns, local),
        constant.signature().clone(),
        Arc::new(constant),
    )?;
    r.commit_to_registry()?;
    Ok(())
}

/// The single `n` that `query` yields.
async fn single(session: &Session, query: &str) -> Result<Value> {
    let rows = session.query(query).await?;
    rows.rows()
        .first()
        .and_then(|r| r.value("n").cloned())
        .ok_or_else(|| anyhow::anyhow!("{query}: no row"))
}

#[tokio::test]
async fn call_arguments_evaluate_plugin_scalars() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    register_echo(db.plugin_registry())?;
    register_scalar(db.plugin_registry(), "inst", "five", 5)?;
    let session = db.session();
    register_scalar(session.plugin_registry(), "sess", "nine", 9)?;

    assert_eq!(
        single(&session, "CALL arg.echo(inst.five(1)) YIELD n RETURN n").await?,
        Value::Int(5),
        "an instance plugin scalar in a CALL argument"
    );
    assert_eq!(
        single(&session, "CALL arg.echo(sess.nine(1) + 1) YIELD n RETURN n").await?,
        Value::Int(10),
        "a session plugin scalar inside a CALL argument expression"
    );
    assert_eq!(
        single(&session, "CALL arg.echo(abs(-3)) YIELD n RETURN n").await?,
        Value::Int(3),
        "a built-in function in a CALL argument"
    );
    let other = db.session();
    let err = other
        .query("CALL arg.echo(sess.nine(1)) YIELD n RETURN n")
        .await
        .expect_err("another session does not see the session scalar");
    let msg = text(&err);
    assert!(msg.contains("Unknown function 'sess.nine'"), "{msg}");
    Ok(())
}

#[tokio::test]
async fn an_unknown_function_in_a_call_argument_is_named() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    register_echo(db.plugin_registry())?;
    let err = db
        .session()
        .query("CALL arg.echo(nosuch.fn(1)) YIELD n RETURN n")
        .await
        .expect_err("an unknown function must be refused");
    let msg = text(&err);
    assert!(msg.contains("Unknown function 'nosuch.fn'"), "{msg}");
    Ok(())
}

/// The built-in procedures that run on the vectorized engine evaluate their
/// standalone arguments with a separate constant evaluator: it admitted
/// built-in functions only, so a plugin scalar there failed with "Unsupported
/// expression type for procedure argument" and an unknown function was not
/// named.
#[tokio::test]
async fn vectorized_procedure_arguments_evaluate_plugin_scalars() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Doc")
        .property("title", uni_db::DataType::String)
        .done()
        .apply()
        .await?;
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let mut r = PluginRegistrar::new(PluginId::new("inst"), &caps, db.plugin_registry());
    r.scalar_fn(
        QName::new("inst", "label"),
        LabelName.signature().clone(),
        Arc::new(LabelName),
    )?;
    r.commit_to_registry()?;
    let session = db.session();

    let rows = session
        .query("CALL uni.schema.labelInfo(inst.label(1)) YIELD property RETURN property")
        .await?;
    let got: Vec<_> = rows
        .rows()
        .iter()
        .filter_map(|r| r.value("property").cloned())
        .collect();
    assert!(
        got.contains(&Value::String("title".to_owned())),
        "labelInfo of the label the plugin scalar names: {got:?}"
    );

    // A custom function registered with `db.functions()` resolves there too.
    db.functions()
        .register("docLabel", |_args| Ok(Value::String("Doc".to_owned())))?;
    let rows = session
        .query("CALL uni.schema.labelInfo(docLabel(1)) YIELD property RETURN property")
        .await?;
    assert!(
        rows.rows()
            .iter()
            .any(|r| r.value("property") == Some(&Value::String("title".to_owned()))),
        "labelInfo of the label the custom function names"
    );

    let err = session
        .query("CALL uni.schema.labelInfo(nosuch.fn(1)) YIELD property RETURN property")
        .await
        .expect_err("an unknown function must be refused");
    let msg = text(&err);
    assert!(msg.contains("Unknown function 'nosuch.fn'"), "{msg}");
    Ok(())
}

/// A `CALL` argument is any expression a `RETURN` accepts, whichever engine
/// evaluates it. The built-in procedures that run on the vectorized engine
/// evaluated their standalone arguments with a constant evaluator that
/// admitted literals, parameters, lists, maps, operators and functions only:
/// `CALL uni.schema.labelInfo(CASE … END) YIELD …` failed with "Unsupported
/// expression type for procedure argument: Case" while `RETURN CASE … END`
/// answered.
#[tokio::test]
async fn vectorized_procedure_arguments_accept_every_expression() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Doc")
        .property("title", uni_db::DataType::String)
        .done()
        .apply()
        .await?;
    let session = db.session();
    for arg in [
        "CASE WHEN true THEN 'Doc' ELSE 'None' END",
        "CASE 1 WHEN 1 THEN 'Doc' END",
        "CASE WHEN $p IS NULL THEN 'Doc' END",
        "reduce(s = '', c IN ['D', 'o', 'c'] | s + c)",
        "head([x IN ['Doc', 'Other'] WHERE x STARTS WITH 'D'])",
        "CASE WHEN any(x IN [1, 2] WHERE x > 1) THEN 'Doc' END",
        "CASE WHEN 'Doc' IN ['Doc'] THEN 'Doc' END",
    ] {
        // The same expression in `RETURN` answers (the control).
        let control = format!("RETURN {arg} AS v");
        session
            .query_with(&control)
            .param("p", Value::Null)
            .fetch_all()
            .await
            .map_err(|e| anyhow::anyhow!("{control}: {}", text(&e)))?;
        let q = format!("CALL uni.schema.labelInfo({arg}) YIELD property RETURN property");
        let rows = session
            .query_with(&q)
            .param("p", Value::Null)
            .fetch_all()
            .await
            .map_err(|e| anyhow::anyhow!("{q}: {}", text(&e)))?;
        assert!(
            rows.rows()
                .iter()
                .any(|r| r.value("property") == Some(&Value::String("title".to_owned()))),
            "{q}"
        );
    }
    Ok(())
}

/// The same for a plugin procedure, on the standalone, the row-evaluated and
/// the in-query path. The vectorized engine's standalone-argument evaluator
/// admitted literals, parameters, lists, maps, operators and functions only,
/// so `CALL p(CASE … END) YIELD …` failed with "Unsupported expression type
/// for procedure argument: Case" while `CALL p(CASE … END)` (the row
/// evaluator) and `RETURN CASE … END` answered.
#[tokio::test]
async fn call_arguments_accept_every_expression_on_every_path() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    register_echo(db.plugin_registry())?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:Doc {title: 'a'})").await?;
    tx.commit().await?;
    for (arg, want) in [
        ("CASE WHEN true THEN 4 ELSE 0 END", 4),
        ("CASE 2 WHEN 1 THEN 0 WHEN 2 THEN 7 END", 7),
        ("CASE WHEN $p IS NULL THEN 1 ELSE 2 END", 1),
        ("size([x IN [1, 2, 3] WHERE x > 1 | x * 2])", 2),
        ("reduce(s = 0, x IN [1, 2, 3] | s + x)", 6),
        ("CASE WHEN 2 IN [1, 2] THEN 3 END", 3),
        ("coalesce(null, 5)", 5),
        ("[1, 2, 9][2]", 9),
        ("CASE WHEN 'ab' STARTS WITH 'a' THEN 8 END", 8),
    ] {
        let params = [("p", Value::Null)];
        for q in [
            format!("CALL arg.echo({arg}) YIELD n RETURN n"),
            format!("CALL arg.echo({arg})"),
            format!("MATCH (d:Doc) CALL arg.echo({arg}) YIELD n RETURN n"),
            format!("WITH 1 AS one CALL arg.echo({arg}) YIELD n RETURN n"),
        ] {
            let mut builder = session.query_with(&q);
            for (k, v) in &params {
                builder = builder.param(*k, v.clone());
            }
            let rows = builder
                .fetch_all()
                .await
                .map_err(|e| anyhow::anyhow!("{q}: {}", text(&e)))?;
            assert_eq!(
                rows.rows().first().and_then(|r| r.value("n").cloned()),
                Some(Value::Int(want)),
                "{q}"
            );
        }
    }
    Ok(())
}
