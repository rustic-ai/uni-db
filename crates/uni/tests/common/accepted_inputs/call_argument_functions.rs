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
            ty: ArgType::Primitive(DataType::Int64),
            default: None,
            doc: "The value to yield.".to_owned(),
        }],
        yields: vec![Field::new("n", DataType::Int64, true)],
        mode: ProcedureMode::Read,
        side_effects: uni_plugin::SideEffects::ReadOnly,
        retry_contract: None,
        batch_input: None,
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
