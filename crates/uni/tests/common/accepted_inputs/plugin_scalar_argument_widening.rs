// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A plugin scalar receives each argument in the Arrow type it declares.
//!
//! The adapter converted only one shape: a `LargeBinary` (schemaless) value
//! into a declared `Int64` / `Float64`. A natively typed column of another
//! width reached the function unconverted, so a function declaring `Int64`
//! that was called with an `Int32` property, a `UInt8` trigger column or an
//! `Int64` literal where it declares `Float64` failed its own downcast; in an
//! after-commit trigger predicate that failure was logged and the trigger
//! simply never fired.
//!
//! Now every value the declared type represents exactly is converted to it,
//! in every context that calls a plugin scalar (queries, trigger predicates,
//! procedure arguments, Locy rules). A value it cannot represent is a
//! `TypeError: InvalidArgumentValue`, and an argument whose type can never be
//! converted is refused when the expression is planned.

// Rust guideline compliant

use std::sync::{Arc, OnceLock};

use anyhow::Result;
use arrow_array::{Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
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

/// An identity scalar over one argument of type `ty`, which it downcasts
/// strictly: any other Arrow type is a failure of the function itself.
struct Identity {
    signature: FnSignature,
}

impl Identity {
    fn new(ty: DataType) -> Self {
        Self {
            signature: FnSignature {
                args: vec![ArgType::Primitive(ty.clone())],
                returns: ArgType::Primitive(ty),
                volatility: Volatility::Immutable,
                null_handling: NullHandling::PropagateNulls,
            },
        }
    }
}

/// Fail unless `arr` is exactly `A`.
fn strict<A: Array + 'static>(arr: &Arc<dyn Array>, want: &DataType) -> Result<(), FnError> {
    if arr.as_any().downcast_ref::<A>().is_some() {
        Ok(())
    } else {
        Err(FnError::new(
            0x600,
            format!("expected {want}, got {}", arr.data_type()),
        ))
    }
}

impl ScalarPluginFn for Identity {
    fn signature(&self) -> &FnSignature {
        &self.signature
    }

    fn invoke(&self, args: &[ColumnarValue], rows: usize) -> Result<ColumnarValue, FnError> {
        let arr = args[0]
            .clone()
            .into_array(rows)
            .map_err(|e| FnError::new(0x600, e.to_string()))?;
        let ArgType::Primitive(want) = &self.signature.args[0] else {
            unreachable!("Identity declares a primitive");
        };
        match want {
            DataType::Int64 => strict::<Int64Array>(&arr, want)?,
            DataType::Int32 => strict::<Int32Array>(&arr, want)?,
            DataType::Float64 => strict::<Float64Array>(&arr, want)?,
            DataType::Utf8 => strict::<StringArray>(&arr, want)?,
            other => unreachable!("no Identity over {other}"),
        }
        Ok(ColumnarValue::Array(arr))
    }
}

/// Register `w.i64`, `w.i32`, `w.f64` and `w.str` into `registry`.
fn register_widths(registry: &Arc<uni_plugin::PluginRegistry>) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let mut r = PluginRegistrar::new(PluginId::new("w"), &caps, registry);
    for (local, ty) in [
        ("i64", DataType::Int64),
        ("i32", DataType::Int32),
        ("f64", DataType::Float64),
        ("str", DataType::Utf8),
    ] {
        let f = Identity::new(ty);
        r.scalar_fn(QName::new("w", local), f.signature().clone(), Arc::new(f))?;
    }
    r.commit_to_registry()?;
    Ok(())
}

/// A database with the `w.*` scalars and one `:W` node carrying every
/// numeric property width the schema offers.
async fn db_with_widths() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    register_widths(db.plugin_registry())?;
    db.schema()
        .label("W")
        .property("i32", uni_db::DataType::Int32)
        .property("i64", uni_db::DataType::Int64)
        .property("f32", uni_db::DataType::Float32)
        .property("f64", uni_db::DataType::Float64)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:W {i32: 7, i64: 9, f32: 1.5, f64: 2.5})")
        .await?;
    tx.commit().await?;
    Ok(db)
}

/// The single value `v` that `query` returns.
async fn single(session: &Session, query: &str) -> Result<Value> {
    let rows = session
        .query(query)
        .await
        .map_err(|e| anyhow::anyhow!("{query}: {}", text(&e)))?;
    rows.rows()
        .first()
        .and_then(|r| r.value("v").cloned())
        .ok_or_else(|| anyhow::anyhow!("{query}: no row"))
}

/// Every exactly-representable argument reaches the scalar in its declared
/// type, read from L0 and again after a flush.
#[tokio::test]
async fn query_arguments_widen_to_the_declared_type() -> Result<()> {
    let db = db_with_widths().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        let s = db.session();
        let cases: [(&str, Value); 9] = [
            ("MATCH (n:W) RETURN w.i64(n.i32) AS v", Value::Int(7)),
            ("MATCH (n:W) RETURN w.f64(n.i32) AS v", Value::Float(7.0)),
            ("MATCH (n:W) RETURN w.f64(n.i64) AS v", Value::Float(9.0)),
            ("MATCH (n:W) RETURN w.f64(n.f32) AS v", Value::Float(1.5)),
            ("MATCH (n:W) RETURN w.i32(n.i64) AS v", Value::Int(9)),
            ("RETURN w.f64(3) AS v", Value::Float(3.0)),
            ("RETURN w.i32(5) AS v", Value::Int(5)),
            ("RETURN w.i64(4.0) AS v", Value::Int(4)),
            ("RETURN w.i64(w.i32(6)) AS v", Value::Int(6)),
        ];
        for (q, want) in cases {
            assert_eq!(single(&s, q).await?, want, "{q} (flushed: {flushed})");
        }
    }
    Ok(())
}

/// A value the declared type cannot hold exactly is a `TypeError`, never a
/// truncated value or a NULL.
#[tokio::test]
async fn an_unrepresentable_argument_value_is_a_type_error() -> Result<()> {
    let db = db_with_widths().await?;
    let s = db.session();
    for (q, needle) in [
        ("RETURN w.i64(2.5) AS v", "2.5"),
        ("MATCH (n:W) RETURN w.i64(n.f64) AS v", "2.5"),
        ("RETURN w.i32(3000000000) AS v", "3000000000"),
        ("RETURN w.f64(9007199254740993) AS v", "9007199254740993"),
    ] {
        let err = s.query(q).await.expect_err(q);
        let msg = text(&err);
        assert!(
            matches!(err, uni_db::UniError::Type { .. }),
            "{q}: expected a type error, got {msg}"
        );
        assert!(
            msg.contains("InvalidArgumentValue") && msg.contains(needle),
            "{q}: {msg}"
        );
    }
    Ok(())
}

/// An argument whose type never converts to the declared one is refused at
/// planning, naming the function and both types, even over no rows.
#[tokio::test]
async fn an_inconvertible_argument_type_is_refused_at_planning() -> Result<()> {
    let db = db_with_widths().await?;
    let s = db.session();
    for q in [
        "RETURN w.str(1) AS v",
        "RETURN w.i64('x') AS v",
        "MATCH (n:W) WHERE n.i64 > 100 RETURN w.i64(true) AS v",
    ] {
        let msg = text(&s.query(q).await.expect_err(q));
        assert!(
            msg.contains("InvalidArgumentType") && msg.contains("argument 1"),
            "{q}: {msg}"
        );
    }
    Ok(())
}

/// `w.echo(v)`: a procedure yielding its `Float64` argument back as `v`.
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
            Some(ColumnarValue::Scalar(ScalarValue::Float64(v))) => *v,
            other => return Err(FnError::new(0x600, format!("echo: got {other:?}"))),
        };
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("v", DataType::Float64, true)]));
        let arr = Arc::new(Float64Array::from(vec![v])) as Arc<dyn Array>;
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
            ty: ArgType::Primitive(DataType::Float64),
            default: None,
            doc: "The value to yield.".to_owned(),
        }],
        yields: vec![Field::new("v", DataType::Float64, true)],
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        mode: ProcedureMode::Read,
        side_effects: uni_plugin::SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Yields its argument.".to_owned(),
    }
}

/// A plugin scalar inside a procedure argument widens its own argument, on
/// the standalone (row-evaluated) path and the in-query (projected) path.
#[tokio::test]
async fn procedure_argument_scalars_widen_to_the_declared_type() -> Result<()> {
    let db = db_with_widths().await?;
    let caps = CapabilitySet::from_iter_of([Capability::Procedure]);
    let mut r = PluginRegistrar::new(PluginId::new("wp"), &caps, db.plugin_registry());
    r.procedure(
        QName::new("wp", "echo"),
        echo_signature(),
        Arc::new(Echo {
            signature: echo_signature(),
        }),
    )?;
    r.commit_to_registry()?;
    let s = db.session();
    assert_eq!(
        single(&s, "CALL wp.echo(w.f64(2)) YIELD v RETURN v").await?,
        Value::Float(2.0),
        "standalone CALL"
    );
    assert_eq!(
        single(
            &s,
            "MATCH (n:W) CALL wp.echo(w.f64(n.i32)) YIELD v RETURN v"
        )
        .await?,
        Value::Float(7.0),
        "in-query CALL"
    );
    let msg = text(
        &s.query("CALL wp.echo(w.f64(9007199254740993)) YIELD v RETURN v")
            .await
            .expect_err("an unrepresentable value"),
    );
    assert!(msg.contains("InvalidArgumentValue"), "{msg}");
    Ok(())
}

/// A Locy rule body calling a plugin scalar on an `Int32` property derives
/// the fact, in `WHERE` and in `YIELD`.
#[tokio::test]
async fn locy_rule_scalars_widen_to_the_declared_type() -> Result<()> {
    let db = db_with_widths().await?;
    let program = "CREATE RULE r AS MATCH (n:W) WHERE w.i64(n.i32) = 7 \
                   YIELD KEY n, w.f64(n.i32) AS v\n\
                   QUERY r RETURN v";
    let result = db
        .session()
        .locy(program)
        .await
        .map_err(|e| anyhow::anyhow!("{}", text(&e)))?;
    let rows = result.rows().cloned().unwrap_or_default();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].get("v").cloned(), Some(Value::Float(7.0)));
    Ok(())
}
