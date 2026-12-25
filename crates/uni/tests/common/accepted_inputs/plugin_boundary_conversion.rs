// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Every value crossing into or out of a plugin or user function follows one
//! conversion contract (`uni_plugin::convert`).
//!
//! A value the declared type represents exactly is converted to it; a value it
//! cannot represent is a `TypeError` naming the callee, the position and the
//! value; a type that never converts is refused (at planning when the types
//! are known). The plugin-scalar argument path already followed it. These
//! tests pin the other surfaces: procedure arguments and yields, aggregate,
//! window, Locy predicate and generator arguments and results, plugin scalar
//! results, and the results of functions and aggregates declared from Cypher,
//! whose `int` result truncated a float.

// Rust guideline compliant

use std::sync::Arc;

use anyhow::Result;
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use datafusion::scalar::ScalarValue;
use uni_db::{Session, Uni, Value};
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::aggregate::{AggSignature, AggregatePluginFn, PluginAccumulator};
use uni_plugin::traits::locy::{
    BatchHint, GenSignature, GeneratorOutput, LocyGenerator, LocyPredicate, PredSignature,
};
use uni_plugin::traits::procedure::{
    NamedArgType, ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};
use uni_plugin::traits::window::{WindowFrame, WindowPluginFn, WindowSignature};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

use super::text;

/// Fail unless `arr` is exactly `A`: the strict downcast a plugin does.
fn strict<'a, A: Array + 'static>(arr: &'a ArrayRef, what: &str) -> Result<&'a A, FnError> {
    arr.as_any()
        .downcast_ref::<A>()
        .ok_or_else(|| FnError::new(0x600, format!("{what}: got {}", arr.data_type())))
}

// ---------------------------------------------------------------------------
// Procedures
// ---------------------------------------------------------------------------

/// `bp.take(n :: Int64, x :: Float64)`: yields `n` and `x` back, downcasting
/// each argument strictly; and `out` = a fixed value declared `Int64`.
struct Take {
    signature: ProcedureSignature,
    out: ScalarValue,
}

fn take_signature() -> ProcedureSignature {
    let arg = |name: &str, ty: DataType| NamedArgType {
        name: name.into(),
        names: uni_plugin::traits::procedure::ArgNames::Nothing,
        ty: ArgType::Primitive(ty),
        default: None,
        doc: String::new(),
    };
    ProcedureSignature {
        args: vec![arg("n", DataType::Int64), arg("x", DataType::Float64)],
        yields: vec![
            Field::new("n", DataType::Int64, true),
            Field::new("x", DataType::Float64, true),
            Field::new("out", DataType::Int64, true),
        ],
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        mode: ProcedureMode::Read,
        side_effects: uni_plugin::SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Yields its arguments.".to_owned(),
    }
}

impl ProcedurePlugin for Take {
    fn signature(&self) -> &ProcedureSignature {
        &self.signature
    }

    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        let n = match &args[0] {
            ColumnarValue::Scalar(ScalarValue::Int64(v)) => *v,
            other => return Err(FnError::new(0x600, format!("take n: got {other:?}"))),
        };
        let x = match &args[1] {
            ColumnarValue::Scalar(ScalarValue::Float64(v)) => *v,
            other => return Err(FnError::new(0x600, format!("take x: got {other:?}"))),
        };
        let out = self
            .out
            .to_array_of_size(1)
            .map_err(|e| FnError::new(0x600, e.to_string()))?;
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("x", DataType::Float64, true),
            Field::new("out", out.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![n])),
                Arc::new(Float64Array::from(vec![x])),
                out,
            ],
        )
        .map_err(|e| FnError::new(0x600, e.to_string()))?;
        Ok(batch_into_stream(batch))
    }
}

fn register_take(db: &Uni, local: &str, out: ScalarValue) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::Procedure]);
    let mut r = PluginRegistrar::new(PluginId::new("bp"), &caps, db.plugin_registry());
    r.procedure(
        QName::new("bp", local),
        take_signature(),
        Arc::new(Take {
            signature: take_signature(),
            out,
        }),
    )?;
    r.commit_to_registry()?;
    Ok(())
}

/// The first row of `query`, as `(n, x, out)`.
async fn take_row(s: &Session, query: &str) -> Result<(Value, Value, Value)> {
    let rows = s
        .query(query)
        .await
        .map_err(|e| anyhow::anyhow!("{query}: {}", text(&e)))?;
    let row = rows
        .rows()
        .first()
        .ok_or_else(|| anyhow::anyhow!("{query}: no row"))?;
    let get = |k: &str| row.value(k).cloned().unwrap_or(Value::Null);
    Ok((get("n"), get("x"), get("out")))
}

/// A procedure argument reaches the plugin in its declared type: an integer
/// where a float is declared, an integral float where an integer is, a
/// schemaless property value, on the standalone, the row-evaluated and the
/// in-query path.
#[tokio::test]
async fn procedure_arguments_convert_to_the_declared_type() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    register_take(&db, "take", ScalarValue::Int64(Some(1)))?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:S {i: 4, f: 6.0})").await?;
    tx.commit().await?;
    let s = db.session();
    let want = (Value::Int(4), Value::Float(2.0), Value::Int(1));
    for q in [
        "CALL bp.take(4, 2) YIELD n, x, out RETURN n, x, out",
        "CALL bp.take(4.0, 2) YIELD n, x, out RETURN n, x, out",
        "CALL bp.take(2 + 2, 1 + 1) YIELD n, x, out RETURN n, x, out",
        "MATCH (m:S) CALL bp.take(m.i, 2) YIELD n, x, out RETURN n, x, out",
        "MATCH (m:S) CALL bp.take(m.f - 2.0, 2) YIELD n, x, out RETURN n, x, out",
    ] {
        assert_eq!(take_row(&s, q).await?, want, "{q}");
    }
    // The standalone form without YIELD runs on the row path.
    let rows = s.query("CALL bp.take(4, 2)").await?;
    assert_eq!(rows.rows()[0].value("x").cloned(), Some(Value::Float(2.0)));
    Ok(())
}

/// A procedure argument the declared type cannot hold is a `TypeError` naming
/// the procedure and the argument; an argument of a type that never converts
/// is refused at planning when it is a literal, and as a type error otherwise.
#[tokio::test]
async fn procedure_arguments_that_do_not_convert_are_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    register_take(&db, "take", ScalarValue::Int64(Some(1)))?;
    let s = db.session();
    for (q, needles) in [
        (
            "CALL bp.take(2.5, 1) YIELD n RETURN n",
            &["TypeError: InvalidArgumentValue", "bp.take", "`n`", "2.5"][..],
        ),
        (
            "CALL bp.take(1, 9007199254740993) YIELD n RETURN n",
            &["InvalidArgumentValue", "`x`"][..],
        ),
        (
            "CALL bp.take('4', 1) YIELD n RETURN n",
            &["SyntaxError: InvalidArgumentType", "`n`", "Utf8"][..],
        ),
        (
            "CALL bp.take(1, [1]) YIELD n RETURN n",
            &["SyntaxError: InvalidArgumentType", "`x`"][..],
        ),
        (
            "CALL bp.take(toString(4), 1) YIELD n RETURN n",
            &["TypeError: InvalidArgumentType", "`n`"][..],
        ),
        ("CALL bp.take(2.5, 1)", &["InvalidArgumentValue"][..]),
    ] {
        let msg = text(&s.query(q).await.expect_err(q));
        for needle in needles {
            assert!(msg.contains(needle), "{q}: missing {needle:?} in {msg}");
        }
    }
    Ok(())
}

/// A yield column reaches the query in its declared type: a narrower integer
/// is widened, an integral float converted, a fractional float where an
/// integer is declared is a `TypeError`, never truncated or NULLed.
#[tokio::test]
async fn procedure_yields_convert_to_the_declared_type() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    register_take(&db, "narrow", ScalarValue::Int32(Some(5)))?;
    register_take(&db, "integral", ScalarValue::Float64(Some(5.0)))?;
    register_take(&db, "fraction", ScalarValue::Float64(Some(2.5)))?;
    register_take(&db, "text", ScalarValue::Utf8(Some("5".into())))?;
    let s = db.session();
    for proc in ["narrow", "integral"] {
        for q in [
            format!("CALL bp.{proc}(1, 1.0) YIELD out RETURN out"),
            format!("CALL bp.{proc}(1, 1.0)"),
        ] {
            let rows = s
                .query(&q)
                .await
                .map_err(|e| anyhow::anyhow!("{q}: {}", text(&e)))?;
            assert_eq!(
                rows.rows()[0].value("out").cloned(),
                Some(Value::Int(5)),
                "{q}"
            );
        }
    }
    for (proc, code) in [
        ("fraction", "TypeError: InvalidReturnValue"),
        ("text", "TypeError: InvalidReturnType"),
    ] {
        for q in [
            format!("CALL bp.{proc}(1, 1.0) YIELD out RETURN out"),
            format!("CALL bp.{proc}(1, 1.0)"),
        ] {
            let msg = text(&s.query(&q).await.expect_err(&q));
            assert!(
                msg.contains(code) && msg.contains("output `out`"),
                "{q}: {msg}"
            );
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Scalar results
// ---------------------------------------------------------------------------

/// A scalar declaring `Int64` arguments and result that returns `out`.
struct Fixed {
    signature: FnSignature,
    out: ScalarValue,
}

impl ScalarPluginFn for Fixed {
    fn signature(&self) -> &FnSignature {
        &self.signature
    }

    fn invoke(&self, _args: &[ColumnarValue], _rows: usize) -> Result<ColumnarValue, FnError> {
        Ok(ColumnarValue::Scalar(self.out.clone()))
    }
}

/// A plugin scalar's result reaches the query in its declared type, or the
/// call is a `TypeError`: a fractional float under a declared `Int64` result
/// is not truncated, on the vectorized and the row-evaluated path.
#[tokio::test]
async fn plugin_scalar_results_convert_to_the_declared_type() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let mut r = PluginRegistrar::new(PluginId::new("br"), &caps, db.plugin_registry());
    for (local, out) in [
        ("narrow", ScalarValue::Int32(Some(5))),
        ("integral", ScalarValue::Float64(Some(5.0))),
        ("fraction", ScalarValue::Float64(Some(2.5))),
        ("text", ScalarValue::Utf8(Some("5".into()))),
    ] {
        let f = Fixed {
            signature: FnSignature {
                args: vec![],
                returns: ArgType::Primitive(DataType::Int64),
                volatility: Volatility::Immutable,
                null_handling: NullHandling::UserHandled,
            },
            out,
        };
        r.scalar_fn(QName::new("br", local), f.signature.clone(), Arc::new(f))?;
    }
    r.commit_to_registry()?;
    let s = db.session();
    for local in ["narrow", "integral"] {
        let rows = s.query(&format!("RETURN br.{local}() AS v")).await?;
        assert_eq!(
            rows.rows()[0].value("v").cloned(),
            Some(Value::Int(5)),
            "{local}"
        );
        // Row-evaluated: a CREATE property value.
        let tx = s.tx().await?;
        tx.execute(&format!("CREATE (:R {{k: '{local}', v: br.{local}()}})"))
            .await?;
        tx.commit().await?;
    }
    let rows = s.query("MATCH (r:R) RETURN r.v AS v").await?;
    assert!(
        rows.rows()
            .iter()
            .all(|r| r.value("v") == Some(&Value::Int(5)))
    );
    for (local, code) in [
        ("fraction", "TypeError: InvalidReturnValue"),
        ("text", "TypeError: InvalidReturnType"),
    ] {
        let q = format!("RETURN br.{local}() AS v");
        let msg = text(&s.query(&q).await.expect_err(&q));
        assert!(msg.contains(code) && msg.contains("br."), "{q}: {msg}");
        let tx = s.tx().await?;
        let q = format!("CREATE (:R {{v: br.{local}()}})");
        let msg = text(&tx.execute(&q).await.expect_err(&q));
        assert!(msg.contains(code), "{q}: {msg}");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Types the engine would read as something else
// ---------------------------------------------------------------------------

/// An aggregate, accumulator and window function that all give `out`.
#[derive(Clone, Debug)]
struct Constant {
    agg: AggSignature,
    window: WindowSignature,
    out: ScalarValue,
}

impl AggregatePluginFn for Constant {
    fn signature(&self) -> &AggSignature {
        &self.agg
    }

    fn create_accumulator(&self) -> Box<dyn PluginAccumulator> {
        Box::new(self.clone())
    }
}

impl PluginAccumulator for Constant {
    fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<(), FnError> {
        Ok(())
    }

    fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<(), FnError> {
        Ok(())
    }

    fn state(&self) -> Result<Vec<ScalarValue>, FnError> {
        Ok(vec![ScalarValue::Float64(None)])
    }

    fn evaluate(&self) -> Result<ScalarValue, FnError> {
        Ok(self.out.clone())
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl WindowPluginFn for Constant {
    fn signature(&self) -> &WindowSignature {
        &self.window
    }

    fn evaluate(&self, _partition: &RecordBatch, frame: WindowFrame) -> Result<ArrayRef, FnError> {
        self.out
            .to_array_of_size(frame.end - frame.start)
            .map_err(|e| FnError::new(0x600, e.to_string()))
    }
}

/// A result declared `Binary` is bytes, one declared `UInt64` a number, on
/// every surface.
///
/// The engine's own `Binary` columns hold CRDTs and its `UInt64` columns ids,
/// so the bytes failed to decode and `u64::MAX` read as -1. It is refused.
#[tokio::test]
async fn bytes_and_unsigned_numbers_leave_a_plugin_as_values() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let blob = vec![0xff, 0xfe, 0];
    let cases = [
        (
            "blob",
            ScalarValue::Binary(Some(blob.clone())),
            Value::Bytes(blob),
        ),
        (
            "big",
            ScalarValue::UInt64(Some(i64::MAX as u64)),
            Value::Int(i64::MAX),
        ),
        // Refused: no Cypher integer holds it.
        ("huge", ScalarValue::UInt64(Some(u64::MAX)), Value::Null),
    ];
    let caps = CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::AggregateFn,
        Capability::WindowFn,
        Capability::Procedure,
    ]);
    let mut r = PluginRegistrar::new(PluginId::new("bx"), &caps, db.plugin_registry());
    for (local, out, _) in &cases {
        let returns = ArgType::Primitive(out.data_type());
        let scalar = Fixed {
            signature: FnSignature {
                args: vec![],
                returns: returns.clone(),
                volatility: Volatility::Immutable,
                null_handling: NullHandling::UserHandled,
            },
            out: out.clone(),
        };
        r.scalar_fn(
            QName::new("bx", *local),
            scalar.signature.clone(),
            Arc::new(scalar),
        )?;
        let float = ArgType::Primitive(DataType::Float64);
        let constant = Constant {
            agg: AggSignature {
                args: vec![float.clone()],
                returns: returns.clone(),
                state_fields: vec![Field::new("s", DataType::Float64, true)],
                volatility: Volatility::Immutable,
                supports_partial: true,
                null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
            },
            window: WindowSignature {
                args: vec![float],
                returns,
                volatility: Volatility::Immutable,
            },
            out: out.clone(),
        };
        r.aggregate_fn(
            QName::new("bx", format!("{local}_agg")),
            constant.agg.clone(),
            Arc::new(constant.clone()),
        )?;
        r.window_fn(
            QName::new("bx", format!("{local}_win")),
            constant.window.clone(),
            Arc::new(constant),
        )?;
        let mut signature = take_signature();
        signature.yields[2] = Field::new("out", out.data_type(), true);
        r.procedure(
            QName::new("bx", format!("{local}_proc")),
            signature.clone(),
            Arc::new(Take {
                signature,
                out: out.clone(),
            }),
        )?;
    }
    r.commit_to_registry()?;
    let s = db.session();
    let tx = s.tx().await?;
    tx.execute("CREATE (:A {f: 1.0})").await?;
    // Row-evaluated: a CREATE property value.
    for (local, ..) in cases.iter().filter(|c| !c.2.is_null()) {
        tx.execute(&format!("CREATE (:R {{k: '{local}', v: bx.{local}()}})"))
            .await?;
    }
    tx.commit().await?;

    let mut failures = Vec::new();
    let tx = s.tx().await?;
    let e = tx
        .execute("CREATE (:R {v: bx.huge()})")
        .await
        .expect_err("u64::MAX is no integer");
    assert!(text(&e).contains("InvalidReturnValue"), "{}", text(&e));
    tx.rollback();
    for (local, _, want) in &cases {
        for q in [
            format!("RETURN bx.{local}() AS v"),
            format!("MATCH (n:A) WITH bx.{local}() AS x RETURN x AS v"),
            format!("RETURN [bx.{local}()][0] AS v"),
            format!("MATCH (r:R {{k: '{local}'}}) RETURN r.v AS v"),
            format!("MATCH (n:A) RETURN bx.{local}_agg(n.f) AS v"),
            format!("MATCH (n:A) RETURN bx.{local}_win(n.f) OVER (PARTITION BY n.f) AS v"),
            format!("CALL bx.{local}_proc(1, 1.0) YIELD out AS v"),
            format!("MATCH (n:A) CALL bx.{local}_proc(1, n.f) YIELD out RETURN out AS v"),
        ] {
            if want.is_null() {
                if q.starts_with("MATCH (r:R") {
                    continue;
                }
                let refused = s.query(&q).await.map_err(|e| text(&e));
                if !matches!(&refused, Err(e) if e.contains("TypeError: InvalidReturnValue")
                    && e.contains(&format!("bx.{local}"))
                    && e.contains("18446744073709551615"))
                {
                    failures.push(format!("{q}: expected a refusal, got {refused:?}"));
                }
                continue;
            }
            match s.query(&q).await {
                Ok(rows) => {
                    let got: Vec<_> = rows.rows().iter().map(|r| r.value("v").cloned()).collect();
                    if got != [Some(want.clone())] {
                        failures.push(format!("{q}: expected {want:?}, got {got:?}"));
                    }
                }
                Err(e) => failures.push(format!("{q}: {}", text(&e))),
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

// ---------------------------------------------------------------------------
// Declared functions and aggregates
// ---------------------------------------------------------------------------

/// A function declared `int` whose body yields a float returns it only when
/// the float is integral; a fractional one is a `TypeError`, not truncated.
/// A declared `string` result that is not a string is the wrong type.
#[tokio::test]
async fn declared_function_results_convert_or_raise() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    for (name, body, ret) in [
        ("d.half", "$x / 2.0", "int"),
        ("d.asFloat", "$x", "float"),
        ("d.label", "$x", "string"),
    ] {
        tx.execute(&format!(
            "CALL uni.plugin.declareFunction('{name}', '{body}', '{ret}', '[\"x\"]')"
        ))
        .await?;
    }
    tx.commit().await?;
    let s = db.session();
    let one = |q: &'static str| {
        let s = s.clone();
        async move {
            s.query(q)
                .await
                .map(|r| r.rows()[0].value("v").cloned())
                .map_err(|e| text(&e))
        }
    };
    assert_eq!(one("RETURN d.half(8) AS v").await, Ok(Some(Value::Int(4))));
    assert_eq!(
        one("RETURN d.asFloat(3) AS v").await,
        Ok(Some(Value::Float(3.0)))
    );
    assert_eq!(
        one("RETURN d.label('a') AS v").await,
        Ok(Some(Value::String("a".into())))
    );
    let msg = one("RETURN d.half(5) AS v")
        .await
        .expect_err("2.5 is not an int");
    assert!(
        msg.contains("TypeError: InvalidReturnValue") && msg.contains("2.5"),
        "{msg}"
    );
    let msg = one("RETURN d.asFloat(9007199254740993) AS v")
        .await
        .expect_err("not exact as a float");
    assert!(msg.contains("InvalidReturnValue"), "{msg}");
    let msg = one("RETURN d.label(5) AS v")
        .await
        .expect_err("5 is not a string");
    assert!(msg.contains("TypeError: InvalidReturnType"), "{msg}");
    Ok(())
}

/// An aggregate declared `int` whose final value is a fractional float is a
/// `TypeError`; an integral one converts.
#[tokio::test]
async fn declared_aggregate_results_convert_or_raise() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:I {v: 1}), (:I {v: 2})").await?;
    tx.execute(
        "CALL uni.plugin.declareAggregate('d.halfSum', '0', '$state + $x', \
         '$state / 2.0', 'int', '[\"x\"]')",
    )
    .await?;
    tx.commit().await?;
    let s = db.session();
    let rows = s
        .query("MATCH (n:I) WHERE n.v = 2 RETURN d.halfSum(n.v) AS v")
        .await?;
    assert_eq!(rows.rows()[0].value("v").cloned(), Some(Value::Int(1)));
    let msg = text(
        &s.query("MATCH (n:I) RETURN d.halfSum(n.v) AS v")
            .await
            .expect_err("1.5 is not an int"),
    );
    assert!(
        msg.contains("TypeError: InvalidReturnValue") && msg.contains("1.5"),
        "{msg}"
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Aggregates and window functions
// ---------------------------------------------------------------------------

/// `ba.sum(x :: Float64) -> Int64`: sums strictly-downcast floats, returning
/// the sum as a `Float64` (converted by the adapter to the declared `Int64`).
struct FloatSum;

struct FloatSumAcc(f64);

fn float_sum_signature() -> AggSignature {
    AggSignature {
        args: vec![ArgType::Primitive(DataType::Float64)],
        returns: ArgType::Primitive(DataType::Int64),
        state_fields: vec![Field::new("s", DataType::Float64, true)],
        volatility: Volatility::Immutable,
        supports_partial: true,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
    }
}

impl AggregatePluginFn for FloatSum {
    fn signature(&self) -> &AggSignature {
        static SIG: std::sync::OnceLock<AggSignature> = std::sync::OnceLock::new();
        SIG.get_or_init(float_sum_signature)
    }

    fn create_accumulator(&self) -> Box<dyn PluginAccumulator> {
        Box::new(FloatSumAcc(0.0))
    }
}

impl PluginAccumulator for FloatSumAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<(), FnError> {
        let f = strict::<Float64Array>(&values[0], "sum")?;
        self.0 += f.iter().flatten().sum::<f64>();
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<(), FnError> {
        let f = strict::<Float64Array>(&states[0], "sum state")?;
        self.0 += f.iter().flatten().sum::<f64>();
        Ok(())
    }

    fn state(&self) -> Result<Vec<ScalarValue>, FnError> {
        Ok(vec![ScalarValue::Float64(Some(self.0))])
    }

    fn evaluate(&self) -> Result<ScalarValue, FnError> {
        Ok(ScalarValue::Float64(Some(self.0)))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// `ba.spread(x :: Float64) -> Int64` over a window: every row gets the
/// partition's float sum (converted by the adapter to the declared `Int64`).
#[derive(Debug)]
struct Spread {
    sig: WindowSignature,
}

impl WindowPluginFn for Spread {
    fn signature(&self) -> &WindowSignature {
        &self.sig
    }

    fn evaluate(&self, partition: &RecordBatch, frame: WindowFrame) -> Result<ArrayRef, FnError> {
        let col = strict::<Float64Array>(partition.column(0), "spread")?;
        let sum: f64 = (frame.start..frame.end).map(|i| col.value(i)).sum();
        Ok(Arc::new(Float64Array::from(vec![
            sum;
            frame.end - frame.start
        ])))
    }
}

async fn db_with_aggregates() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let caps = CapabilitySet::from_iter_of([Capability::AggregateFn, Capability::WindowFn]);
    let mut r = PluginRegistrar::new(PluginId::new("ba"), &caps, db.plugin_registry());
    r.aggregate_fn(
        QName::new("ba", "sum"),
        float_sum_signature(),
        Arc::new(FloatSum),
    )?;
    let sig = WindowSignature {
        args: vec![ArgType::Primitive(DataType::Float64)],
        returns: ArgType::Primitive(DataType::Int64),
        volatility: Volatility::Immutable,
    };
    r.window_fn(
        QName::new("ba", "spread"),
        sig.clone(),
        Arc::new(Spread { sig }),
    )?;
    r.commit_to_registry()?;
    db.schema()
        .label("A")
        .property("g", uni_db::DataType::String)
        .property("i", uni_db::DataType::Int32)
        .property("f", uni_db::DataType::Float64)
        .property("s", uni_db::DataType::String)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (:A {g: 'a', i: 1, f: 0.5, s: 'x'}), (:A {g: 'a', i: 2, f: 1.0, s: 'y'}), \
         (:A {g: 'b', i: 4, f: 2.0, s: 'z'})",
    )
    .await?;
    tx.commit().await?;
    Ok(db)
}

/// Aggregate and window arguments convert to the declared type (an `Int32`
/// property into a declared `Float64`), and their results to the declared
/// result type; a fractional result under a declared `Int64` is a
/// `TypeError`; an argument type that never converts is refused at planning.
#[tokio::test]
async fn aggregate_and_window_values_follow_the_contract() -> Result<()> {
    let db = db_with_aggregates().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        let s = db.session();
        let rows = s
            .query("MATCH (n:A) RETURN n.g AS g, ba.sum(n.i) AS v ORDER BY g")
            .await
            .map_err(|e| anyhow::anyhow!("{}", text(&e)))?;
        let got: Vec<_> = rows.rows().iter().map(|r| r.value("v").cloned()).collect();
        assert_eq!(
            got,
            vec![Some(Value::Int(3)), Some(Value::Int(4))],
            "flushed {flushed}"
        );
        let rows = s
            .query(
                "MATCH (n:A) RETURN n.g AS g, ba.spread(n.i) OVER (PARTITION BY n.g) AS v \
                 ORDER BY g",
            )
            .await
            .map_err(|e| anyhow::anyhow!("{}", text(&e)))?;
        let got: Vec<_> = rows.rows().iter().map(|r| r.value("v").cloned()).collect();
        assert_eq!(
            got,
            vec![
                Some(Value::Int(3)),
                Some(Value::Int(3)),
                Some(Value::Int(4))
            ],
            "flushed {flushed}"
        );
        for q in [
            "MATCH (n:A) WHERE n.g = 'a' RETURN ba.sum(n.f) AS v",
            "MATCH (n:A) RETURN ba.spread(n.f) OVER (PARTITION BY n.g) AS v",
        ] {
            let msg = text(&s.query(q).await.expect_err(q));
            assert!(
                msg.contains("TypeError: InvalidReturnValue") && msg.contains("1.5"),
                "{q}: {msg}"
            );
        }
        for q in [
            "MATCH (n:A) RETURN ba.sum(n.s) AS v",
            "MATCH (n:A) RETURN ba.spread(n.s) OVER (PARTITION BY n.g) AS v",
        ] {
            let msg = text(&s.query(q).await.expect_err(q));
            assert!(
                msg.contains("InvalidArgumentType") && msg.contains("argument 1"),
                "{q}: {msg}"
            );
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Locy predicates and generators
// ---------------------------------------------------------------------------

/// `bl.pos(x :: Float64)`: true when the strictly-downcast float is positive.
#[derive(Debug)]
struct Pos {
    sig: PredSignature,
}

impl LocyPredicate for Pos {
    fn signature(&self) -> &PredSignature {
        &self.sig
    }

    fn evaluate(&self, args: &[ColumnarValue], rows: usize) -> Result<BooleanArray, FnError> {
        let arr = args[0]
            .clone()
            .into_array(rows)
            .map_err(|e| FnError::new(0x600, e.to_string()))?;
        let f = strict::<Float64Array>(&arr, "pos")?;
        Ok(f.iter().map(|v| v.map(|v| v > 0.0)).collect())
    }
}

/// `bl.halves(n :: Int64) -> (h :: Int64)`: emits `n / 2.0` as a float for
/// each strictly-downcast integer (converted by the adapter to `Int64`).
#[derive(Debug)]
struct Halves {
    sig: GenSignature,
}

impl LocyGenerator for Halves {
    fn signature(&self) -> &GenSignature {
        &self.sig
    }

    fn generate(&self, args: &[ColumnarValue], rows: usize) -> Result<GeneratorOutput, FnError> {
        let arr = args[0]
            .clone()
            .into_array(rows)
            .map_err(|e| FnError::new(0x600, e.to_string()))?;
        let n = strict::<Int64Array>(&arr, "halves")?;
        let row_map = (0..rows as u32).collect();
        let col: ArrayRef = Arc::new(Float64Array::from(
            n.iter()
                .map(|v| v.map(|v| v as f64 / 2.0))
                .collect::<Vec<_>>(),
        ));
        Ok(GeneratorOutput {
            row_map,
            columns: vec![col],
        })
    }
}

async fn db_with_locy_plugins() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let caps = CapabilitySet::from_iter_of([Capability::LocyPredicate, Capability::LocyGenerator]);
    let mut r = PluginRegistrar::new(PluginId::new("bl"), &caps, db.plugin_registry());
    let pred = PredSignature {
        args: vec![ArgType::Primitive(DataType::Float64)],
        volatility: Volatility::Immutable,
        supports_fuzzy: false,
        batch_hint: BatchHint::Small,
    };
    r.locy_predicate(
        QName::new("bl", "pos"),
        pred.clone(),
        Arc::new(Pos { sig: pred }),
    )?;
    let gen_sig = GenSignature {
        args: vec![ArgType::Primitive(DataType::Int64)],
        outputs: vec![ArgType::Primitive(DataType::Int64)],
        volatility: Volatility::Immutable,
    };
    r.locy_generator(
        QName::new("bl", "halves"),
        gen_sig.clone(),
        Arc::new(Halves { sig: gen_sig }),
    )?;
    r.commit_to_registry()?;
    db.schema()
        .label("L")
        .property("i", uni_db::DataType::Int32)
        .property("f", uni_db::DataType::Float64)
        .property("s", uni_db::DataType::String)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:L {i: 4, f: 3.0, s: 'x'}), (:L {i: -2, f: 2.5, s: 'y'})")
        .await?;
    tx.commit().await?;
    Ok(db)
}

/// The keys `k` of the facts `program` derives.
async fn locy_ints(db: &Uni, program: &str) -> std::result::Result<Vec<Value>, String> {
    let result = db.session().locy(program).await.map_err(|e| text(&e))?;
    let mut keys: Vec<Value> = result
        .rows()
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(|r| r.get("k").cloned())
        .collect();
    keys.sort_by_key(|v| v.as_i64());
    Ok(keys)
}

/// A Locy predicate receives an `Int32` property and an integer literal as its
/// declared `Float64`; a type that never converts is refused.
#[tokio::test]
async fn locy_predicate_arguments_convert_to_the_declared_type() -> Result<()> {
    let db = db_with_locy_plugins().await?;
    let keys = locy_ints(
        &db,
        "CREATE RULE r AS MATCH (n:L) WHERE bl.pos(n.i) YIELD KEY n.i AS k\nQUERY r RETURN k",
    )
    .await
    .map_err(anyhow::Error::msg)?;
    assert_eq!(keys, vec![Value::Int(4)]);
    let keys = locy_ints(
        &db,
        "CREATE RULE r AS MATCH (n:L) WHERE bl.pos(n.i - 3) YIELD KEY n.i AS k\nQUERY r RETURN k",
    )
    .await
    .map_err(anyhow::Error::msg)?;
    assert_eq!(keys, vec![Value::Int(4)]);
    // `QUERY ... WHERE` evaluates a row at a time, through the in-memory
    // predicate path.
    let keys = locy_ints(
        &db,
        "CREATE RULE r AS MATCH (n:L) YIELD KEY n.i AS k\nQUERY r WHERE bl.pos(k) RETURN k",
    )
    .await
    .map_err(anyhow::Error::msg)?;
    assert_eq!(keys, vec![Value::Int(4)]);
    let msg = locy_ints(
        &db,
        "CREATE RULE r AS MATCH (n:L) WHERE bl.pos(n.s) YIELD KEY n.i AS k\nQUERY r RETURN k",
    )
    .await
    .expect_err("a string is not a Float64");
    assert!(
        msg.contains("InvalidArgumentType") && msg.contains("bl.pos"),
        "{msg}"
    );
    Ok(())
}

/// A Locy generator's argument converts exactly (a fractional float is a
/// `TypeError`, not truncated to an integer) and its outputs convert to their
/// declared types (a fractional float under a declared `Int64` output is a
/// `TypeError`, not truncated).
#[tokio::test]
async fn locy_generator_values_follow_the_contract() -> Result<()> {
    let db = db_with_locy_plugins().await?;
    let keys = locy_ints(
        &db,
        "CREATE RULE r AS MATCH (n:L) WHERE n.i = 4 AND bl.halves(n.i) -> (h) \
         YIELD KEY h AS k\nQUERY r RETURN k",
    )
    .await
    .map_err(anyhow::Error::msg)?;
    assert_eq!(keys, vec![Value::Int(2)]);
    let keys = locy_ints(
        &db,
        "CREATE RULE r AS MATCH (n:L) WHERE n.f = 3.0 AND bl.halves(n.f + 1.0) -> (h) \
         YIELD KEY h AS k\nQUERY r RETURN k",
    )
    .await
    .map_err(anyhow::Error::msg)?;
    assert_eq!(keys, vec![Value::Int(2)]);
    let msg = locy_ints(
        &db,
        "CREATE RULE r AS MATCH (n:L) WHERE n.f = 2.5 AND bl.halves(n.f) -> (h) \
         YIELD KEY h AS k\nQUERY r RETURN k",
    )
    .await
    .expect_err("2.5 is not an Int64");
    assert!(
        msg.contains("InvalidArgumentValue") && msg.contains("2.5"),
        "{msg}"
    );
    let msg = locy_ints(
        &db,
        "CREATE RULE r AS MATCH (n:L) WHERE n.i = -2 AND bl.halves(n.i + 1) -> (h) \
         YIELD KEY h AS k\nQUERY r RETURN k",
    )
    .await
    .expect_err("-0.5 is not an Int64");
    assert!(
        msg.contains("InvalidReturnValue") && msg.contains("output"),
        "{msg}"
    );
    let msg = locy_ints(
        &db,
        "CREATE RULE r AS MATCH (n:L) WHERE bl.halves(n.s) -> (h) \
         YIELD KEY h AS k\nQUERY r RETURN k",
    )
    .await
    .expect_err("a string is not an Int64");
    assert!(msg.contains("InvalidArgumentType"), "{msg}");
    Ok(())
}

// ---------------------------------------------------------------------------
// Custom functions (`db.functions()`)
// ---------------------------------------------------------------------------

/// A `db.functions()` function receives each argument as the Cypher value it
/// holds: an `Int32` property used to arrive as its display text (`"1"`), so
/// the function saw a string where the query passed a number.
#[tokio::test]
async fn custom_function_arguments_arrive_as_their_values() -> Result<()> {
    let db = db_with_aggregates().await?;
    db.functions()
        .register("echo", |args| Ok(args[0].clone()))?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        let rows = db
            .session()
            .query("MATCH (n:A) WHERE n.g = 'b' RETURN echo(n.i) AS v, echo(n.f) AS w")
            .await
            .map_err(|e| anyhow::anyhow!("{}", text(&e)))?;
        assert_eq!(
            rows.rows()[0].value("v").cloned(),
            Some(Value::Int(4)),
            "flushed {flushed}"
        );
        assert_eq!(
            rows.rows()[0].value("w").cloned(),
            Some(Value::Float(2.0)),
            "flushed {flushed}"
        );
    }
    Ok(())
}
