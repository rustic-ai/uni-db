//! Procedure adapter — Rhai-side procedure returning a stream of yield rows.
//!
//! A Rhai procedure exports a single function `${name}` returning a
//! `rhai::Array` of `rhai::Map`s (rows). Each map's keys correspond to
//! the yield-schema field names declared in the manifest. The adapter
//! converts the returned array into a `RecordBatch` matching the yield
//! schema, then wraps it in a `SendableRecordBatchStream` for the host
//! to attach to the surrounding query plan.

#![cfg(feature = "rhai-runtime")]

// Rust guideline compliant

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use rhai::{Dynamic, Map};
use smol_str::SmolStr;

use uni_plugin::adapter_common::batch_builder::{batch_into_stream, record_batch_with_rows};
use uni_plugin::errors::FnError;
use uni_plugin::traits::procedure::{ProcedureContext, ProcedurePlugin, ProcedureSignature};

use crate::dynamic_bridge::{OutBuilder, scalar_to_dynamic};
use crate::runtime::{RhaiPluginRuntime, output_bytes};

/// Per-procedure Rhai callable adapter.
#[derive(Debug)]
pub struct RhaiProcedure {
    runtime: Arc<RhaiPluginRuntime>,
    name: SmolStr,
    signature: ProcedureSignature,
}

impl RhaiProcedure {
    /// Construct a procedure adapter binding `name` against the shared
    /// runtime.
    #[must_use]
    pub fn new(
        runtime: Arc<RhaiPluginRuntime>,
        name: impl Into<SmolStr>,
        signature: ProcedureSignature,
    ) -> Self {
        Self {
            runtime,
            name: name.into(),
            signature,
        }
    }
}

impl ProcedurePlugin for RhaiProcedure {
    fn signature(&self) -> &ProcedureSignature {
        &self.signature
    }

    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        // Convert each ColumnarValue::Scalar arg to a single Dynamic.
        // Array args are unsupported for procedure invocation in v1 —
        // procedures take scalar inputs, not batched columns.
        let mut dyn_args: Vec<Dynamic> = Vec::with_capacity(args.len());
        for (i, arg) in args.iter().enumerate() {
            match arg {
                ColumnarValue::Scalar(s) => {
                    let d = scalar_to_dynamic(s)
                        .map_err(|e| FnError::new(0x12, format!("procedure arg {i}: {e}")))?;
                    dyn_args.push(d);
                }
                ColumnarValue::Array(_) => {
                    return Err(FnError::new(
                        0x10,
                        format!("procedure arg {i} must be a scalar"),
                    ));
                }
            }
        }

        // Call the Rhai fn; expect an Array of Maps (rows).
        let guest = self.runtime.limits.begin()?;
        let result = self.runtime.call(&guest, &self.name, dyn_args, |e| {
            FnError::new(0x730, format!("Rhai procedure `{}`: {e}", self.name))
        })?;
        guest.add_output(output_bytes(&result))?;

        let yield_schema = Arc::new(Schema::new(self.signature.yields.clone()));
        let batch = dynamic_to_record_batch(self.name.as_str(), result, &yield_schema)?;
        guest.check_rows(batch.num_rows())?;
        Ok(batch_into_stream(batch))
    }
}

fn dynamic_to_record_batch(
    procedure: &str,
    d: Dynamic,
    schema: &SchemaRef,
) -> Result<RecordBatch, FnError> {
    let rows: rhai::Array = d.try_cast().ok_or_else(|| {
        FnError::new(
            0x12,
            String::from("Rhai procedure must return an array of row maps"),
        )
    })?;
    let row_count = rows.len();

    // Pre-build one builder per yield field.
    let mut builders: Vec<OutBuilder> = schema
        .fields()
        .iter()
        .map(|f| OutBuilder::new(f.data_type(), row_count))
        .collect::<Result<_, _>>()
        .map_err(|e| FnError::new(0x11, e.to_string()))?;

    for (i, row) in rows.into_iter().enumerate() {
        let m: Map = row
            .try_cast()
            .ok_or_else(|| FnError::new(0x12, format!("procedure row {i} must be a map")))?;
        // A key a row leaves out is NULL in that row: a sparse row is a way to
        // say so. A row that also carries a key no yield declares has a
        // misspelled yield, which used to come back as a column of NULLs.
        let absent: Vec<&str> = schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .filter(|name| !m.contains_key(*name))
            .collect();
        if !absent.is_empty() {
            let undeclared = m.keys().find(|k| schema.field_with_name(k).is_err());
            uni_plugin::traits::procedure::check_yield_row(
                procedure,
                i,
                &absent,
                undeclared.map(|k| k.as_str()),
            )?;
        }
        for (field_idx, field) in schema.fields().iter().enumerate() {
            let key = field.name();
            let value = m.get(key.as_str()).cloned().unwrap_or(Dynamic::UNIT);
            // Coerce numeric types — Rhai often returns INT for fields
            // declared as Float (and vice versa for cross-int sizes).
            let value = coerce_for(procedure, key, field.data_type(), value)?;
            builders[field_idx]
                .push(value)
                .map_err(|e| FnError::new(0x14, e.to_string()))?;
        }
    }

    let columns: Vec<ArrayRef> = builders.into_iter().map(|b| b.finish()).collect();
    // `row_count` rows even with no yield columns (a procedure that yields
    // nothing still produces one output row per row it returned).
    record_batch_with_rows(schema.clone(), columns, row_count)
        .map_err(|e| FnError::new(0x15, format!("procedure batch: {e}")))
}

/// Convert a yield value to the declared numeric type under the
/// plugin-boundary contract ([`uni_plugin::convert`]): an integer where a
/// float is declared, or an integral float where an integer is, converts
/// exactly; a value the declared type cannot hold (3.9, NaN or an infinity
/// for an integer, an integer past 2^53 for a float) is a `TypeError` naming
/// the procedure and the yield, never truncated or turned into NULL. Every
/// other value passes through to the column builder, which checks its type.
fn coerce_for(
    procedure: &str,
    field: &str,
    target: &DataType,
    value: Dynamic,
) -> Result<Dynamic, FnError> {
    use datafusion::scalar::ScalarValue;
    use uni_plugin::convert::{Callee, CalleeKind, Slot, scalar_to_declared};

    if value.is_unit() {
        return Ok(value);
    }
    let natural = match target {
        DataType::Float64 => value.as_int().ok().map(|i| ScalarValue::Int64(Some(i))),
        DataType::Int64 => value.as_float().ok().map(|f| ScalarValue::Float64(Some(f))),
        _ => None,
    };
    let Some(natural) = natural else {
        return Ok(value);
    };
    let callee = Callee::new(CalleeKind::Procedure, procedure);
    match scalar_to_declared(natural, target, &callee, Slot::Output(field))
        .map_err(|e| FnError::new(0x14, e.to_string()).with_cause(e))?
    {
        ScalarValue::Float64(Some(f)) => Ok(Dynamic::from(f)),
        ScalarValue::Int64(Some(i)) => Ok(Dynamic::from(i)),
        _ => Ok(Dynamic::UNIT),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::build_engine;
    use crate::host_fns::RhaiHostFnRegistry;
    use crate::manifest::compile;
    use arrow_schema::Field;
    use futures::StreamExt;
    use uni_plugin::capability::SideEffects;
    use uni_plugin::traits::procedure::ProcedureMode;
    use uni_plugin::{CapabilitySet, PluginId};

    fn build_runtime(script: &str) -> Arc<RhaiPluginRuntime> {
        let engine = build_engine(&CapabilitySet::new(), &RhaiHostFnRegistry::new());
        let ast = compile(&engine, script).unwrap();
        RhaiPluginRuntime::new(PluginId::new("test.proc"), engine, ast)
    }

    #[tokio::test]
    async fn procedure_emits_rows() {
        let script = r#"
            fn rows() {
                [
                    #{ id: 1, name: "alice" },
                    #{ id: 2, name: "bob" },
                    #{ id: 3, name: "carol" },
                ]
            }
        "#;
        let runtime = build_runtime(script);
        let sig = ProcedureSignature {
            args: vec![],
            yields: vec![
                Field::new("id", DataType::Int64, true),
                Field::new("name", DataType::Utf8, true),
            ],
            reads: uni_plugin::traits::procedure::GraphReads::Nothing,
            mode: ProcedureMode::Read,
            side_effects: SideEffects::ReadOnly,
            null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
            docs: String::new(),
        };
        let proc = RhaiProcedure::new(runtime, "rows", sig);
        let mut stream = proc.invoke(ProcedureContext::new(), &[]).unwrap();
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 2);
    }

    /// A row that leaves a yield out and carries a key no yield declares has a
    /// misspelled yield; it used to come back as a column of NULLs. Leaving a
    /// yield out alone means NULL, and an extra key alone is ignored.
    #[tokio::test]
    async fn procedure_refuses_a_misspelled_yield_key() {
        let run = |rows: &str| {
            let runtime = build_runtime(&format!("fn rows() {{ {rows} }}"));
            let sig = ProcedureSignature {
                args: vec![],
                yields: vec![
                    Field::new("id", DataType::Int64, true),
                    Field::new("total", DataType::Int64, true),
                ],
                reads: uni_plugin::traits::procedure::GraphReads::Nothing,
                mode: ProcedureMode::Read,
                side_effects: SideEffects::ReadOnly,
                null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
                docs: String::new(),
            };
            RhaiProcedure::new(runtime, "rows", sig).invoke(ProcedureContext::new(), &[])
        };
        let error = run("[#{id: 1, totl: 2}]")
            .err()
            .expect("the misspelled yield is refused");
        for part in ["rows", "`total`", "`totl`"] {
            assert!(error.message.contains(part), "{}", error.message);
        }
        for rows in [
            "[#{id: 1}, #{id: 2, total: 3}]",
            "[#{id: 1, total: 2, note: 3}]",
        ] {
            let mut stream = run(rows).expect(rows);
            assert!(stream.next().await.unwrap().is_ok(), "{rows}");
        }
    }

    #[test]
    fn coerce_converts_exactly_or_refuses() {
        // An integral float converts to a declared Int64, an integer to a
        // declared Float64.
        let ok = coerce_for("p", "n", &DataType::Int64, Dynamic::from(3.0_f64)).unwrap();
        assert_eq!(ok.as_int().unwrap(), 3);
        let ok = coerce_for("p", "x", &DataType::Float64, Dynamic::from(3_i64)).unwrap();
        assert!((ok.as_float().unwrap() - 3.0).abs() < f64::EPSILON);

        // A fractional, non-finite or out-of-range float is refused: never
        // truncated (3.9 used to become 3) and never NULLed (NaN and the
        // infinities used to become NULL).
        for f in [3.9_f64, f64::NAN, f64::INFINITY, 1e300] {
            let err = coerce_for("p", "n", &DataType::Int64, Dynamic::from(f))
                .expect_err("not an Int64")
                .to_string();
            assert!(
                err.contains("InvalidReturnValue") && err.contains("`n`"),
                "{f}: {err}"
            );
        }
        let err = coerce_for(
            "p",
            "x",
            &DataType::Float64,
            Dynamic::from((1_i64 << 53) + 1),
        )
        .expect_err("not exact as a Float64")
        .to_string();
        assert!(err.contains("InvalidReturnValue"), "{err}");
    }
}
