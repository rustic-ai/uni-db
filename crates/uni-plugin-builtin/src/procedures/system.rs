//! `uni.system.*` procedures — health, diagnostics, framework probes.

use std::sync::Arc;

use arrow_array::{Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::procedure::{
    NamedArgType, ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::traits::scalar::ArgType;
use uni_plugin::{FnError, PluginError, PluginRegistrar, QName};

/// Register `uni.system.*` procedures into `r`.
///
/// # Errors
///
/// Returns [`PluginError::DuplicateRegistration`] if a qname is taken.
pub fn register_into(r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
    r.procedure(
        QName::new("builtin", "system.echo"),
        EchoProcedure.signature().clone(),
        Arc::new(EchoProcedure),
    )?;
    Ok(())
}

/// `uni.system.echo(message)` — returns the message unchanged.
///
/// The simplest possible procedure: a single-row, single-column `YIELD`
/// that demonstrates the [`ProcedurePlugin`] implementation pattern.
#[derive(Debug)]
pub struct EchoProcedure;

impl ProcedurePlugin for EchoProcedure {
    fn signature(&self) -> &ProcedureSignature {
        static SIG: std::sync::OnceLock<ProcedureSignature> = std::sync::OnceLock::new();
        SIG.get_or_init(|| ProcedureSignature {
            args: vec![NamedArgType {
                name: smol_str::SmolStr::new("message"),
                names: uni_plugin::traits::procedure::ArgNames::Nothing,
                ty: ArgType::Primitive(DataType::Utf8),
                default: None,
                doc: "Message to echo back unchanged.".to_owned(),
            }],
            yields: vec![Field::new("echo", DataType::Utf8, false)],
            reads: uni_plugin::traits::procedure::GraphReads::Nothing,
            mode: ProcedureMode::Read,
            side_effects: uni_plugin::SideEffects::ReadOnly,
            null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
            docs: "Health-check procedure: returns its `message` argument unchanged.".to_owned(),
        })
    }

    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        let message = super::extract_utf8_arg(args, 0, "uni.system.echo", "message")?;
        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("echo", DataType::Utf8, false)]));
        let arr = Arc::new(StringArray::from(vec![message])) as Arc<dyn Array>;
        let batch = RecordBatch::try_new(schema, vec![arr]).map_err(|e| {
            FnError::new(
                0x600,
                format!("uni.system.echo: failed to build output batch: {e}"),
            )
        })?;
        Ok(batch_into_stream(batch))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::scalar::ScalarValue;
    use futures::StreamExt;

    #[tokio::test]
    async fn echo_returns_message_unchanged() {
        let p = EchoProcedure;
        let args = vec![ColumnarValue::Scalar(ScalarValue::Utf8(Some(
            "hello".to_owned(),
        )))];
        let mut stream = p
            .invoke(ProcedureContext::default(), &args)
            .expect("invoke");
        let batch = stream.next().await.unwrap().expect("batch");
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), "hello");
    }

    #[test]
    fn echo_signature_is_read_mode() {
        let p = EchoProcedure;
        assert_eq!(p.signature().mode, ProcedureMode::Read);
    }
}
