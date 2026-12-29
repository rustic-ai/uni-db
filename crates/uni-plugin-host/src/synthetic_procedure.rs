// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Synthetic procedure plugin for declared-procedure body execution.
//!
//! M11 A.3 — the M9 cutover delivery for `declareProcedure` /
//! `declareTrigger`. `uni-plugin-custom::DeclareProcedureProcedure`
//! records a declaration; on `CustomPlugin::reactivate_into_registry`
//! the host's [`CypherProcedureSynthesizer`] is called for each
//! procedure-kind record, returning a [`SyntheticProcedurePlugin`]
//! whose `invoke()` runs the stored Cypher body via the write-enabled
//! `QueryProcedureHost::execute_inner_query`.

// Rust guideline compliant

use std::sync::Arc;

use arrow_array::{Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::TryFutureExt;
use uni_plugin::traits::procedure::{
    ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::{FnError, PluginRegistry};
use uni_plugin_custom::{DeclaredPlugin, ProcedureBodySynthesizer};
use uni_query::query::executor::procedure_host::QueryProcedureHost;

/// A procedure whose `invoke()` runs a stored Cypher body through the
/// host's write-enabled `execute_inner_query`.
///
/// Lives in `uni-db` (not `uni-plugin-custom`) because the
/// implementation downcasts the procedure context's host to
/// `uni_query::QueryProcedureHost` to reach the inner-query primitive
/// — `uni-plugin-custom` does not depend on `uni-query`.
#[derive(Debug)]
pub struct SyntheticProcedurePlugin {
    qname: String,
    body: String,
    mode: ProcedureMode,
    param_names: Vec<String>,
    signature: ProcedureSignature,
}

impl SyntheticProcedurePlugin {
    /// Construct from a declared-procedure record.
    ///
    /// Parses the signature's `arg_names` to get param positions and
    /// chooses `ProcedureMode::Read` by default (the proposal's M9
    /// cutover targets read-mode declared procedures first; write
    /// declarations land once the write-path capability gate is
    /// wired through the registrar at declare-time).
    ///
    /// # Errors
    ///
    /// Returns an error string if the declared signature_json is
    /// malformed.
    pub fn from_declaration(decl: &DeclaredPlugin) -> Result<Self, String> {
        let sig_meta: serde_json::Value = serde_json::from_str(&decl.signature_json)
            .map_err(|e| format!("signature_json parse: {e}"))?;
        let param_names: Vec<String> = sig_meta
            .get("arg_names")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        // An absent mode is READ; one this build does not know is refused,
        // since the body would run with fewer rights than it was given.
        let mode = match sig_meta.get("mode") {
            None => ProcedureMode::Read,
            Some(mode) => mode
                .as_str()
                .and_then(ProcedureMode::from_name)
                .ok_or_else(|| format!("unknown procedure mode {mode}"))?,
        };
        let yields = vec![Field::new("row_json", DataType::Utf8, false)];
        let signature = ProcedureSignature {
            args: param_names
                .iter()
                .map(|n| uni_plugin::traits::procedure::NamedArgType {
                    name: smol_str::SmolStr::new(n),
                    names: uni_plugin::traits::procedure::ArgNames::Nothing,
                    // A declaration names its arguments and types none.
                    ty: uni_plugin::traits::scalar::ArgType::CypherValue,
                    default: None,
                    doc: format!("Parameter `{n}`."),
                })
                .collect(),
            yields,
            // What the body reads, which its declaration was judged for.
            reads: uni_plugin::traits::procedure::GraphReads::Unlisted,
            mode,
            side_effects: match mode {
                ProcedureMode::Read => uni_plugin::SideEffects::ReadOnly,
                _ => uni_plugin::SideEffects::Writes,
            },
            null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
            docs: format!("Declared procedure `{}`.", decl.qname),
        };
        Ok(Self {
            qname: decl.qname.clone(),
            body: decl.body.clone(),
            mode,
            param_names,
            signature,
        })
    }
}

impl ProcedurePlugin for SyntheticProcedurePlugin {
    fn signature(&self) -> &ProcedureSignature {
        &self.signature
    }

    fn invoke(
        &self,
        ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        let host_any = ctx
            .host
            .ok_or_else(|| {
                FnError::new(
                    0xD00,
                    format!("declared procedure `{}`: missing host context", self.qname),
                )
            })?
            .as_any();
        let host: &QueryProcedureHost = host_any.downcast_ref().ok_or_else(|| {
            FnError::new(
                0xD01,
                format!(
                    "declared procedure `{}`: host is not a QueryProcedureHost",
                    self.qname
                ),
            )
        })?;

        // Build the params map from positional args by name; the host has
        // checked their number against the signature.
        let mut params = uni_common::Params::new();
        for (i, name) in self.param_names.iter().enumerate() {
            let arg = args.get(i).ok_or_else(|| {
                FnError::new(
                    0xD02,
                    format!(
                        "declared procedure `{}`: missing arg `{name}` at position {i}",
                        self.qname
                    ),
                )
            })?;
            params.insert(name.clone(), uni_plugin::convert::argument_value(arg)?);
        }

        let body = self.body.clone();
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "row_json",
            DataType::Utf8,
            false,
        )]));
        // The body runs as the stream is polled, inside the caller's poll:
        // nothing waits on a thread, so it runs on every runtime.
        let batch = run_body(
            host.clone(),
            self.qname.clone(),
            body,
            params,
            self.mode,
            Arc::clone(&schema),
        )
        .map_err(uni_query::typed_error::df_error);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::once(batch),
        )))
    }
}

/// Runs the body of the declared procedure `qname` and encodes each of its rows
/// as one JSON text.
///
/// # Errors
///
/// `0xD03` for an error of the body, with its cause, and `0xD04` or `0xD05`
/// for rows that cannot be encoded.
async fn run_body(
    host: QueryProcedureHost,
    qname: String,
    body: String,
    params: uni_common::Params,
    mode: ProcedureMode,
    schema: SchemaRef,
) -> Result<RecordBatch, FnError> {
    let rows = host
        .execute_inner_query(&body, &params, mode)
        .await
        .map_err(|e| {
            // The body's typed error (a constraint violation, a policy
            // denial) stays the cause, so the caller gets its variant.
            uni_query::typed_error::fn_error_with(
                0xD03,
                format!("declared procedure `{qname}` execution: {e}"),
                e,
            )
        })?;
    // #233 Tier 1: `unwrap_or_else(|_| "{}")` emitted a literal empty
    // JSON object as a REAL row, indistinguishable from a procedure that
    // genuinely yielded an empty object.
    let row_jsons: Vec<String> = rows
        .iter()
        .map(|r| {
            serde_json::to_string(r).map_err(|e| {
                FnError::new(
                    0xD05,
                    format!("declared procedure `{qname}`: encode row: {e}"),
                )
            })
        })
        .collect::<Result<_, _>>()?;
    let column = Arc::new(StringArray::from(row_jsons)) as Arc<dyn Array>;
    RecordBatch::try_new(schema, vec![column]).map_err(|e| {
        FnError::new(
            0xD04,
            format!("declared procedure `{qname}`: build batch: {e}"),
        )
    })
}

/// Host-side [`ProcedureBodySynthesizer`] implementation.
///
/// Constructs a [`SyntheticProcedurePlugin`] from each declared
/// procedure record. Installed on the host's [`uni_plugin_custom::CustomPlugin`]
/// via [`uni_plugin_custom::CustomPlugin::with_procedure_synthesizer`]
/// during `Uni::build`.
#[derive(Debug, Default)]
pub struct CypherProcedureSynthesizer;

impl CypherProcedureSynthesizer {
    /// Construct.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl ProcedureBodySynthesizer for CypherProcedureSynthesizer {
    fn synthesize(&self, decl: &DeclaredPlugin) -> Result<Arc<dyn ProcedurePlugin>, String> {
        let plugin = SyntheticProcedurePlugin::from_declaration(decl)?;
        Ok(Arc::new(plugin))
    }

    fn admit(
        &self,
        decl: &DeclaredPlugin,
        ctx: &ProcedureContext<'_>,
        registry: &Arc<PluginRegistry>,
    ) -> Result<(), FnError> {
        let plugin = SyntheticProcedurePlugin::from_declaration(decl).map_err(|e| {
            FnError::new(0xD06, format!("declared procedure `{}`: {e}", decl.qname))
        })?;
        // A call the text does not show in full is judged for whoever calls
        // the procedure, when it runs.
        admit_body(
            decl,
            plugin.mode,
            &judge_of(ctx, registry),
            uni_query::authz::Judge::statement,
        )
    }
}

/// The judge of the statement that declares something: over the catalog when
/// the call has a query host, else over the policies of `registry` alone.
pub(crate) fn judge_of(
    ctx: &ProcedureContext<'_>,
    registry: &Arc<PluginRegistry>,
) -> uni_query::authz::Judge {
    match ctx
        .host
        .and_then(|h| h.as_any().downcast_ref::<QueryProcedureHost>())
    {
        Some(host) => host.judge(),
        None => uni_query::authz::Judge::new(
            uni_query::PluginContext::current_or(Some(Arc::clone(registry))),
            None,
        ),
    }
}

/// A refused declaration, with `cause` as its typed cause.
pub(crate) fn refused(decl: &DeclaredPlugin, cause: uni_common::UniError) -> FnError {
    FnError::new(
        0xD07,
        format!("declared {} `{}` refused: {cause}", decl.kind, decl.qname),
    )
    .with_cause(cause)
}

/// Checks the body of `decl` against `mode`, the most it may do, and
/// authorizes it for the principal of `judge`, who declares it, by
/// `authorize`: [`Judge::statement`] for a body whose calls are judged for
/// whoever runs it, [`Judge::unattended_statement`] for one that runs for no
/// one.
///
/// [`Judge::statement`]: uni_query::authz::Judge::statement
/// [`Judge::unattended_statement`]: uni_query::authz::Judge::unattended_statement
///
/// # Errors
///
/// A body that does not parse, that does more than `mode` covers, or that a
/// policy refuses the principal.
pub(crate) fn admit_body(
    decl: &DeclaredPlugin,
    mode: ProcedureMode,
    judge: &uni_query::authz::Judge,
    authorize: impl Fn(
        &uni_query::authz::Judge,
        &str,
        &uni_cypher::ast::Query,
    ) -> Result<(), uni_common::UniError>,
) -> Result<(), FnError> {
    let refused = |e| refused(decl, e);
    // The walks recurse as deep as the body, which is only a text to the
    // statement that declares it.
    let stack = uni_query::deep_stack::bytes_for_statement(&decl.body);
    uni_query::deep_stack::run(stack, || {
        let body = uni_cypher::parse(&decl.body).map_err(|e| {
            refused(uni_common::UniError::Parse {
                message: format!("body: {e}"),
                position: None,
                line: None,
                column: None,
                context: Some(decl.body.clone()),
            })
        })?;
        uni_query::authz::check_body_within_mode(&body, mode, &|name| judge.procedure_mode(name))
            .map_err(refused)?;
        authorize(judge, &decl.body, &body).map_err(refused)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture_decl() -> DeclaredPlugin {
        DeclaredPlugin {
            qname: "mycorp.findFriends".to_owned(),
            kind: "procedure".to_owned(),
            body: "MATCH (p:Person {name: $name})-[:KNOWS]->(f) RETURN f.name AS friend".to_owned(),
            signature_json: serde_json::json!({
                "arg_names": ["name"],
                "mode": "READ",
                "return_type": "string",
            })
            .to_string(),
            dependencies: vec![],
            declared_by: "alice".to_owned(),
            active: true,
        }
    }

    #[test]
    fn from_declaration_parses_arg_names_and_mode() {
        let p = SyntheticProcedurePlugin::from_declaration(&fixture_decl()).expect("synthesize");
        assert_eq!(p.param_names, vec!["name".to_owned()]);
        assert_eq!(p.mode, ProcedureMode::Read);
        assert_eq!(p.signature.args.len(), 1);
    }

    #[test]
    fn from_declaration_defaults_to_read_when_mode_missing() {
        let mut decl = fixture_decl();
        decl.signature_json = "{}".to_owned();
        let p = SyntheticProcedurePlugin::from_declaration(&decl).expect("synthesize");
        assert_eq!(p.mode, ProcedureMode::Read);
        assert!(p.param_names.is_empty());
    }

    #[test]
    fn from_declaration_recognizes_write_mode() {
        let mut decl = fixture_decl();
        decl.signature_json = serde_json::json!({
            "arg_names": ["n"],
            "mode": "WRITE",
        })
        .to_string();
        let p = SyntheticProcedurePlugin::from_declaration(&decl).expect("synthesize");
        assert_eq!(p.mode, ProcedureMode::Write);
    }

    #[test]
    fn from_declaration_refuses_an_unknown_mode() {
        for mode in [serde_json::json!("wirte"), serde_json::json!(1)] {
            let mut decl = fixture_decl();
            decl.signature_json = serde_json::json!({"mode": mode}).to_string();
            assert!(SyntheticProcedurePlugin::from_declaration(&decl).is_err());
        }
    }

    #[test]
    fn from_declaration_errors_on_bad_signature_json() {
        let mut decl = fixture_decl();
        decl.signature_json = "not-json".to_owned();
        let result = SyntheticProcedurePlugin::from_declaration(&decl);
        assert!(result.is_err());
    }

    #[test]
    fn synthesizer_round_trips() {
        let synth = CypherProcedureSynthesizer::new();
        let plugin = synth.synthesize(&fixture_decl()).expect("synthesize");
        assert_eq!(plugin.signature().mode, ProcedureMode::Read);
    }
}
