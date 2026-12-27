// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `uni.sparse.query` — scored sparse-vector (SPLADE / learned-sparse) search.

use std::sync::Arc;
use std::sync::OnceLock;

use arrow_schema::DataType;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use datafusion::scalar::ScalarValue;
use uni_plugin::traits::procedure::{
    ArgNames, GraphReads, ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::traits::scalar::ArgType;
use uni_plugin::{FnError, PluginError, PluginRegistrar, QName, SideEffects};

use crate::procedures_plugin::host_args::{arg, arg_with_default, naming_arg};
use crate::procedures_plugin::vector::{fts_query_yields, run_search_procedure};
use crate::query::df_graph::search_procedures::run_sparse_query;

// Rust guideline compliant

fn signature() -> &'static ProcedureSignature {
    static SIG: OnceLock<ProcedureSignature> = OnceLock::new();
    SIG.get_or_init(|| ProcedureSignature {
        args: vec![
            naming_arg(
                "label",
                ArgType::Primitive(DataType::Utf8),
                ArgNames::Labels,
                "Vertex label to search.",
            ),
            arg(
                "property",
                ArgType::Primitive(DataType::Utf8),
                "Sparse-vector property name on the label.",
            ),
            arg(
                "query",
                ArgType::CypherValue,
                "Query sparse vector ({indices, values}).",
            ),
            arg(
                "k",
                ArgType::Primitive(DataType::Int64),
                "Number of top hits to return.",
            ),
            arg_with_default(
                "filter",
                ArgType::Primitive(DataType::Utf8),
                ScalarValue::Null,
                "Optional pushdown filter expression.",
            ),
            arg_with_default(
                "threshold",
                ArgType::Primitive(DataType::Float64),
                ScalarValue::Null,
                "Optional minimum dot-score threshold (post-filter).",
            ),
            arg_with_default(
                "options",
                ArgType::CypherValue,
                ScalarValue::Null,
                "Optional extra options map (e.g. over_fetch).",
            ),
        ],
        // Sparse scoring is a dot product (similarity), so like FTS there is no
        // `distance` column — only `score`/`rerank_score`.
        yields: fts_query_yields(),
        reads: GraphReads::Named,
        mode: ProcedureMode::Read,
        side_effects: SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Scored sparse-vector (SPLADE / learned-sparse) retrieval by dot product, \
               MVCC/L0-aware via exact re-scoring."
            .to_owned(),
    })
}

#[derive(Debug)]
struct SparseQueryProc;

impl ProcedurePlugin for SparseQueryProc {
    fn signature(&self) -> &ProcedureSignature {
        signature()
    }

    fn invoke(
        &self,
        ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        run_search_procedure(
            "uni.sparse.query",
            &ctx,
            args,
            signature(),
            |host, uni_args, yield_items, output_schema| async move {
                let target_properties = host.target_properties().clone();
                run_sparse_query(
                    &host,
                    &uni_args,
                    &yield_items,
                    &target_properties,
                    &output_schema,
                )
                .await
            },
        )
    }
}

/// Register `uni.sparse.query` into `r`.
///
/// # Errors
///
/// Returns [`PluginError::DuplicateRegistration`] if a qname is taken.
pub fn register_into(r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
    r.procedure(
        QName::new("uni", "sparse.query"),
        signature().clone(),
        Arc::new(SparseQueryProc),
    )?;
    Ok(())
}
