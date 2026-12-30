// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! uni.algo.allSimplePaths procedure implementation.

use crate::algo::algorithms::{AllSimplePaths, AllSimplePathsConfig};
use crate::algo::notices::Notices;
use crate::algo::procedure_template::{
    arg_string_list, arg_u64, err_stream, parse_vid_arg, req_u64, run_blocking_with_notices,
};
use crate::algo::procedures::{
    AlgoContext, AlgoProcedure, AlgoResultRow, ProcedureSignature, ValueType,
};
use crate::algo::{GraphProjection, ProjectionBuilder};
use anyhow::Result;
use futures::stream::BoxStream;
use serde_json::{Value, json};

pub struct AllSimplePathsProcedure;

impl AlgoProcedure for AllSimplePathsProcedure {
    fn name(&self) -> &str {
        "uni.algo.allSimplePaths"
    }

    fn signature(&self) -> ProcedureSignature {
        ProcedureSignature {
            args: vec![
                ("startNode", ValueType::Node),
                ("endNode", ValueType::Node),
                ("relationshipTypes", ValueType::List),
                ("maxLength", ValueType::Int),
            ],
            optional_args: vec![
                ("nodeLabels", ValueType::List, Value::Null),
                ("limit", ValueType::Int, json!(1000)),
            ],
            yields: vec![("path", ValueType::List)],
        }
    }

    fn wants_native_terminals(&self) -> bool {
        true
    }

    fn execute_with_native_terminals(
        &self,
        ctx: AlgoContext,
        args: Vec<Value>,
    ) -> BoxStream<'static, Result<AlgoResultRow>> {
        self.execute_with_notices(ctx, args, None, &Notices::default())
    }

    fn execute_with_notices(
        &self,
        ctx: AlgoContext,
        args: Vec<Value>,
        projection: Option<GraphProjection>,
        notices: &Notices,
    ) -> BoxStream<'static, Result<AlgoResultRow>> {
        if let Some(projection) = projection {
            return self.execute_with_projection(ctx, args, projection);
        }
        let signature = self.signature();
        let args = match signature.validate_args(self.name(), args) {
            Ok(a) => a,
            Err(e) => return err_stream(e),
        };

        // Parse every terminal up front; bad input now surfaces a clear
        // error instead of the old `unwrap_or(0)` / `unwrap()`.
        let (start_vid, end_vid, edge_types, max_len, node_labels, limit) = match (|| {
            let node_labels = if args[4].is_null() {
                Vec::new()
            } else {
                arg_string_list(&args, 4, "nodeLabels")?
            };
            Ok((
                parse_vid_arg(&args[0], "startNode")?,
                parse_vid_arg(&args[1], "endNode")?,
                arg_string_list(&args, 2, "relationshipTypes")?,
                arg_u64(&args, 3, "maxLength")? as usize,
                node_labels,
                // More than the platform can count bounds nothing.
                usize::try_from(req_u64(&args, 5, self.name(), "limit")?).unwrap_or(usize::MAX),
            ))
        })() {
            Ok(parsed) => parsed,
            Err(e) => return err_stream(e),
        };

        let notices = notices.clone();
        let stream = async_stream::try_stream! {
            let schema = ctx.storage.schema_manager().schema();

            if !node_labels.is_empty() {
                for label in &node_labels {
                    if schema.resolve_label(label).is_none() {
                        Err(anyhow::anyhow!("Label '{label}' not found{}", schema.label_hint(label)))?;
                    }
                }
            }
            for etype in &edge_types {
                if schema.resolve_edge_type(etype).is_none() {
                    Err(anyhow::anyhow!("Edge type '{etype}' not found{}", schema.edge_type_hint(etype)))?;
                }
            }

            let mut builder = ProjectionBuilder::new(ctx.storage.clone())
                .l0_manager(ctx.l0_manager.clone())
                .property_manager(ctx.property_manager.clone())
                .edge_types(&edge_types.iter().map(|s| s.as_str()).collect::<Vec<_>>());

            if !node_labels.is_empty() {
                builder = builder.node_labels(&node_labels.iter().map(|s| s.as_str()).collect::<Vec<_>>());
            }

            let projection = builder.build().await?;

            let config = AllSimplePathsConfig {
                source: start_vid,
                target: end_vid,
                max_depth: max_len,
                limit,
                min_depth: 0,
            };

            let result =
                run_blocking_with_notices::<AllSimplePaths>(projection, config, &notices).await?;

            for path in result.paths {
                let path_json: Vec<Value> = path.into_iter().map(|v| json!(v.as_u64())).collect();
                yield AlgoResultRow {
                    values: vec![
                        Value::Array(path_json),
                    ],
                };
            }
        };

        Box::pin(stream)
    }
}
