// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! uni.algo.labelPropagation procedure implementation.

use crate::algo::algorithms::{Algorithm, LabelPropagation, LabelPropagationConfig};
use crate::algo::procedure_template::{
    GenericAlgoProcedure, GraphAlgoAdapter, opt_u64, req_u64, vid_pair_rows,
};
use crate::algo::procedures::{AlgoResultRow, ValueType};
use anyhow::Result;
use serde_json::{Value, json};

/// Why `write` / `writeProperty` are refused, and what to do instead.
const WRITE_REFUSAL: &str = "algorithms are read-only and write nothing back; persist the \
    result with CALL uni.algo.labelPropagation(...) YIELD nodeId, communityId \
    MATCH (n) WHERE id(n) = nodeId SET n.<prop> = communityId";

pub struct LabelPropagationAdapter;

impl GraphAlgoAdapter for LabelPropagationAdapter {
    const NAME: &'static str = "uni.algo.labelPropagation";
    type Algo = LabelPropagation;

    fn specific_args() -> Vec<(&'static str, ValueType, Option<Value>)> {
        vec![
            ("maxIterations", ValueType::Int, Some(json!(10))),
            // Optional RNG seed; null => deterministic default seed.
            ("seed", ValueType::Int, Some(Value::Null)),
        ]
    }

    fn yields() -> Vec<(&'static str, ValueType)> {
        vec![("nodeId", ValueType::Int), ("communityId", ValueType::Int)]
    }

    fn to_config(args: Vec<Value>) -> Result<LabelPropagationConfig> {
        Ok(LabelPropagationConfig {
            max_iterations: req_u64(&args, 0, Self::NAME, "maxIterations")? as usize,
            seed: opt_u64(&args, 1, Self::NAME, "seed")?,
        })
    }

    fn refused_keys() -> &'static [(&'static str, &'static str)] {
        &[("write", WRITE_REFUSAL), ("writeProperty", WRITE_REFUSAL)]
    }

    fn map_result(result: <Self::Algo as Algorithm>::Result) -> Result<Vec<AlgoResultRow>> {
        Ok(vid_pair_rows(result.communities))
    }
}

pub type LabelPropagationProcedure = GenericAlgoProcedure<LabelPropagationAdapter>;
