// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! uni.algo.katzCentrality procedure implementation.

use crate::algo::algorithms::{Algorithm, KatzCentrality, KatzCentralityConfig};
use crate::algo::procedure_template::{
    GenericAlgoProcedure, GraphAlgoAdapter, opt_u64, vid_pair_rows,
};
use crate::algo::procedures::{AlgoResultRow, ValueType};
use anyhow::Result;
use serde_json::{Value, json};

pub struct KatzCentralityAdapter;

impl GraphAlgoAdapter for KatzCentralityAdapter {
    const NAME: &'static str = "uni.algo.katzCentrality";
    type Algo = KatzCentrality;

    fn specific_args() -> Vec<(&'static str, ValueType, Option<Value>)> {
        vec![
            ("alpha", ValueType::Float, Some(json!(0.1))),
            ("beta", ValueType::Float, Some(json!(1.0))),
            ("maxIterations", ValueType::Int, Some(json!(100))),
            ("tolerance", ValueType::Float, Some(json!(1e-6))),
            ("weightProperty", ValueType::String, Some(Value::Null)),
        ]
    }

    fn yields() -> Vec<(&'static str, ValueType)> {
        vec![("nodeId", ValueType::Int), ("score", ValueType::Float)]
    }

    fn to_config(args: Vec<Value>) -> Result<KatzCentralityConfig> {
        Ok(KatzCentralityConfig {
            alpha: args[0].as_f64().unwrap_or(0.1),
            beta: args[1].as_f64().unwrap_or(1.0),
            max_iterations: opt_u64(&args, 2, Self::NAME, "maxIterations")?.unwrap_or(100) as usize,
            tolerance: args[3].as_f64().unwrap_or(1e-6),
        })
    }

    fn map_result(result: <Self::Algo as Algorithm>::Result) -> Result<Vec<AlgoResultRow>> {
        Ok(vid_pair_rows(result.scores))
    }

    fn include_reverse() -> bool {
        false
    }

    fn weight_arg_index() -> Option<usize> {
        Some(4)
    }
}

pub type KatzCentralityProcedure = GenericAlgoProcedure<KatzCentralityAdapter>;
