// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! uni.algo.harmonicCentrality procedure implementation.

use crate::algo::algorithms::{Algorithm, HarmonicCentrality, HarmonicCentralityConfig};
use crate::algo::procedure_template::{
    GenericAlgoProcedure, GraphAlgoAdapter, negative_weight, vid_pair_rows,
};
use crate::algo::procedures::{AlgoResultRow, ValueType};
use anyhow::Result;
use serde_json::Value;

pub struct HarmonicCentralityAdapter;

impl GraphAlgoAdapter for HarmonicCentralityAdapter {
    const NAME: &'static str = "uni.algo.harmonicCentrality";
    const READS_DISTANCES: bool = true;
    type Algo = HarmonicCentrality;

    fn specific_args() -> Vec<(&'static str, ValueType, Option<Value>)> {
        // Distances are weighted (Dijkstra) when the projection carries
        // weights; this argument is how a Native projection gets them.
        vec![("weightProperty", ValueType::String, Some(Value::Null))]
    }

    fn yields() -> Vec<(&'static str, ValueType)> {
        vec![("nodeId", ValueType::Int), ("centrality", ValueType::Float)]
    }

    fn to_config(_args: Vec<Value>) -> Result<HarmonicCentralityConfig> {
        Ok(HarmonicCentralityConfig {})
    }

    fn map_result(result: <Self::Algo as Algorithm>::Result) -> Result<Vec<AlgoResultRow>> {
        let result = result.map_err(|e| negative_weight::<Self>(&e))?;
        Ok(vid_pair_rows(result.scores))
    }

    fn weight_arg_index() -> Option<usize> {
        Some(0)
    }
}

pub type HarmonicCentralityProcedure = GenericAlgoProcedure<HarmonicCentralityAdapter>;
