// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! uni.algo.allPairsShortestPath procedure implementation.

use crate::algo::algorithms::{Algorithm, AllPairsShortestPath, AllPairsShortestPathConfig};
use crate::algo::procedure_template::{GenericAlgoProcedure, GraphAlgoAdapter, negative_cycle};
use crate::algo::procedures::{AlgoResultRow, ValueType};
use anyhow::Result;
use serde_json::{Value, json};

pub struct AllPairsShortestPathAdapter;

impl GraphAlgoAdapter for AllPairsShortestPathAdapter {
    const NAME: &'static str = "uni.algo.allPairsShortestPath";
    type Algo = AllPairsShortestPath;

    fn specific_args() -> Vec<(&'static str, ValueType, Option<Value>)> {
        // Weighted shortest paths (Dijkstra per source) when given, hop
        // counts otherwise. A Cypher graphRef's `weightColumn` reaches the
        // same argument, so both graphRef forms agree.
        vec![("weightProperty", ValueType::String, Some(Value::Null))]
    }

    fn yields() -> Vec<(&'static str, ValueType)> {
        vec![
            ("sourceNodeId", ValueType::Int),
            ("targetNodeId", ValueType::Int),
            ("distance", ValueType::Float),
        ]
    }

    fn to_config(_args: Vec<Value>) -> Result<AllPairsShortestPathConfig> {
        Ok(AllPairsShortestPathConfig)
    }

    fn map_result(result: <Self::Algo as Algorithm>::Result) -> Result<Vec<AlgoResultRow>> {
        let result = result.map_err(|e| negative_cycle::<Self>(&e))?;
        Ok(result
            .distances
            .into_iter()
            .map(|(u, v, dist)| AlgoResultRow {
                values: vec![json!(u.as_u64()), json!(v.as_u64()), json!(dist)],
            })
            .collect())
    }

    fn weight_arg_index() -> Option<usize> {
        Some(0)
    }
}

pub type AllPairsShortestPathProcedure = GenericAlgoProcedure<AllPairsShortestPathAdapter>;
