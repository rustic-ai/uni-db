// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! uni.algo.diameter procedure implementation.

use crate::algo::algorithms::{Algorithm, Diameter, GraphMetricsConfig};
use crate::algo::procedure_template::{GenericAlgoProcedure, GraphAlgoAdapter, negative_cycle};
use crate::algo::procedures::{AlgoResultRow, ValueType};
use anyhow::Result;
use serde_json::{Value, json};

pub struct DiameterAdapter;

impl GraphAlgoAdapter for DiameterAdapter {
    const NAME: &'static str = "uni.algo.diameter";
    type Algo = Diameter;

    fn specific_args() -> Vec<(&'static str, ValueType, Option<Value>)> {
        vec![("weightProperty", ValueType::String, Some(Value::Null))]
    }

    fn yields() -> Vec<(&'static str, ValueType)> {
        // The ids of the nodes, as the other algorithms give a path.
        vec![("diameter", ValueType::Float), ("path", ValueType::List)]
    }

    fn to_config(_args: Vec<Value>) -> Result<GraphMetricsConfig> {
        Ok(GraphMetricsConfig {})
    }

    fn map_result(result: <Self::Algo as Algorithm>::Result) -> Result<Vec<AlgoResultRow>> {
        let result = result.map_err(|e| negative_cycle::<Self>(&e))?;
        let path: Vec<u64> = result.path.iter().map(|vid| vid.as_u64()).collect();
        Ok(vec![AlgoResultRow {
            values: vec![json!(result.diameter), json!(path)],
        }])
    }

    fn include_reverse() -> bool {
        false
    }

    fn weight_arg_index() -> Option<usize> {
        Some(0)
    }
}

pub type DiameterProcedure = GenericAlgoProcedure<DiameterAdapter>;
