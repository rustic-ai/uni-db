// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! uni.algo.elementaryCircuits procedure implementation.

use crate::algo::algorithms::{Algorithm, ElementaryCircuits, ElementaryCircuitsConfig};
use crate::algo::procedure_template::{GenericAlgoProcedure, GraphAlgoAdapter, req_u64};
use crate::algo::procedures::{AlgoResultRow, ValueType};
use anyhow::Result;
use serde_json::{Value, json};
use uni_common::options::{OptionError, OptionErrorKind};

pub struct ElementaryCircuitsAdapter;

impl GraphAlgoAdapter for ElementaryCircuitsAdapter {
    const NAME: &'static str = "uni.algo.elementaryCircuits";
    type Algo = ElementaryCircuits;

    fn specific_args() -> Vec<(&'static str, ValueType, Option<Value>)> {
        vec![
            ("limit", ValueType::Int, Some(json!(1000))),
            ("minLength", ValueType::Int, Some(json!(1))),
            ("maxLength", ValueType::Int, Some(json!(10))),
        ]
    }

    fn yields() -> Vec<(&'static str, ValueType)> {
        vec![("cycle", ValueType::List)]
    }

    fn to_config(args: Vec<Value>) -> Result<ElementaryCircuitsConfig> {
        let count = |i: usize, name: &str| -> Result<usize> {
            let value = req_u64(&args, i, Self::NAME, name)?;
            // More than the platform can count bounds nothing.
            Ok(usize::try_from(value).unwrap_or(usize::MAX))
        };
        let config = ElementaryCircuitsConfig {
            limit: count(0, "limit")?,
            min_length: count(1, "minLength")?,
            max_length: count(2, "maxLength")?,
        };
        if config.min_length > config.max_length {
            return Err(OptionError::new(
                Self::NAME,
                Some("minLength"),
                OptionErrorKind::OutOfRange,
                format!(
                    "option 'minLength' must be at most 'maxLength' ({}), got {}",
                    config.max_length, config.min_length
                ),
            )
            .into());
        }
        Ok(config)
    }

    fn map_result(result: <Self::Algo as Algorithm>::Result) -> Result<Vec<AlgoResultRow>> {
        Ok(result
            .cycles
            .into_iter()
            .map(|cycle| {
                let cycle_json: Vec<Value> = cycle.into_iter().map(|v| json!(v.as_u64())).collect();
                AlgoResultRow {
                    values: vec![Value::Array(cycle_json)],
                }
            })
            .collect())
    }
}

pub type ElementaryCircuitsProcedure = GenericAlgoProcedure<ElementaryCircuitsAdapter>;
