// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! uni.algo.betweenness procedure implementation.

use crate::algo::algorithms::{Algorithm, Betweenness, BetweennessConfig};
use crate::algo::procedure_template::{
    GenericAlgoProcedure, GraphAlgoAdapter, opt_u64, vid_pair_rows,
};
use crate::algo::procedures::{AlgoResultRow, ValueType};
use anyhow::Result;
use serde_json::{Value, json};
use uni_common::options::{OptionError, OptionErrorKind};

pub struct BetweennessAdapter;

impl GraphAlgoAdapter for BetweennessAdapter {
    const NAME: &'static str = "uni.algo.betweenness";
    type Algo = Betweenness;

    fn specific_args() -> Vec<(&'static str, ValueType, Option<Value>)> {
        vec![
            ("normalize", ValueType::Bool, Some(json!(true))),
            ("samplingSize", ValueType::Int, Some(Value::Null)),
        ]
    }

    fn yields() -> Vec<(&'static str, ValueType)> {
        vec![("nodeId", ValueType::Int), ("score", ValueType::Float)]
    }

    fn to_config(args: Vec<Value>) -> Result<BetweennessConfig> {
        let sampling_size = opt_u64(&args, 1, Self::NAME, "samplingSize")?;
        if sampling_size == Some(0) {
            // No source node: every score was 0.
            return Err(OptionError::new(
                Self::NAME,
                Some("samplingSize"),
                OptionErrorKind::OutOfRange,
                "option 'samplingSize' must be at least 1, or null for every node; got 0",
            )
            .into());
        }
        Ok(BetweennessConfig {
            normalize: args[0].as_bool().unwrap_or(true),
            sampling_size: sampling_size.map(|v| v as usize),
        })
    }

    fn map_result(result: <Self::Algo as Algorithm>::Result) -> Result<Vec<AlgoResultRow>> {
        Ok(vid_pair_rows(result.scores))
    }
}

pub type BetweennessProcedure = GenericAlgoProcedure<BetweennessAdapter>;
