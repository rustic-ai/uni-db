// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! uni.algo.kCore procedure implementation.

use crate::algo::algorithms::{Algorithm, KCore, KCoreConfig};
use crate::algo::procedure_template::{
    GenericAlgoProcedure, GraphAlgoAdapter, opt_u64, vid_pair_rows,
};
use crate::algo::procedures::{AlgoResultRow, ValueType};
use anyhow::Result;
use serde_json::Value;

pub struct KCoreAdapter;

impl GraphAlgoAdapter for KCoreAdapter {
    const NAME: &'static str = "uni.algo.kCore";
    type Algo = KCore;

    fn specific_args() -> Vec<(&'static str, ValueType, Option<Value>)> {
        vec![("k", ValueType::Int, Some(Value::Null))]
    }

    fn yields() -> Vec<(&'static str, ValueType)> {
        vec![("nodeId", ValueType::Int), ("coreNumber", ValueType::Int)]
    }

    fn to_config(args: Vec<Value>) -> Result<KCoreConfig> {
        Ok(KCoreConfig {
            k: opt_u64(&args, 0, Self::NAME, "k")?.map(|v| v as usize),
        })
    }

    fn map_result(result: <Self::Algo as Algorithm>::Result) -> Result<Vec<AlgoResultRow>> {
        Ok(vid_pair_rows(result.core_numbers))
    }
}

pub type KCoreProcedure = GenericAlgoProcedure<KCoreAdapter>;
