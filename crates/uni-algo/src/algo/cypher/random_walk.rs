// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! uni.algo.randomWalk procedure implementation.

use crate::algo::algorithms::{Algorithm, RandomWalk, RandomWalkConfig};
use crate::algo::procedure_template::{
    GenericAlgoProcedure, GraphAlgoAdapter, arg_f64_where, negative_weight, opt_u64, parse_vid_arg,
};
use crate::algo::procedures::{AlgoResultRow, ValueType};
use anyhow::{Result, anyhow};
use serde_json::{Value, json};
use uni_common::core::id::Vid;

pub struct RandomWalkAdapter;

impl GraphAlgoAdapter for RandomWalkAdapter {
    const NAME: &'static str = "uni.algo.randomWalk";
    type Algo = RandomWalk;

    fn specific_args() -> Vec<(&'static str, ValueType, Option<Value>)> {
        vec![
            ("walkLength", ValueType::Int, Some(json!(5))),
            ("walksPerNode", ValueType::Int, Some(json!(1))),
            ("startNodes", ValueType::List, Some(Value::Null)),
            // node2vec second-order bias: p (returnFactor) / q (inOutFactor).
            // Both 1.0 => unbiased first-order walk.
            ("returnFactor", ValueType::Float, Some(json!(1.0))),
            ("inOutFactor", ValueType::Float, Some(json!(1.0))),
            // Optional RNG seed; null => deterministic default seed.
            ("seed", ValueType::Int, Some(Value::Null)),
            // Steps are weighted by edge weight when the projection carries
            // weights.
            ("weightProperty", ValueType::String, Some(Value::Null)),
        ]
    }

    fn yields() -> Vec<(&'static str, ValueType)> {
        vec![("path", ValueType::List)]
    }

    fn to_config(args: Vec<Value>) -> Result<RandomWalkConfig> {
        let walk_length = opt_u64(&args, 0, Self::NAME, "walkLength")?.unwrap_or(5) as usize;
        let walks_per_node = opt_u64(&args, 1, Self::NAME, "walksPerNode")?.unwrap_or(1) as usize;

        let start_nodes = if args[2].is_null() {
            Vec::new()
        } else {
            let list = args[2]
                .as_array()
                .ok_or_else(|| anyhow!("`startNodes` must be a list of node ids"))?;
            // A dropped bad entry used to shrink the list; an all-bad list became
            // empty, which downstream means "start from every node" — so
            // randomWalk(startNodes: ['abc']) walked the whole graph.
            list.iter()
                .enumerate()
                .map(|(i, val)| parse_vid_arg(val, &format!("startNodes[{i}]")))
                .collect::<Result<Vec<Vid>>>()?
        };

        // The walk divides by both.
        let bias = |i: usize, name: &str| match args.get(i) {
            None | Some(Value::Null) => Ok(1.0),
            Some(_) => arg_f64_where(&args, i, Self::NAME, name, "greater than 0", |b| b > 0.0),
        };
        let return_param = bias(3, "returnFactor")?;
        let in_out_param = bias(4, "inOutFactor")?;
        let seed = opt_u64(&args, 5, Self::NAME, "seed")?;

        Ok(RandomWalkConfig {
            walk_length,
            walks_per_node,
            start_nodes,
            return_param,
            in_out_param,
            seed,
        })
    }

    fn map_result(result: <Self::Algo as Algorithm>::Result) -> Result<Vec<AlgoResultRow>> {
        let result = result.map_err(|e| negative_weight::<Self>(&e))?;
        Ok(result
            .walks
            .into_iter()
            .map(|walk| {
                let path: Vec<Value> = walk.iter().map(|v| json!(v.as_u64())).collect();
                AlgoResultRow {
                    values: vec![Value::Array(path)],
                }
            })
            .collect())
    }

    fn weight_arg_index() -> Option<usize> {
        Some(6)
    }
}

pub type RandomWalkProcedure = GenericAlgoProcedure<RandomWalkAdapter>;

#[cfg(test)]
mod tests {
    use super::*;

    fn args(start_nodes: Value) -> Vec<Value> {
        vec![
            json!(5),
            json!(1),
            start_nodes,
            json!(1.0),
            json!(1.0),
            Value::Null,
        ]
    }

    #[test]
    fn bad_start_node_errors_instead_of_walking_the_whole_graph() {
        // A2: a dropped entry left an empty start list, which downstream means
        // "start from every node" — so startNodes:['abc'] walked the whole graph.
        let cfg = RandomWalkAdapter::to_config(args(json!([3, "5"])))
            .expect("valid start nodes must parse");
        assert_eq!(cfg.start_nodes, vec![Vid::from(3u64), Vid::from(5u64)]);

        let err = RandomWalkAdapter::to_config(args(json!(["abc"])))
            .expect_err("an unparsable startNodes entry must error");
        assert!(
            err.to_string().contains("startNodes[0]"),
            "error must name the offending entry: {err}"
        );

        // A single bad entry among good ones must not be silently dropped either.
        let err = RandomWalkAdapter::to_config(args(json!([3, "abc"])))
            .expect_err("one bad entry must error");
        assert!(
            err.to_string().contains("startNodes[1]"),
            "error must name the offending index: {err}"
        );

        // null still means "no explicit start nodes".
        let cfg = RandomWalkAdapter::to_config(args(Value::Null)).expect("null is allowed");
        assert!(cfg.start_nodes.is_empty());
    }
}
