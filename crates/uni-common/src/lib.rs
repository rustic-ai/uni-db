// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

pub mod api {
    pub mod carrier;
    pub mod error;
}

pub mod arrow_value;
pub mod config;
pub mod confined;
pub mod cypher_sum;
pub mod cypher_text;
pub mod cypher_value_codec;
pub mod datetime;
pub mod deadline;
pub mod locy;
pub mod muvera;
pub mod open_calls;
pub mod options;
pub mod params;
pub mod semantics;
pub mod statement_limits;
pub mod sync;
pub mod value;
pub mod vector_index_opts;

pub mod core {
    pub mod check_constraint;
    pub mod edge_type;
    pub mod fork;
    pub mod id;
    pub mod name_claims;
    pub mod names;
    pub mod schema;
    pub mod snapshot;
    pub mod stored;
    pub mod write_gate;
}

pub mod graph {
    pub mod simple_graph;
}

// Re-exports for convenience
pub use api::carrier::{Carried, CarriedError, carry, carry_boxed, into_error_box};
pub use api::error::{
    DeclaredTypeConflict, GRAPH_COMPUTE_INCOMPLETE_TAG, GraphComputeIncomplete,
    GraphComputeIncompleteReason, INVALID_OPTION_TAG, LocyIncomplete, LocyIncompleteReason,
    PARAMETER_MISSING_TAG, PLUGIN_STORAGE_READ_ONLY_TAG, PluginLimit, PluginRefusal,
    RESERVED_PROPERTY_TAG, Result, UNCOMMITTED_WRITES_TAG, UniError,
    model_calibration_not_registered_message,
};
pub use config::{
    CloudStorageConfig, CrdtDecodeMode, LimitOverride, PluginLimits, PluginRuntimeLimits,
    RuntimeLimits, UniConfig,
};
pub use core::edge_type::EdgeTypeId;
pub use core::fork::{
    ForkCheck, ForkId, ForkInfo, ForkRegistryFile, ForkState, ForkStatus, ForkTableCheck,
    SchemaDelta,
};
pub use core::id::{Eid, UniId, Vid};
pub use core::schema::{CrdtType, DataType, Schema};
pub use graph::simple_graph::SimpleGraph;
#[doc(inline)]
pub use params::Params;
pub use uni_btic;
pub use uni_sparse_vector;
#[doc(inline)]
pub use value::{
    Edge, FromValue, MAX_VALUE_DEPTH, Node, Path, TemporalType, TemporalValue, Value, cmp_i64_f64,
    f64_to_exact_i64, value_too_deep,
};

/// String-keyed property map using [`Value`] for type-preserving storage.
pub type Properties = std::collections::HashMap<String, Value>;
