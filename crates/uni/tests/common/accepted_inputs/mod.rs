// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Inputs that used to be accepted and then ignored.
//!
//! Every input is honoured or refused with an error naming it. Each module
//! here pins one input that was taken and dropped: a builder setter nothing
//! read, a DDL option the planner never looked at, a modifier honoured on one
//! entry point only, a key a map parser skipped.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(accepted_inputs::)'

mod aggregate_routing_scope;
mod call_argument_functions;
mod config_durations;
mod copy_backup_options;
mod explain_function_names;
mod fulltext_tokenizer_options;
mod index_options;
mod locy_session_plugins;
mod open_create;
mod plugin_boundary_conversion;
mod plugin_scalar_argument_widening;
mod prepared_session_plugins;
mod row_evaluated_function_names;
mod schema_file;
mod schema_procedures;
mod session_plugin_entry_points;
mod session_timeouts;
mod small_inputs;
mod temporal_component_combinations;
mod temporal_point_map_keys;
mod unknown_function_names;
mod yield_columns;

/// The full text of an error and its causes, for substring assertions.
pub(crate) fn text(err: &impl std::fmt::Display) -> String {
    format!("{err:#}")
}
