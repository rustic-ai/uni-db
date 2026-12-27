// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The evaluator of generated columns a writer computes rows with.
//!
//! The column of an expression index (`CREATE INDEX .. ON (lower(n.email))`)
//! is filled by the writer on every route a vertex is written by. The writer
//! is below the expression language, so the database hands it this evaluator.

// Rust guideline compliant

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use uni_common::{Properties, Value};
use uni_cypher::ast::Expr;
use uni_plugin::PluginRegistry;
use uni_query_functions::custom_functions::CustomFunctionRegistry;
use uni_query_functions::row_eval::{self, RowEnv, missing_parameter};
use uni_store::runtime::writer::GeneratedColumns;

use crate::query::df_udfs_plugin::{find_plugin_scalar, invoke_plugin_scalar_row};

/// The custom functions of a database, shared with its executors.
type CustomFunctions = Arc<std::sync::RwLock<CustomFunctionRegistry>>;

/// Evaluates generated columns with the functions of one database.
pub struct GeneratedColumnEvaluator {
    plugins: Arc<PluginRegistry>,
    custom: CustomFunctions,
    /// The parsed expressions, by their text in the catalog.
    parsed: parking_lot::RwLock<HashMap<String, Arc<Expr>>>,
}

impl fmt::Debug for GeneratedColumnEvaluator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GeneratedColumnEvaluator")
            .field("parsed", &self.parsed.read().len())
            .finish_non_exhaustive()
    }
}

impl GeneratedColumnEvaluator {
    /// An evaluator that finds functions in `plugins`, then in `custom`.
    #[must_use]
    pub fn new(plugins: Arc<PluginRegistry>, custom: CustomFunctions) -> Self {
        Self {
            plugins,
            custom,
            parsed: parking_lot::RwLock::default(),
        }
    }

    fn parse(&self, expression: &str) -> Result<Arc<Expr>> {
        if let Some(parsed) = self.parsed.read().get(expression) {
            return Ok(Arc::clone(parsed));
        }
        let parsed = Arc::new(uni_cypher::parse_expression(expression).map_err(|e| {
            crate::typed_error::anyhow_with(
                format!("Failed to parse generation expression: {e}"),
                e,
            )
        })?);
        self.parsed
            .write()
            .insert(expression.to_owned(), Arc::clone(&parsed));
        Ok(parsed)
    }
}

impl GeneratedColumns for GeneratedColumnEvaluator {
    fn compute(&self, expression: &str, row: &Properties) -> Result<Value> {
        let expression = self.parse(expression)?;
        let env = VertexRow {
            functions: self,
            row,
        };
        let value = row_eval::eval(&expression, &env)?.into_owned();
        Ok(value)
    }
}

/// The properties of one vertex, each of them a variable: the catalog holds
/// `lower(n.email)` as `lower(email)`.
struct VertexRow<'a> {
    functions: &'a GeneratedColumnEvaluator,
    row: &'a Properties,
}

impl RowEnv for VertexRow<'_> {
    fn variable(&self, name: &str) -> Result<Cow<'_, Value>> {
        Ok(self
            .row
            .get(name)
            .map_or(Cow::Owned(Value::Null), Cow::Borrowed))
    }

    fn parameter(&self, name: &str) -> Result<Cow<'_, Value>> {
        // The column would depend on the statement that wrote the row.
        Err(missing_parameter(name))
    }

    fn other_function(&self, name: &str, args: &[&Value]) -> Option<Result<Value>> {
        if let Some(entry) = find_plugin_scalar(Some(&self.functions.plugins), name) {
            return Some(invoke_plugin_scalar_row(&entry, name, args));
        }
        // Not called under the lock: a function may register another.
        let custom = match self.functions.custom.read() {
            Ok(registry) => registry.get(name).cloned()?,
            Err(_) => return Some(Err(anyhow!("custom function registry lock poisoned"))),
        };
        let args: Vec<Value> = args.iter().map(|&arg| arg.clone()).collect();
        Some(custom(&args).map_err(|e| anyhow!("{e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn evaluator() -> GeneratedColumnEvaluator {
        let mut custom = CustomFunctionRegistry::new();
        custom.register(
            "twice".to_owned(),
            Arc::new(|args: &[Value]| {
                Ok(match args {
                    [Value::String(s)] => Value::String(format!("{s}{s}")),
                    _ => Value::Null,
                })
            }),
        );
        GeneratedColumnEvaluator::new(
            Arc::new(PluginRegistry::new()),
            Arc::new(std::sync::RwLock::new(custom)),
        )
    }

    #[test]
    fn a_property_is_a_variable_and_an_absent_one_null() {
        let columns = evaluator();
        let row = Properties::from([("email".to_owned(), Value::String("A@X".into()))]);
        let compute = |text: &str| columns.compute(text, &row).expect(text);
        assert_eq!(compute("lower(email)"), Value::String("a@x".into()));
        assert_eq!(compute("twice(email)"), Value::String("A@XA@X".into()));
        assert_eq!(compute("lower(name)"), Value::Null);
        // Again, from the parsed expression.
        assert_eq!(compute("lower(email)"), Value::String("a@x".into()));
    }

    #[test]
    fn a_parameter_or_an_unknown_function_is_an_error() {
        let columns = evaluator();
        for text in ["lower($email)", "no_such_function(email)", "lower("] {
            assert!(columns.compute(text, &Properties::new()).is_err(), "{text}");
        }
    }
}
