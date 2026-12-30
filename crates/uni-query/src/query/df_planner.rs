// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Hybrid physical planner for DataFusion integration.
//!
//! This module provides [`HybridPhysicalPlanner`], which converts Cypher's
//! [`LogicalPlan`] into a DataFusion [`ExecutionPlan`] tree. The "hybrid" nature
//! refers to the mix of:
//!
//! - **Custom graph operators**: `GraphScanExec`, `GraphTraverseExec`, `GraphShortestPathExec`
//! - **Native DataFusion operators**: `FilterExec`, `AggregateExec`, `SortExec`, etc.
//!
//! # Architecture
//!
//! ```text
//! LogicalPlan (Cypher)
//!        │
//!        ▼
//! ┌────────────────────┐
//! │HybridPhysicalPlanner│
//! │                    │
//! │ Graph ops → Custom │
//! │ Rel ops → DataFusion│
//! └────────────────────┘
//!        │
//!        ▼
//! ExecutionPlan (DataFusion)
//! ```
//!
//! # Expression Translation
//!
//! Cypher expressions are translated to DataFusion expressions using
//! [`cypher_expr_to_df`] from the `df_expr` module.

use crate::query::df_expr::{TranslationContext, VariableKind, cypher_expr_to_df};
use crate::query::df_graph::ReadSetRecordingExec;
use crate::query::df_graph::apply::value_to_single_row_array;
use crate::query::df_graph::bind_fixed_path::BindFixedPathExec;
use crate::query::df_graph::bind_zero_length_path::BindZeroLengthPathExec;
use crate::query::df_graph::catalog_scan::{CatalogEdgeScanExec, edge_properties};
use crate::query::df_graph::common::{
    identified_by, is_identity_column, labels_data_type, owner_of_engine_column,
};
use crate::query::df_graph::edge_source_scan::EdgeSourceScanExec;
use crate::query::df_graph::mutation_common::{
    MutationKind, extended_schema_for_new_vars, new_create_exec, new_merge_exec,
};
use crate::query::df_graph::mutation_delete::new_delete_exec;
use crate::query::df_graph::mutation_remove::new_remove_exec;
use crate::query::df_graph::mutation_set::new_set_exec;
use crate::query::df_graph::recursive_cte::RecursiveCTEExec;
use crate::query::df_graph::scan::schemaless_l0_prefilter;
use crate::query::df_graph::shortest_path::{Expansion, reached_column};
use crate::query::df_graph::traverse::QppStepFilterSpec;
use crate::query::df_graph::traverse::{
    GraphVariableLengthTraverseExec, GraphVariableLengthTraverseMainExec,
};
use crate::query::df_graph::unwind::field_cell_value;
use crate::query::df_graph::{
    GraphApplyExec, GraphExecutionContext, GraphExtIdLookupExec, GraphProcedureCallExec,
    GraphScanExec, GraphShortestPathExec, GraphTraverseExec, GraphTraverseMainExec,
    GraphUnwindExec, GraphVectorKnnExec, L0Context, MutationContext, MutationExec,
    OptionalFilterExec, VirtualEdges,
};
use crate::query::planner::{
    COL_FWD, ImportKind, LogicalPlan, STRUCT_ONLY_SENTINEL, WITH_PASSTHROUGH_SENTINEL,
    collect_properties_from_plan, projection_columns, reconcile_passthrough_properties,
};
use anyhow::{Result, anyhow};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::array::RecordBatch;
use datafusion::common::JoinType;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr as DfExpr, SortExpr as DfSortExpr};
use datafusion::physical_expr::{create_physical_expr, create_physical_sort_exprs};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::NestedLoopJoinExec;
use datafusion::physical_plan::limit::LocalLimitExec;
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::udaf::AggregateFunctionExpr;
use datafusion::physical_plan::union::UnionExec;
use datafusion::prelude::SessionContext;
use parking_lot::RwLock;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use uni_algo::algo::AlgorithmRegistry;
use uni_common::Value;
use uni_common::core::schema::{PropertyMeta, Schema as UniSchema};
use uni_common::semantics::{KeyDomain, key_domain};
use uni_cypher::ast::{
    CypherLiteral, Direction as AstDirection, Expr, Pattern, PatternElement, SortItem,
};
use uni_cypher::visit::{reads_of, unbound_name};
use uni_query_functions::row_eval;
use uni_store::runtime::l0::L0Buffer;
use uni_store::runtime::property_manager::PropertyManager;
use uni_store::storage::direction::Direction;
use uni_store::storage::manager::StorageManager;
use uni_xervo::runtime::ModelRuntime;

/// An aggregate function expression paired with its optional filter.
type PhysicalAggregate = (
    Arc<AggregateFunctionExpr>,
    Option<Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
);

/// Hybrid physical planner that produces DataFusion ExecutionPlan trees.
///
/// Routes graph operations to custom `ExecutionPlan` implementations
/// and relational operations to native DataFusion operators.
///
/// # Example
///
/// ```ignore
/// let planner = HybridPhysicalPlanner::new(
///     session_ctx,
///     storage,
///     l0,
///     property_manager,
///     schema,
///     params,
/// );
///
/// let execution_plan = planner.plan(&logical_plan)?;
/// ```
pub struct HybridPhysicalPlanner {
    /// DataFusion session context.
    session_ctx: Arc<RwLock<SessionContext>>,

    /// Storage manager for dataset access.
    storage: Arc<StorageManager>,

    /// Graph execution context for custom operators.
    graph_ctx: Arc<GraphExecutionContext>,

    /// Schema for label/edge type lookups.
    schema: Arc<UniSchema>,

    /// Last flush version for staleness detection.
    last_flush_version: AtomicU64,

    /// Query parameters for expression translation.
    params: uni_common::Params,

    /// Correlated outer values from Apply input rows (for subquery correlation).
    /// These take precedence over parameters during variable resolution to prevent
    /// YIELD columns from shadowing user query parameters.
    outer_values: HashMap<String, uni_common::Value>,

    /// Mutation context for write operations (CREATE, SET, REMOVE, DELETE).
    /// Present only when the query contains write clauses.
    mutation_ctx: Option<Arc<MutationContext>>,

    /// Entity variable names from outer scopes, threaded through for nested EXISTS
    /// so the expression compiler can distinguish fresh pattern bindings from
    /// correlated references.
    outer_entity_vars: HashSet<String>,

    /// The enclosing row a correlated subquery body runs against, as one
    /// row. A [`LogicalPlan::OuterRow`] import bound to a node or a
    /// relationship is planned from its columns (see [`Self::with_outer_row`]).
    outer_row: Option<datafusion::arrow::array::RecordBatch>,

    /// Plugin registry used to resolve Locy aggregates (and other plugin
    /// surfaces) at plan time. Defaults to a process-wide registry pre-loaded
    /// with the built-ins from `uni-plugin-builtin`; replace with
    /// [`Self::with_plugin_registry`] to use a host-supplied registry.
    plugin_registry: Arc<uni_plugin::PluginRegistry>,

    /// Whether the node being planned may ignore row multiplicity.
    ///
    /// Set at the root by [`LogicalPlan::MultiplicityInsensitive`], and below
    /// `Distinct` and multiplicity-insensitive aggregates; passed through only
    /// by operators that preserve the set of distinct rows (see
    /// [`Self::plan_internal`]). A variable-length traversal with no bound
    /// variable reads it to choose reachability over per-path enumeration.
    multiplicity_insensitive: AtomicBool,
}

/// Whether the constant operand of an indexed point lookup can be handed to
/// Lance against a column of `column_type` without changing its meaning.
///
/// `resolved` is a property-first predicate with parameters already
/// substituted (`n.p = lit` or `n.p IN [lit, …]`). Lance coerces the literal to
/// the column's Arrow type and errors when it cannot, so `n.x = 41.5` on an INT
/// column failed the query instead of returning no rows. Only operands whose
/// coercion is exact are accepted: an integer for an integer column, an
/// integer of magnitude at most 2^53 or a float for a float column, a string
/// for a string column, a boolean for a boolean column. A float operand must
/// also be finite and non-zero (see the float arm). A NULL operand matches
/// nothing under either semantics and is left to the outer filter. Columns of
/// any other type keep the previous behavior.
fn index_operand_fits_column(
    resolved: &Expr,
    column_type: Option<&uni_common::core::schema::DataType>,
) -> bool {
    use uni_common::core::schema::DataType as T;
    let fits = |operand: &Expr| -> bool {
        let Expr::Literal(lit) = operand else {
            return false;
        };
        match (column_type, lit) {
            (_, CypherLiteral::Null) => false,
            (Some(T::Int32 | T::Int64), lit) => matches!(lit, CypherLiteral::Integer(_)),
            // A zero operand is never pushed: Cypher's `-0.0 = 0.0` holds, but
            // the storage filter compares by IEEE total order, so `f = 0`
            // would drop the stored `-0.0` row before the residual sees it.
            (Some(T::Float32 | T::Float64), CypherLiteral::Integer(i)) => {
                *i != 0 && i.unsigned_abs() <= 1_u64 << 53
            }
            // A non-finite float has no SQL literal (`NaN` and `inf` parse as
            // column names), and a zero cannot be spelled with its sign
            // (`-0.0` renders as `-0`, an integer, i.e. `+0.0`) — nor would
            // either sign select both zeros under the storage filter's total
            // order (see the integer arm).
            (Some(T::Float32 | T::Float64), CypherLiteral::Float(f)) => f.is_finite() && *f != 0.0,
            (Some(T::Float32 | T::Float64), _) => false,
            (Some(T::String), lit) => matches!(lit, CypherLiteral::String(_)),
            (Some(T::Bool), lit) => matches!(lit, CypherLiteral::Bool(_)),
            // A nested column (DATETIME, a point, a list) or an opaque binary
            // one (JSON, DURATION, BTIC) has no literal Lance can coerce a
            // Cypher value to with the same meaning; such a property is
            // served, when at all, through an index key.
            (Some(t), _) if t.to_arrow().is_nested() || is_binary_arrow(&t.to_arrow()) => false,
            _ => true,
        }
    };
    match resolved {
        Expr::BinaryOp { right, .. } => fits(right),
        Expr::In { list, .. } => match list.as_ref() {
            Expr::List(items) => items.iter().all(fits),
            _ => false,
        },
        _ => false,
    }
}

/// Whether `dt` is a binary Arrow type: how JSON, DURATION and BTIC
/// properties are stored.
fn is_binary_arrow(dt: &arrow_schema::DataType) -> bool {
    matches!(
        dt,
        arrow_schema::DataType::Binary
            | arrow_schema::DataType::LargeBinary
            | arrow_schema::DataType::BinaryView
            | arrow_schema::DataType::FixedSizeBinary(_)
    )
}

/// The string `variable.ext_id` is required to equal, if some conjunct of
/// `filter` pins it to a literal or a string parameter.
fn ext_id_equality(
    filter: Option<&Expr>,
    variable: &str,
    params: &uni_common::Params,
) -> Option<String> {
    let filter = filter?;
    if let Expr::BinaryOp { left, op, right } = filter {
        match op {
            uni_cypher::ast::BinaryOp::And => {
                return ext_id_equality(Some(left), variable, params)
                    .or_else(|| ext_id_equality(Some(right), variable, params));
            }
            uni_cypher::ast::BinaryOp::Eq => {
                let is_ext_id = |e: &Expr| {
                    matches!(e, Expr::Property(base, key)
                        if key == "ext_id" && matches!(base.as_ref(), Expr::Variable(v) if v == variable))
                };
                let string_of = |e: &Expr| match e {
                    Expr::Literal(CypherLiteral::String(s)) => Some(s.clone()),
                    Expr::Parameter(name) => match params.get(name) {
                        Some(uni_common::Value::String(s)) => Some(s.clone()),
                        _ => None,
                    },
                    _ => None,
                };
                if is_ext_id(left) {
                    return string_of(right);
                }
                if is_ext_id(right) {
                    return string_of(left);
                }
            }
            _ => {}
        }
    }
    None
}

/// Whether `expr` is built only from literals, list literals and map literals —
/// the shapes `GraphUnwindExec` evaluates itself, and the only ones whose
/// element type it can infer natively.
fn is_constant_literal(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) => true,
        Expr::List(items) => items.iter().all(is_constant_literal),
        Expr::Map(entries) => entries.iter().all(|(_, v)| is_constant_literal(v)),
        _ => false,
    }
}

/// Whether `expr` is a `sum(...)` aggregate.
fn is_sum_aggregate(expr: &Expr) -> bool {
    matches!(expr, Expr::FunctionCall { name, window_spec: None, .. } if name.eq_ignore_ascii_case("sum"))
}

/// `sum_column`, with NULL replaced by a zero of its type.
///
/// Cypher's `sum` over no non-null value is 0, like `count`;
/// DataFusion's, following SQL, is NULL. A NULL there also spread: `sum(x) +
/// 1` was NULL and `WHERE sum(x) < 10` dropped the group. The Cypher-value sum
/// (`CypherSumUdaf`) and the row executor's accumulator already return 0.
fn sum_of_nothing_is_zero(
    sum_column: Arc<dyn datafusion::physical_expr::PhysicalExpr>,
    data_type: &DataType,
) -> Result<Arc<dyn datafusion::physical_expr::PhysicalExpr>> {
    use datafusion::common::ScalarValue;
    let zero = match data_type {
        DataType::Int64 => ScalarValue::Int64(Some(0)),
        DataType::Float64 => ScalarValue::Float64(Some(0.0)),
        DataType::LargeBinary => ScalarValue::LargeBinary(Some(
            uni_common::cypher_value_codec::encode(&uni_common::Value::Int(0)),
        )),
        // Decimal or another type `sum` was not expected to produce: left as is.
        _ => return Ok(sum_column),
    };
    Ok(Arc::new(
        datafusion::physical_expr::expressions::CaseExpr::try_new(
            None,
            vec![(
                datafusion::physical_expr::expressions::is_null(Arc::clone(&sum_column))?,
                datafusion::physical_expr::expressions::lit(zero),
            )],
            Some(sum_column),
        )?,
    ))
}

/// The arguments of `lag` or `lead` with a default that keeps its type.
///
/// DataFusion casts the default to the column's type, which made 0.5 an integer
/// 0, `true` a 1 and a text an error. Where the types differ, both become Cypher
/// values, as the branches of a `CASE` do.
///
/// # Errors
///
/// If the default cannot be evaluated.
fn keep_type_of_default(
    args: &mut [Arc<dyn datafusion::physical_expr::PhysicalExpr>],
    schema: &Schema,
) -> Result<()> {
    use crate::query::df_graph::expr_compiler::as_cypher_value;
    let [column, _, default] = args else {
        return Ok(());
    };
    *default = evaluated_constant(default)?;
    let column_type = column.data_type(schema)?;
    let default_type = default.data_type(schema)?;
    if column_type == default_type || column_type.is_null() || default_type.is_null() {
        return Ok(());
    }
    *column = as_cypher_value(Arc::clone(column), schema)?;
    *default = evaluated_constant(&as_cypher_value(Arc::clone(default), schema)?)?;
    Ok(())
}

/// `expr`, which reads no column, as a literal. A null has the type `Null`.
///
/// # Errors
///
/// If `expr` cannot be evaluated.
fn evaluated_constant(
    expr: &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
) -> Result<Arc<dyn datafusion::physical_expr::PhysicalExpr>> {
    use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
    use datafusion::common::ScalarValue;
    use datafusion::physical_expr::expressions::lit;
    let row = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    let value = ScalarValue::try_from_array(&expr.evaluate(&row)?.into_array(1)?, 0)?;
    Ok(lit(if value.is_null() {
        ScalarValue::Null
    } else {
        value
    }))
}

/// Tags each row entering an `OPTIONAL MATCH` with a unique id, when this
/// traversal is the clause's first hop.
///
/// The first hop is the one whose input binds none of the clause's own
/// variables; later hops see rows the clause has already fanned out, which must
/// keep the id assigned at entry. See `df_graph::optional_source`.
fn tag_optional_source(
    input: Arc<dyn ExecutionPlan>,
    optional: bool,
    optional_pattern_vars: &HashSet<String>,
) -> Arc<dyn ExecutionPlan> {
    let enters_clause = optional
        && !input.schema().fields().iter().any(|f| {
            crate::query::df_graph::traverse::is_optional_column_for_vars(
                f.name(),
                optional_pattern_vars,
            )
        });
    if enters_clause {
        Arc::new(crate::query::df_graph::optional_source::OptionalSourceRowIdExec::new(input))
    } else {
        input
    }
}

/// The input of a shortest path search, one end of which any node may be.
///
/// The logical plan crosses the rows that bind the one end with a scan of every
/// node for the other. The search finds the nodes it reaches by itself, so the
/// product is not built.
struct OpenEnd<'a> {
    /// The rows that bind the other end.
    rows: LogicalPlan,
    /// The scan of every node.
    nodes: &'a LogicalPlan,
    /// Which end `rows` bind.
    expansion: Expansion,
}

impl<'a> OpenEnd<'a> {
    /// The open end of the search over `input`, if it has one.
    ///
    /// A scan with a filter is none: it may leave few nodes, and a search for
    /// those stops when it has found them. Of two open ends it is the target.
    fn of(input: &'a LogicalPlan, source: &str, target: &str) -> Option<Self> {
        // The rows keep what they carry; the scan of nodes reads what is asked
        // of it and needs no narrowing.
        if let LogicalPlan::DropColumns { input, unread } = input {
            let mut end = Self::of(input, source, target)?;
            end.rows = LogicalPlan::DropColumns {
                input: Box::new(end.rows),
                unread: unread.clone(),
            };
            return Some(end);
        }
        let LogicalPlan::CrossJoin { left, right } = input else {
            return None;
        };
        let every_node = |plan: &LogicalPlan, end: &str| matches!(plan, LogicalPlan::ScanAll { variable, filter: None, .. } if variable == end);
        if source == target {
            return None;
        }
        if every_node(right, target) {
            return Some(Self {
                rows: (**left).clone(),
                nodes: right,
                expansion: Expansion::FromSource,
            });
        }
        if every_node(right, source) {
            return Some(Self {
                rows: (**left).clone(),
                nodes: right,
                expansion: Expansion::FromTarget,
            });
        }
        // The source is scanned first, so a scan of the target lies above it.
        if every_node(left, source) {
            return Some(Self {
                rows: (**right).clone(),
                nodes: left,
                expansion: Expansion::FromTarget,
            });
        }
        let (entering, unread) = match &**left {
            LogicalPlan::DropColumns { input, unread } => (&**input, Some(unread)),
            entering => (entering, None),
        };
        match entering {
            LogicalPlan::CrossJoin {
                left: rows,
                right: nodes,
            } if every_node(nodes, source) => {
                let mut rows = (**rows).clone();
                if let Some(unread) = unread {
                    rows = LogicalPlan::DropColumns {
                        input: Box::new(rows),
                        unread: unread.clone(),
                    };
                }
                Some(Self {
                    rows: LogicalPlan::CrossJoin {
                        left: Box::new(rows),
                        right: right.clone(),
                    },
                    nodes,
                    expansion: Expansion::FromTarget,
                })
            }
            _ => None,
        }
    }
}

/// Whether an aggregate's result is unchanged by duplicate input rows.
///
/// True for any `DISTINCT` aggregate and for `min` / `max`; an aggregate with
/// no function (a bare grouping) is trivially insensitive. `count(*)`, `sum`,
/// `avg` and a non-DISTINCT `collect` all see every duplicate.
fn aggregate_ignores_multiplicity(expr: &Expr) -> bool {
    match expr {
        Expr::FunctionCall { name, distinct, .. } => {
            *distinct || name.eq_ignore_ascii_case("min") || name.eq_ignore_ascii_case("max")
        }
        _ => false,
    }
}

/// The identity column of a relationship, never a property of a node.
///
/// Property requirements are kept per name, so a node that shares its name with
/// a relationship elsewhere in the statement finds that one's `_eid` among its
/// own. Read as a property it became a NULL `n._eid` column, which relationship
/// uniqueness and `OPTIONAL MATCH` take for an edge id.
///
/// A step's target list leaves out [`NODE_IDENTITY`] too: the step emits that
/// column itself, and a second, NULL one of the same name nulled the node when
/// an `OPTIONAL MATCH` walked back to it.
const EDGE_IDENTITY: &str = "_eid";

/// The identity column of a node, never a property of a relationship; see
/// [`EDGE_IDENTITY`]. A NULL `r._vid` told an `OPTIONAL MATCH` that it had not
/// matched.
const NODE_IDENTITY: &str = "_vid";

/// Whether what a statement needs of a relationship is a property to read.
///
/// The step emits the relationship's identity itself. Asked for as a property
/// too, by the check that a reused `r` is the same one, it made a second and
/// NULL `r._eid` column, and a write clause reading its rows by column name
/// failed on it.
fn is_edge_property(needed: &str) -> bool {
    !matches!(
        needed,
        "*" | STRUCT_ONLY_SENTINEL | EDGE_IDENTITY | NODE_IDENTITY
    )
}

/// The columns of `row`, an outer row, as a scan would give its `entities`.
///
/// An entity the enclosing statement has written is one encoded value, with
/// its identity beside it: it has no column for a property, and its labels or
/// type are encoded too. One the statement hands on whole, as `COUNT { WITH n AS
/// m .. }` does, holds in its struct the properties nothing reads by name out
/// there. A subquery body reads a node or relationship by columns, so those it
/// needs (`all_properties`) and the row lacks are taken off the value.
///
/// # Errors
///
/// Fails if a cell cannot be read, or its new column cannot hold it.
fn with_written_properties(
    row: RecordBatch,
    entities: &[&str],
    all_properties: &HashMap<String, HashSet<String>>,
) -> Result<RecordBatch> {
    let schema = row.schema();
    let encoded = |name: &str| {
        schema
            .index_of(name)
            .ok()
            .filter(|&i| schema.field(i).data_type() == &DataType::LargeBinary)
    };
    let whole = |name: &str| {
        encoded(name).or_else(|| {
            let at = schema.index_of(name).ok()?;
            let DataType::Struct(fields) = schema.field(at).data_type() else {
                return None;
            };
            crate::query::df_graph::common::property_container(fields).map(|_| at)
        })
    };
    let written: Vec<(&str, usize)> = entities
        .iter()
        .filter_map(|&e| Some((e, whole(e)?)))
        .collect();
    if written.is_empty() || row.num_rows() != 1 {
        return Ok(row);
    }

    let mut fields: Vec<Arc<Field>> = schema.fields().to_vec();
    let mut columns = row.columns().to_vec();
    for (entity, at) in written {
        for (column, data_type) in [("_labels", labels_data_type()), ("_type", DataType::Utf8)] {
            let name = format!("{entity}.{column}");
            if let Some(i) = encoded(&name) {
                let value = field_cell_value(schema.field(i), row.column(i).as_ref(), 0)?;
                let field = Field::new(name, data_type, true);
                columns[i] = value_to_single_row_array(&value, &field)?;
                fields[i] = Arc::new(field);
            }
        }
        let mut needed: Vec<&String> = all_properties
            .get(entity)
            .into_iter()
            .flatten()
            .filter(|p| *p != WITH_PASSTHROUGH_SENTINEL && is_edge_property(p))
            .filter(|p| schema.index_of(&format!("{entity}.{p}")).is_err())
            .collect();
        if needed.is_empty() {
            continue;
        }
        let value = Cow::Owned(field_cell_value(
            schema.field(at),
            row.column(at).as_ref(),
            0,
        )?);
        needed.sort_unstable();
        for property in needed {
            let field = Field::new(format!("{entity}.{property}"), DataType::LargeBinary, true)
                .with_metadata(HashMap::from([(
                    "cv_encoded".to_string(),
                    "true".to_string(),
                )]));
            let held = row_eval::node::property(&value, property)?;
            columns.push(value_to_single_row_array(
                held.as_deref().unwrap_or(&Value::Null),
                &field,
            )?);
            fields.push(Arc::new(field));
        }
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

/// Whether a traversal must publish [`COL_FWD`] so the edge struct can carry
/// stored orientation.
///
/// An undirected hop is the only one that cannot answer statically: which end a
/// row walked from is a per-row fact, and without it `add_edge_structural_projection`
/// reports the edge reversed on every row that walked it backwards. That
/// projection now errors rather than guessing, so this predicate and its
/// consumer are two halves of one contract.
///
/// It costs the traversal a second adjacency probe, so it is requested only when
/// a struct will actually be built — a bare `RETURN r` or a `SET r.p`, which is
/// what the wildcard and the struct-only sentinel mark.
///
/// This exists once because it used to exist twice: the schema'd and schemaless
/// paths each carried their own copy, they drifted, and the schemaless copy's
/// omission was #193 — an undirected relationship returning `a->b` from one row
/// and `b->a` from another, with no error.
fn wants_orientation_column(
    direction: &AstDirection,
    is_variable_length: bool,
    edge_var: &str,
    all_properties: &HashMap<String, HashSet<String>>,
) -> bool {
    let builds_struct = all_properties
        .get(edge_var)
        .is_some_and(|props| props.contains("*") || props.contains(STRUCT_ONLY_SENTINEL));
    matches!(direction, AstDirection::Both) && !is_variable_length && builds_struct
}

impl std::fmt::Debug for HybridPhysicalPlanner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HybridPhysicalPlanner")
            .field(
                "last_flush_version",
                &self.last_flush_version.load(Ordering::Relaxed),
            )
            .finish_non_exhaustive()
    }
}

/// Calls `f` with every label a label test inside `predicate` names.
fn for_each_label_checked(predicate: &Expr, f: &dyn Fn(&str)) {
    match predicate {
        Expr::LabelCheck { labels, .. } => labels.iter().for_each(|name| f(name)),
        // How the planner writes the labels of a traversal's target.
        Expr::FunctionCall { name, args, .. } if name.eq_ignore_ascii_case("hasLabel") => {
            if let Some(Expr::Literal(CypherLiteral::String(label))) = args.get(1) {
                f(label);
            }
        }
        _ => {}
    }
    predicate.for_each_child(&mut |child| for_each_label_checked(child, f));
}

impl HybridPhysicalPlanner {
    /// Create a new hybrid physical planner.
    ///
    /// Takes the statement's [`PlannerEnv`](crate::query::planner::PlannerEnv)
    /// rather than a bare schema, so every subquery the physical planner (or
    /// an operator it builds) plans inherits the statement's configuration.
    ///
    /// # Arguments
    ///
    /// * `session_ctx` - DataFusion session context
    /// * `storage` - Storage manager for dataset access
    /// * `l0` - Current L0 buffer for MVCC
    /// * `property_manager` - Property manager for lazy loading
    /// * `planner_env` - The statement's planning environment; its schema is
    ///   the one labels and edge types are looked up in
    pub fn new(
        session_ctx: Arc<RwLock<SessionContext>>,
        storage: Arc<StorageManager>,
        l0: Arc<RwLock<L0Buffer>>,
        property_manager: Arc<PropertyManager>,
        planner_env: Arc<crate::query::planner::PlannerEnv>,
        params: uni_common::Params,
    ) -> Self {
        let schema = Arc::clone(&planner_env.schema);
        let graph_ctx = Arc::new(GraphExecutionContext::new(
            storage.clone(),
            l0,
            property_manager,
            planner_env,
        ));

        Self {
            session_ctx,
            storage,
            graph_ctx,
            schema,
            last_flush_version: AtomicU64::new(0),
            params,
            outer_values: HashMap::new(),
            mutation_ctx: None,
            outer_entity_vars: HashSet::new(),
            outer_row: None,
            plugin_registry: super::df_graph::locy_fold::default_locy_plugin_registry(),
            multiplicity_insensitive: AtomicBool::new(false),
        }
    }

    /// Replace the plugin registry used for Locy aggregate resolution.
    ///
    /// The default registry contains only the built-in aggregates from
    /// `uni-plugin-builtin`. Hosts that have registered additional Locy
    /// aggregates should pass their full [`uni_plugin::PluginRegistry`] here
    /// so user-declared aggregates resolve at plan time.
    #[must_use]
    pub fn with_plugin_registry(
        mut self,
        plugin_registry: Arc<uni_plugin::PluginRegistry>,
    ) -> Self {
        // Also propagate into the GraphExecutionContext so the
        // native-label plugin-storage dispatcher in
        // `columnar_scan_vertex_batch_static` (M5h.2) can reach the
        // registered `Storage` impls.
        let mut ctx = self.take_graph_ctx();
        ctx = ctx.with_plugin_registry(Arc::clone(&plugin_registry));
        self.graph_ctx = Arc::new(ctx);
        self.plugin_registry = plugin_registry;
        self
    }

    /// Build a physical expression compiler pre-wired with this planner's
    /// subquery context (graph context, schema, session context, storage,
    /// parameters and outer entity variables) so EXISTS subqueries and
    /// pattern comprehensions can execute.
    fn expr_compiler<'a>(
        &self,
        state: &'a SessionState,
        translation_ctx: Option<&'a TranslationContext>,
    ) -> crate::query::df_graph::expr_compiler::CypherPhysicalExprCompiler<'a> {
        crate::query::df_graph::expr_compiler::CypherPhysicalExprCompiler::new(
            state,
            translation_ctx,
        )
        .with_subquery_ctx(
            self.graph_ctx.clone(),
            self.schema.clone(),
            self.session_ctx.clone(),
            self.storage.clone(),
            self.params.clone(),
            self.outer_entity_vars.clone(),
        )
    }

    /// Resolve the set of property names for `variable` from the collected plan properties.
    ///
    /// If the property set contains `"*"`, expands to all schema-defined properties
    /// for `schema_name` (a label or edge type name). Otherwise filters out the
    /// wildcard sentinel and returns the explicit property names.
    fn resolve_properties(
        &self,
        variable: &str,
        schema_name: &str,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Vec<String> {
        // System columns managed by the engine — never treat as user properties.
        const SYSTEM_COLUMNS: &[&str] = &[
            "_vid", "_labels", "_eid", "_src_vid", "_dst_vid", "_type", "_fwd",
        ];

        all_properties
            .get(variable)
            .map(|props| {
                if props.contains("*") {
                    let schema_props: Vec<String> = self
                        .schema
                        .properties
                        .get(schema_name)
                        .map(|p| p.keys().cloned().collect())
                        .unwrap_or_default();

                    // Collect explicit property names (non-wildcard, non-internal).
                    // System-managed columns surfaced through Cypher functions
                    // (e.g. `_created_at`/`_updated_at` via `created_at(n)`/
                    // `updated_at(n)`) are kept — they are intentionally
                    // requested even when the wildcard is also set.
                    let explicit: Vec<String> = props
                        .iter()
                        .filter(|p| {
                            *p != "*"
                                && *p != STRUCT_ONLY_SENTINEL
                                && *p != WITH_PASSTHROUGH_SENTINEL
                                && (!uni_common::core::schema::is_reserved_property_name(p)
                                    || matches!(p.as_str(), "_created_at" | "_updated_at"))
                        })
                        .cloned()
                        .collect();

                    if schema_props.is_empty() && explicit.is_empty() {
                        // Structural-only access, no specific properties needed
                        return vec!["*".to_string()];
                    }

                    // Merge schema props + explicit props, dedup
                    let mut combined: Vec<String> = schema_props;
                    for p in explicit {
                        if !combined.contains(&p) {
                            combined.push(p);
                        }
                    }
                    combined.retain(|p| !SYSTEM_COLUMNS.contains(&p.as_str()));
                    combined.sort();
                    combined
                } else {
                    // Sentinel-only or no structural marker: return the explicit
                    // properties without schema expansion. The sentinel itself
                    // is filtered. Structural projection is still applied
                    // downstream via the `need_full` gate (which accepts the
                    // sentinel) — it just builds a smaller struct.
                    let mut explicit_props: Vec<String> = props
                        .iter()
                        .filter(|p| {
                            *p != "*"
                                && *p != STRUCT_ONLY_SENTINEL
                                && *p != WITH_PASSTHROUGH_SENTINEL
                                && !SYSTEM_COLUMNS.contains(&p.as_str())
                        })
                        .cloned()
                        .collect();
                    explicit_props.sort();
                    explicit_props
                }
            })
            .unwrap_or_default()
    }

    /// Create planner with full L0 context.
    pub fn with_l0_context(
        session_ctx: Arc<RwLock<SessionContext>>,
        storage: Arc<StorageManager>,
        l0_context: L0Context,
        property_manager: Arc<PropertyManager>,
        planner_env: Arc<crate::query::planner::PlannerEnv>,
        params: uni_common::Params,
        outer_values: HashMap<String, uni_common::Value>,
    ) -> Self {
        let schema = Arc::clone(&planner_env.schema);
        let graph_ctx = Arc::new(GraphExecutionContext::with_l0_context(
            storage.clone(),
            l0_context,
            property_manager,
            planner_env,
        ));

        Self {
            session_ctx,
            storage,
            graph_ctx,
            schema,
            last_flush_version: AtomicU64::new(0),
            params,
            outer_values,
            mutation_ctx: None,
            outer_entity_vars: HashSet::new(),
            outer_row: None,
            plugin_registry: super::df_graph::locy_fold::default_locy_plugin_registry(),
            multiplicity_insensitive: AtomicBool::new(false),
        }
    }

    /// The planner of a plan nested in the statement of `parent`, over
    /// `storage` and planning under `planner_env`.
    ///
    /// The nested plan has all of the statement's state by one handover
    /// ([`GraphExecutionContext::nested`]) and reads the same L0 view.
    pub(crate) fn nested(
        session_ctx: Arc<RwLock<SessionContext>>,
        storage: Arc<StorageManager>,
        parent: &GraphExecutionContext,
        planner_env: Arc<crate::query::planner::PlannerEnv>,
        params: uni_common::Params,
        outer_values: HashMap<String, uni_common::Value>,
    ) -> Self {
        let schema = Arc::clone(&planner_env.schema);
        let graph_ctx = Arc::new(parent.nested(
            Arc::clone(&storage),
            parent.l0_context().clone(),
            planner_env,
        ));
        // The host's registry, as the statement's own planner gets it. Without
        // one a plugin aggregate resolves among the built-in ones.
        let plugin_registry = parent
            .procedure_registry()
            .and_then(|registry| registry.plugin_registry())
            .unwrap_or_else(super::df_graph::locy_fold::default_locy_plugin_registry);

        Self {
            session_ctx,
            storage,
            graph_ctx,
            schema,
            last_flush_version: AtomicU64::new(0),
            params,
            outer_values,
            mutation_ctx: None,
            outer_entity_vars: HashSet::new(),
            outer_row: None,
            plugin_registry,
            multiplicity_insensitive: AtomicBool::new(false),
        }
    }

    /// Record the executor running the statement on the graph context, so a
    /// procedure host can derive its inner query's executor from it.
    #[must_use]
    pub fn with_parent_executor(mut self, parent: Option<Arc<crate::Executor>>) -> Self {
        let ctx = self.take_graph_ctx().with_parent_executor(parent);
        self.graph_ctx = Arc::new(ctx);
        self
    }

    /// Produce an owned `GraphExecutionContext` for the consuming `with_*`
    /// builders, preserving every field.
    ///
    /// This used to rebuild from the *base* constructor and re-attach six fields
    /// by hand, which silently dropped everything not on that list — `deadline`,
    /// `cancellation_token`, `warnings` and `handle_scope` were all reset by the
    /// next `with_*` call, and `read.rs` makes several per query. A plain clone
    /// carries the whole struct, so no future field can fall through the same
    /// gap. The clone is a handful of refcount bumps and happens only while the
    /// plan is being built.
    ///
    /// Every caller immediately reinstalls the result via
    /// `self.graph_ctx = Arc::new(ctx)`, so leaving the original in place here
    /// is intentional.
    fn take_graph_ctx(&mut self) -> GraphExecutionContext {
        (*self.graph_ctx).clone()
    }

    /// Thread the surrounding query's deadline and cancellation token into the
    /// graph context every physical operator receives.
    ///
    /// Without this the operator-level `check_timeout` calls in `scan`,
    /// `traverse`, `shortest_path`, `vector_knn`, `procedure_call` and
    /// `ext_id_lookup` compare against `None` and can never fire, so
    /// `query_timeout` is bounded only by the outer `tokio::time::timeout` —
    /// which cannot preempt work that never yields. See issue #207.
    #[must_use]
    pub fn with_deadline_and_cancellation(
        mut self,
        deadline: Option<std::time::Instant>,
        token: Option<tokio_util::sync::CancellationToken>,
    ) -> Self {
        let mut ctx = self.take_graph_ctx();
        if let Some(deadline) = deadline {
            ctx = ctx.with_deadline(deadline);
        }
        if let Some(token) = token {
            ctx = ctx.with_cancellation_token(token);
        }
        self.graph_ctx = Arc::new(ctx);
        self
    }

    /// Inherit an enclosing query's deadline clock and cancellation token.
    ///
    /// For a sub-plan. Unlike [`Self::with_deadline_and_cancellation`], which
    /// takes a snapshot, the clock shares the enclosing query's idle credit, so
    /// a sub-plan still running after a cursor's consumer paused is not charged
    /// that pause.
    #[must_use]
    pub(crate) fn with_inherited_deadline(
        mut self,
        clock: &crate::query::df_graph::DeadlineClock,
        token: Option<tokio_util::sync::CancellationToken>,
    ) -> Self {
        let mut ctx = self.take_graph_ctx().with_deadline_clock(clock);
        if let Some(token) = token {
            ctx = ctx.with_cancellation_token(token);
        }
        self.graph_ctx = Arc::new(ctx);
        self
    }

    /// Set `K` for a `~=` vector search that no `LIMIT` sized
    /// (`UniConfig::vector_knn_default_k`).
    #[must_use]
    pub fn with_vector_knn_default_k(mut self, k: usize) -> Self {
        let ctx = self.take_graph_ctx().with_vector_knn_default_k(k);
        self.graph_ctx = Arc::new(ctx);
        self
    }

    /// Attach the per-query counter set, threading it into the graph context
    /// every physical operator receives.
    #[must_use]
    pub fn with_counters(mut self, counters: Option<Arc<uni_store::QueryCounters>>) -> Self {
        let ctx = self.take_graph_ctx().with_counters(counters);
        self.graph_ctx = Arc::new(ctx);
        self
    }

    /// Attach the statement's memory pool, so operators that build an inner
    /// executor (a procedure's inner query) draw on the same budget.
    #[must_use]
    pub fn with_memory_pool(
        mut self,
        pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    ) -> Self {
        let ctx = self.take_graph_ctx().with_memory_pool(pool);
        self.graph_ctx = Arc::new(ctx);
        self
    }

    /// Hold the expression evaluators to the deadline, token and memory pool
    /// attached so far: see [`GraphExecutionContext::with_statement_limits`].
    #[must_use]
    pub fn with_statement_limits(mut self, config: &uni_common::UniConfig) -> Self {
        let ctx = self.take_graph_ctx().with_statement_limits(config);
        self.graph_ctx = Arc::new(ctx);
        self
    }

    /// Attach the outer transaction's writer handle so declared
    /// `WRITE`-mode procedures invoked through this plan can run
    /// their Cypher bodies via the write-enabled inner-query host
    /// (FU-1 / M11 #6).
    #[must_use]
    pub fn with_writer(mut self, writer: Arc<uni_store::Writer>) -> Self {
        let ctx = self.take_graph_ctx().with_writer(writer);
        self.graph_ctx = Arc::new(ctx);
        self
    }

    /// Set the algorithm registry for `uni.algo.*` procedure dispatch.
    ///
    /// Rebuilds the inner `GraphExecutionContext` with the registry attached.
    /// Set outer entity variable names for nested EXISTS correlated reference detection.
    pub fn set_outer_entity_vars(&mut self, vars: HashSet<String>) {
        self.outer_entity_vars = vars;
    }

    /// Supplies the enclosing row of a correlated subquery body.
    ///
    /// `row` must hold exactly one row. The imports of a plan bound against
    /// its schema (`bind_outer_row`) are planned from its columns.
    #[must_use]
    pub fn with_outer_row(mut self, row: datafusion::arrow::array::RecordBatch) -> Self {
        self.outer_row = Some(row);
        self
    }

    pub fn with_algo_registry(mut self, registry: Arc<AlgorithmRegistry>) -> Self {
        let ctx = self.take_graph_ctx().with_algo_registry(registry);
        self.graph_ctx = Arc::new(ctx);
        self
    }

    /// Set the external procedure registry for test/user-defined procedures.
    ///
    /// Rebuilds the inner `GraphExecutionContext` with the registry attached.
    pub fn with_procedure_registry(
        mut self,
        registry: Arc<crate::query::executor::procedure::ProcedureRegistry>,
    ) -> Self {
        let ctx = self.take_graph_ctx().with_procedure_registry(registry);
        self.graph_ctx = Arc::new(ctx);
        self
    }

    /// Set Uni-Xervo runtime used by query-time vector auto-embedding.
    pub fn with_xervo_runtime(mut self, runtime: Arc<ModelRuntime>) -> Self {
        let ctx = self.take_graph_ctx().with_xervo_runtime(runtime);
        self.graph_ctx = Arc::new(ctx);
        self
    }

    /// Set the mutation context for write operations.
    pub fn with_mutation_context(mut self, ctx: Arc<MutationContext>) -> Self {
        self.mutation_ctx = Some(ctx);
        self
    }

    /// Return the graph execution context (for columnar subplan execution).
    pub fn graph_ctx(&self) -> &Arc<GraphExecutionContext> {
        &self.graph_ctx
    }

    /// Return the DataFusion session context (for columnar subplan execution).
    pub fn session_ctx(&self) -> &Arc<RwLock<SessionContext>> {
        &self.session_ctx
    }

    /// Return the storage manager (for columnar subplan execution).
    pub fn storage(&self) -> &Arc<StorageManager> {
        &self.storage
    }

    /// Return the schema (for columnar subplan execution).
    pub fn schema_info(&self) -> &Arc<UniSchema> {
        &self.schema
    }

    /// Get the mutation context, returning an error if not set.
    fn require_mutation_ctx(&self) -> Result<Arc<MutationContext>> {
        self.mutation_ctx.clone().ok_or_else(|| {
            tracing::error!(
                "Mutation context not set — this indicates a routing bug where a write \
                 operation was sent to the DataFusion engine without a MutationContext"
            );
            anyhow!("Mutation context not set — write operations require a MutationContext")
        })
    }

    /// Build a `TranslationContext` with variable kinds collected from a LogicalPlan.
    ///
    /// This is used for expression translation in filters, projections, etc.
    /// where bare variable references need to resolve to identity columns.
    fn translation_context_for_plan(&self, plan: &LogicalPlan) -> TranslationContext {
        let mut variable_kinds = HashMap::new();
        let mut variable_labels = HashMap::new();
        let mut node_variable_hints = Vec::new();
        let mut mutation_edge_hints = Vec::new();
        collect_variable_kinds(plan, &mut variable_kinds);
        collect_mutation_node_hints(plan, &mut node_variable_hints);
        collect_mutation_edge_hints(plan, &mut mutation_edge_hints);
        self.collect_variable_labels(plan, &mut variable_labels);
        TranslationContext {
            statement_time: self.graph_ctx.statement_time(),
            parameters: self.params.clone(),
            outer_values: self.outer_values.clone(),
            variable_labels,
            variable_kinds,
            node_variable_hints,
            mutation_edge_hints,
            ..Default::default()
        }
    }

    /// Recursively collect variable-to-label/type mappings from a `LogicalPlan`.
    ///
    /// For node variables, maps to the first label name. For edge variables, maps
    /// to the edge type name (when a single type is known). This is used by
    /// `type(r)` to resolve the edge type as a string literal.
    fn collect_variable_labels(&self, plan: &LogicalPlan, labels: &mut HashMap<String, String>) {
        match plan {
            LogicalPlan::Scan {
                variable,
                labels: scan_labels,
                ..
            }
            | LogicalPlan::ScanMainByLabels {
                variable,
                labels: scan_labels,
                ..
            }
            | LogicalPlan::FusedIndexScan {
                variable,
                labels: scan_labels,
                ..
            } => {
                if let Some(first) = scan_labels.first() {
                    labels.insert(variable.clone(), first.clone());
                }
            }
            LogicalPlan::Traverse {
                input,
                step_variable,
                edge_type_ids,
                target_variable,
                target_label_id,
                ..
            } => {
                self.collect_variable_labels(input, labels);
                if let Some(sv) = step_variable
                    && edge_type_ids.len() == 1
                    && let Some(name) = self.schema.edge_type_name_by_id(edge_type_ids[0])
                {
                    labels.insert(sv.clone(), name.to_string());
                }
                if *target_label_id != 0
                    && let Some(name) = self.schema.label_name_by_id(*target_label_id)
                {
                    labels.insert(target_variable.clone(), name.to_string());
                }
            }
            LogicalPlan::TraverseMainByType {
                input,
                step_variable,
                type_names,
                ..
            } => {
                self.collect_variable_labels(input, labels);
                if let Some(sv) = step_variable
                    && type_names.len() == 1
                {
                    labels.insert(sv.clone(), type_names[0].clone());
                }
            }
            // A projection or UNWIND rebinds names, exactly as in
            // `collect_variable_kinds`: after `WITH r AS a`, `a`'s label is
            // `r`'s, not that of the node a scan bound to `a` below. Left in
            // place, `type(a)` resolved to the old node's label and compared
            // false for every row. A name it drops has no label above: after
            // `MATCH ()-[r:A]->() WITH 1 AS one MATCH ()-[r]->()`, `type(r)`
            // was `A` for every relationship.
            LogicalPlan::Project { input, projections } => {
                let mut below = HashMap::new();
                self.collect_variable_labels(input, &mut below);
                for (expr, alias) in projections {
                    if let Expr::Variable(src) = expr
                        && let Some(label) = below.get(src)
                    {
                        labels.insert(alias.as_ref().unwrap_or(src).clone(), label.clone());
                    }
                }
            }
            LogicalPlan::Unwind {
                input, variable, ..
            } => {
                self.collect_variable_labels(input, labels);
                labels.remove(variable);
            }
            // Wrapper nodes: recurse into input(s)
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::Distinct { input, .. }
            | LogicalPlan::Window { input, .. }
            | LogicalPlan::Create { input, .. }
            | LogicalPlan::CreateBatch { input, .. }
            | LogicalPlan::Merge { input, .. }
            | LogicalPlan::Set { input, .. }
            | LogicalPlan::Remove { input, .. }
            | LogicalPlan::Delete { input, .. }
            | LogicalPlan::Foreach { input, .. }
            | LogicalPlan::SubqueryCall { input, .. }
            | LogicalPlan::SubqueryJoin { input, .. } => {
                self.collect_variable_labels(input, labels);
            }
            LogicalPlan::Union { left, right, .. } | LogicalPlan::CrossJoin { left, right, .. } => {
                self.collect_variable_labels(left, labels);
                self.collect_variable_labels(right, labels);
            }
            LogicalPlan::Apply {
                input, subquery, ..
            } => {
                self.collect_variable_labels(input, labels);
                self.collect_variable_labels(subquery, labels);
            }
            LogicalPlan::Explain { plan } => {
                self.collect_variable_labels(plan, labels);
            }
            // Path binders and the wrapped scan carry a child subtree whose
            // scans may bind labeled variables — recurse so those labels are
            // not lost (exhaustive; no `_ => {}` so a new variant must be
            // classified here — the #131 bug class).
            LogicalPlan::FusedIndexScanWrapped { inner, .. }
            | LogicalPlan::MultiplicityInsensitive { input: inner }
            | LogicalPlan::DropColumns { input: inner, .. } => {
                self.collect_variable_labels(inner, labels);
            }
            LogicalPlan::ShortestPath { input, .. }
            | LogicalPlan::AllShortestPaths { input, .. }
            | LogicalPlan::BindZeroLengthPath { input, .. }
            | LogicalPlan::BindPath { input, .. } => {
                self.collect_variable_labels(input, labels);
            }
            LogicalPlan::QuantifiedPattern {
                input,
                pattern_plan,
                ..
            } => {
                self.collect_variable_labels(input, labels);
                self.collect_variable_labels(pattern_plan, labels);
            }
            LogicalPlan::RecursiveCTE {
                initial, recursive, ..
            } => {
                self.collect_variable_labels(initial, labels);
                self.collect_variable_labels(recursive, labels);
            }
            // Unlabeled / non-graph leaves: nothing to map. (`ScanAll` is the
            // unlabeled scan; the search/proc leaves and Locy/DDL nodes bind no
            // label-resolvable graph variable in this context.)
            LogicalPlan::ScanAll { .. }
            | LogicalPlan::ExtIdLookup { .. }
            | LogicalPlan::VectorKnn { .. }
            | LogicalPlan::ProcedureCall { .. }
            | LogicalPlan::LocyProgram { .. }
            | LogicalPlan::LocyFold { .. }
            | LogicalPlan::LocyBestBy { .. }
            | LogicalPlan::LocyPriority { .. }
            | LogicalPlan::LocyDerivedScan { .. }
            | LogicalPlan::LocyProject { .. }
            | LogicalPlan::LocyModelInvoke { .. }
            | LogicalPlan::LocyGenerate { .. }
            | LogicalPlan::Empty
            | LogicalPlan::OuterRow { .. }
            | LogicalPlan::CreateVectorIndex { .. }
            | LogicalPlan::CreateSparseIndex { .. }
            | LogicalPlan::CreateInvertedIndex { .. }
            | LogicalPlan::CreateFullTextIndex { .. }
            | LogicalPlan::CreateScalarIndex { .. }
            | LogicalPlan::CreateJsonFtsIndex { .. }
            | LogicalPlan::DropIndex { .. }
            | LogicalPlan::ShowIndexes { .. }
            | LogicalPlan::Backup { .. }
            | LogicalPlan::ShowDatabase
            | LogicalPlan::ShowConfig
            | LogicalPlan::ShowStatistics
            | LogicalPlan::Vacuum
            | LogicalPlan::Checkpoint
            | LogicalPlan::CopyTo { .. }
            | LogicalPlan::CopyFrom { .. }
            | LogicalPlan::CreateLabel(_)
            | LogicalPlan::CreateEdgeType(_)
            | LogicalPlan::AlterLabel(_)
            | LogicalPlan::AlterEdgeType(_)
            | LogicalPlan::DropLabel(_)
            | LogicalPlan::DropEdgeType(_)
            | LogicalPlan::CreateConstraint(_)
            | LogicalPlan::DropConstraint(_)
            | LogicalPlan::ShowConstraints(_) => {}
        }
    }

    fn merged_edge_type_properties(&self, edge_type_ids: &[u32]) -> HashMap<String, PropertyMeta> {
        crate::query::df_graph::common::merged_edge_schema_props(&self.schema, edge_type_ids)
    }

    /// Plan a logical plan into an execution plan.
    ///
    /// # Arguments
    ///
    /// * `logical` - The logical plan to convert
    ///
    /// # Returns
    ///
    /// DataFusion ExecutionPlan ready for execution.
    ///
    /// # Errors
    ///
    /// Returns an error if planning fails (unsupported operation, schema mismatch, etc.)
    pub fn plan(&self, logical: &LogicalPlan) -> Result<Arc<dyn ExecutionPlan>> {
        self.graph_ctx
            .under_limits(|| self.plan_under_limits(logical))
    }

    /// [`Self::plan`], held to the statement's deadline.
    fn plan_under_limits(&self, logical: &LogicalPlan) -> Result<Arc<dyn ExecutionPlan>> {
        let started = std::time::Instant::now();
        // A root `MultiplicityInsensitive` marker becomes the planner flag and
        // is stripped before the logical pre-passes below, which would
        // otherwise stop at a node they do not recognise.
        let (logical, insensitive) = match logical {
            LogicalPlan::MultiplicityInsensitive { input } => (input.as_ref(), true),
            other => (other, false),
        };
        self.multiplicity_insensitive
            .store(insensitive, Ordering::Relaxed);
        // Pre-pass: lift UNWIND-correlated IN-list filters into the scan
        // subtrees of any Filter(CrossJoin(L, R)) shapes. Runs as a pure
        // logical-plan rewrite *before* any physical-plan optimization
        // (HashJoin, VidLookupJoin, etc.) so the scan-side filters
        // survive any downstream optimization bailout. See
        // `merge_unwind_in_filters` for the rationale.
        let logical_rewritten = merge_unwind_in_filters(self.decorrelate(logical), &self.params);
        // Last, so no pass above has to see through the nodes it adds.
        let logical_rewritten = crate::query::planner::drop_unread_columns(logical_rewritten);
        self.warn_of_tests_no_node_passes(&logical_rewritten);

        // Collect all properties needed anywhere in the plan tree. Resolves
        // WITH-passthrough markers (issue #134 family), records which UNWIND
        // sources are dead (#184), and relaxes count-only entities.
        let all_properties = Self::properties_for(&logical_rewritten);

        // Delegate to internal planning with properties context
        let plan = self.plan_internal(&logical_rewritten, &all_properties)?;
        let finished = self.finish_physical(plan);
        self.count_physical_plan(started);
        finished
    }

    /// The logical pre-pass that plans correlated subqueries as joins; see
    /// [`crate::query::decorrelate`]. Its declines are recorded here.
    fn decorrelate(&self, logical: &LogicalPlan) -> LogicalPlan {
        crate::query::df_udfs_plugin::with_planning_instance(&self.plugin_registry, || {
            crate::query::decorrelate::decorrelate(logical.clone(), &mut |d| {
                self.record_decline(&d)
            })
        })
    }

    /// The passes over a finished physical plan: plugin physical optimizer
    /// rules, deadline checkpoints, then fetch pushdown
    /// ([`crate::query::df_graph::fetch_pushdown`]), which must see the guards
    /// so it can walk through them. The plugin rules run first, so a rewrite
    /// cannot drop a deadline guard and fetch bounds still apply to its tree.
    fn finish_physical(&self, plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let rewritten = self.apply_plugin_physical_rules(plan)?;
        let guarded = self.guard_deadlines(rewritten)?;
        Ok(crate::query::df_graph::fetch_pushdown::push_fetch_down(
            guarded,
            self.sort_fetch_bound(),
        ))
    }

    /// Run the registered plugin physical optimizer rules over `plan`, in
    /// ascending precedence (registration order among equals).
    ///
    /// Rules come from the host registry and the statement's session-scoped
    /// registry. A rule may not change the plan's column names or types; when
    /// its `schema_check()` is true it may not change the schema at all
    /// (nullability included), the check DataFusion's own physical optimizer
    /// applies.
    ///
    /// # Errors
    /// A rule's own error, or a schema change, naming the rule.
    fn apply_plugin_physical_rules(
        &self,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut providers: Vec<Arc<dyn uni_plugin::traits::operator::OptimizerRuleProvider>> = self
            .plugin_registry
            .optimizer_rules()
            .iter()
            .cloned()
            .collect();
        if let Some(session) = crate::query::df_udfs_plugin::current_session_plugin_registry()
            && !Arc::ptr_eq(&session, &self.plugin_registry)
        {
            providers.extend(session.optimizer_rules().iter().cloned());
        }
        if providers.is_empty() {
            return Ok(plan);
        }
        providers.sort_by_key(|p| p.precedence());
        let config = {
            let ctx = self.session_ctx.read();
            let state = ctx.state_ref();
            state.read().config_options().as_ref().clone()
        };
        let mut plan = plan;
        for provider in providers {
            let Some(rule) = provider.physical_rule() else {
                continue;
            };
            let before = plan.schema();
            plan = rule.optimize(plan, &config).map_err(|e| {
                crate::typed_error::anyhow_with(
                    format!(
                        "plugin physical optimizer rule '{}' failed: {e}",
                        rule.name()
                    ),
                    e,
                )
            })?;
            let after = plan.schema();
            let same_columns = before.fields().len() == after.fields().len()
                && before
                    .fields()
                    .iter()
                    .zip(after.fields().iter())
                    .all(|(b, a)| b.name() == a.name() && b.data_type() == a.data_type());
            if !same_columns || (rule.schema_check() && before != after) {
                return Err(anyhow!(
                    "plugin physical optimizer rule '{}' changed the plan schema from {:?} to \
                     {:?}; a physical rule must preserve the schema of the plan it rewrites",
                    rule.name(),
                    before.fields(),
                    after.fields()
                ));
            }
        }
        Ok(plan)
    }

    /// How large a fetch a sort may take under this query's memory pool and
    /// batch size; see [`crate::query::df_graph::fetch_pushdown`].
    fn sort_fetch_bound(&self) -> crate::query::df_graph::fetch_pushdown::SortFetchBound {
        let ctx = self.session_ctx.read();
        let batch_size = ctx.state_ref().read().config().batch_size();
        crate::query::df_graph::fetch_pushdown::SortFetchBound::for_pool(
            &ctx.runtime_env().memory_pool.memory_limit(),
            batch_size,
        )
    }

    /// Records one physical plan, and the time since `started`, in the query's
    /// counters. Every public planning entry calls this once on success, so the
    /// count covers the query's plan and each execution-time sub-plan (a
    /// correlated body per outer row, a Locy clause body per iteration).
    fn count_physical_plan(&self, started: std::time::Instant) {
        if let Some(counters) = self.graph_ctx.counters() {
            counters.add_physical_plan(started.elapsed());
        }
    }

    /// Insert deadline checkpoints beneath pipeline-breaking operators.
    ///
    /// Applied to every finished physical plan. A pipeline breaker consumes its
    /// whole input inside one `poll_next`, so the per-batch check in the
    /// collecting loop above it fires once and the deadline is only noticed
    /// after the work is done (issue #283). See
    /// [`crate::query::df_graph::deadline_guard`].
    fn guard_deadlines(&self, plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        crate::query::df_graph::deadline_guard::insert_deadline_guards(
            plan,
            &self.graph_ctx.deadline_clock(),
            self.graph_ctx.cancellation_token_for_host().as_ref(),
        )
        .map_err(Into::into)
    }

    /// Plan a LogicalPlan with additional property requirements.
    ///
    /// Merges `extra_properties` into the auto-collected properties from the plan tree.
    /// Used by MERGE execution to ensure structural projections are applied for
    /// variables that need full node/edge Maps in the output.
    pub fn plan_with_properties(
        &self,
        logical: &LogicalPlan,
        extra_properties: HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.graph_ctx
            .under_limits(|| self.plan_with_properties_under_limits(logical, extra_properties))
    }

    /// [`Self::plan_with_properties`], held to the statement's deadline.
    fn plan_with_properties_under_limits(
        &self,
        logical: &LogicalPlan,
        extra_properties: HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let started = std::time::Instant::now();
        // Same pre-pass as `plan()` — see commentary there.
        let logical_rewritten = merge_unwind_in_filters(self.decorrelate(logical), &self.params);
        self.warn_of_tests_no_node_passes(&logical_rewritten);
        let mut all_properties = collect_properties_from_plan(&logical_rewritten);
        for (var, props) in extra_properties {
            all_properties.entry(var).or_default().extend(props);
        }
        apply_passthrough_reconciliation(&logical_rewritten, &mut all_properties);
        crate::query::planner::mark_dead_unwind_sources(&logical_rewritten, &mut all_properties);
        // `count(n)` needs to know a row exists, not what is in it (#184 family).
        crate::query::planner::relax_count_only_entities(&logical_rewritten, &mut all_properties);
        let plan = self.plan_internal(&logical_rewritten, &all_properties)?;
        let finished = self.finish_physical(plan);
        self.count_physical_plan(started);
        finished
    }

    /// Wrap a plan with optional semantics.
    ///
    /// If optional is true, performs a Left Outer Join with a single-row source (PlaceholderRow)
    /// to ensure at least one row (of NULLs) is returned if the input is empty.
    ///
    /// Conceptually: SELECT * FROM (SELECT 1) LEFT JOIN Plan ON true
    fn wrap_optional(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        optional: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !optional {
            return Ok(plan);
        }

        // Create a single-row source
        let empty_schema = Arc::new(Schema::empty());
        let placeholder = Arc::new(PlaceholderRowExec::new(empty_schema));

        // Use NestedLoopJoin with Left Outer Join type
        // This ensures if 'plan' is empty, we get 1 row with all NULLs
        Ok(Arc::new(NestedLoopJoinExec::try_new(
            placeholder,
            plan,
            None, // No filter
            &JoinType::Left,
            None, // No projection
        )?))
    }

    /// Plan one node, first deciding whether its subtree may ignore row
    /// multiplicity (see [`Self::multiplicity_insensitive`]).
    ///
    /// `Distinct`, and an aggregate whose every aggregate ignores duplicates,
    /// make their input insensitive. `Project`, `Filter`, `Sort` and
    /// traversals preserve the set of distinct rows, so they pass the inherited
    /// value through. Every other operator — `Limit`, a counting aggregate, a
    /// join, a mutation — may observe a duplicate, so its subtree is planned
    /// as sensitive. Unknown operators default to sensitive, which is always
    /// correct and at worst slower.
    fn plan_internal(
        &self,
        logical: &LogicalPlan,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        uni_common::statement_limits::check()?;
        self.warn_of_names_in_other_case(logical);
        let inherited = self.multiplicity_insensitive.load(Ordering::Relaxed);
        let here = match logical {
            LogicalPlan::MultiplicityInsensitive { .. } | LogicalPlan::Distinct { .. } => true,
            LogicalPlan::Aggregate { aggregates, .. } => {
                aggregates.iter().all(aggregate_ignores_multiplicity)
            }
            LogicalPlan::Project { .. }
            | LogicalPlan::Filter { .. }
            | LogicalPlan::DropColumns { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Traverse { .. }
            | LogicalPlan::TraverseMainByType { .. } => inherited,
            _ => false,
        };
        self.multiplicity_insensitive.store(here, Ordering::Relaxed);
        let planned = self.plan_node(logical, all_properties);
        self.multiplicity_insensitive
            .store(inherited, Ordering::Relaxed);
        planned
    }

    /// Warns of each test for a plugin's label on a node of a pattern without
    /// a label, which reads stored nodes only.
    ///
    /// Here rather than when the statement is planned, so that a cached plan
    /// warns too.
    fn warn_of_tests_no_node_passes(&self, logical: &LogicalPlan) {
        let env = self.graph_ctx.planner_env();
        for (variable, label) in crate::query::planner::tests_no_node_passes(logical, env) {
            let node = uni_common::core::names::as_written(&variable);
            self.graph_ctx
                .push_warning(crate::types::QueryWarning::Other(format!(
                    "`{node}:{label}` holds for no row: a plugin serves the label `{label}`, and \
                     a pattern without a label reads stored nodes only. To read the plugin's \
                     nodes, write the label in the pattern: `({node}:{label})`"
                )));
        }
    }

    /// Warns of the names `logical` reads by that the catalog has only in
    /// another case (`QueryWarning::NameInOtherCase`).
    ///
    /// Here rather than when the statement is planned, so that a cached plan
    /// warns too, and only of names its caller may be shown.
    fn warn_of_names_in_other_case(&self, logical: &LogicalPlan) {
        let label = |name: &str| self.graph_ctx.warn_of_unknown_label(&self.schema, name);
        let predicate = match logical {
            // A plugin's label is known, only not to the catalog.
            LogicalPlan::Scan {
                label_id, filter, ..
            } if uni_common::core::schema::is_virtual_label_id(*label_id) => filter.as_ref(),
            LogicalPlan::ScanMainByLabels { labels, filter, .. }
            | LogicalPlan::Scan { labels, filter, .. }
            | LogicalPlan::FusedIndexScan { labels, filter, .. } => {
                labels.iter().for_each(|name| label(name));
                filter.as_ref()
            }
            LogicalPlan::ScanAll { filter, .. } => filter.as_ref(),
            LogicalPlan::TraverseMainByType {
                type_names,
                target_filter,
                ..
            } => {
                for name in type_names {
                    self.graph_ctx.warn_of_unknown_edge_type(&self.schema, name);
                }
                target_filter.as_ref()
            }
            LogicalPlan::Traverse {
                target_filter,
                qpp_steps,
                ..
            } => {
                for step in qpp_steps.iter().flatten() {
                    step.source_label.iter().for_each(|name| label(name));
                    step.target_label.iter().for_each(|name| label(name));
                }
                target_filter.as_ref()
            }
            LogicalPlan::Filter { predicate, .. } => Some(predicate),
            _ => None,
        };
        if let Some(predicate) = predicate {
            for_each_label_checked(predicate, &label);
        }
    }

    fn plan_node(
        &self,
        logical: &LogicalPlan,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match logical {
            LogicalPlan::MultiplicityInsensitive { input } => {
                self.plan_internal(input, all_properties)
            }
            LogicalPlan::DropColumns { input, unread } => {
                let rows = self.plan_internal(input, all_properties)?;
                crate::query::df_graph::common::drop_columns(rows, unread)
            }
            // === Graph Operations ===
            // Phase 5b followup: `FusedIndexScanWrapped` is a
            // planner-side observability wrapper around lossy
            // operators (VectorKnn, search procedure calls). The
            // runtime fusion happens at the `BranchedBackend`
            // layer via Lance per-branch reads; the physical
            // planner just unwraps and recurses on the inner node.
            LogicalPlan::FusedIndexScanWrapped { inner, kind: _ } => {
                self.plan_internal(inner, all_properties)
            }
            LogicalPlan::Scan {
                label_id,
                labels,
                variable,
                filter,
                optional,
            }
            // Phase 5a-impl Step 3: decay `FusedIndexScan` to a plain
            // `Scan` for now — preserves correctness because Lance's
            // `base_paths` chain already covers parent-inherited
            // indexes for forked sessions. Step 4 (VidUid) and
            // beyond replace this fallback with type-specific fused
            // physical operators.
            | LogicalPlan::FusedIndexScan {
                label_id,
                labels,
                variable,
                filter,
                optional,
                kind: _,
            } => {
                if labels.len() > 1 {
                    // Multi-label: use main table with intersection semantics
                    self.plan_multi_label_scan(
                        labels,
                        variable,
                        filter.as_ref(),
                        *optional,
                        all_properties,
                    )
                } else {
                    // Single-label: use per-label table
                    self.plan_scan(
                        *label_id,
                        variable,
                        filter.as_ref(),
                        *optional,
                        all_properties,
                    )
                }
            }

            // ScanMainByLabels is now supported via schemaless scan
            LogicalPlan::ScanMainByLabels {
                labels,
                variable,
                filter,
                optional,
            } => {
                if labels.len() > 1 {
                    // Multi-label schemaless scan
                    self.plan_multi_label_scan(
                        labels,
                        variable,
                        filter.as_ref(),
                        *optional,
                        all_properties,
                    )
                } else if let Some(label_name) = labels.first() {
                    // Single label schemaless scan
                    self.plan_schemaless_scan(
                        label_name,
                        variable,
                        filter.as_ref(),
                        *optional,
                        all_properties,
                    )
                } else {
                    // Empty labels - should not happen, fallback to scan all
                    self.plan_scan_all(variable, filter.as_ref(), *optional, all_properties)
                }
            }

            // ScanAll is now supported via schemaless scan with empty label
            LogicalPlan::ScanAll {
                variable,
                filter,
                optional,
            } => self.plan_scan_all(variable, filter.as_ref(), *optional, all_properties),

            // TraverseMainByType is now supported via schemaless traversal
            LogicalPlan::TraverseMainByType {
                type_names,
                virtual_type_ids,
                input,
                direction,
                source_variable,
                target_variable,
                step_variable,
                min_hops,
                max_hops,
                optional,
                target_filter,
                path_variable,
                is_variable_length,
                scope_match_variables,
                optional_pattern_vars,
                edge_filter_expr,
                path_mode,
                ..
            } => {
                if *is_variable_length {
                    let vlp_plan = self.plan_traverse_main_by_type_vlp(
                        input,
                        type_names,
                        direction.clone(),
                        source_variable,
                        target_variable,
                        step_variable.as_deref(),
                        *min_hops,
                        *max_hops,
                        path_variable.as_deref(),
                        *optional,
                        optional_pattern_vars,
                        all_properties,
                        edge_filter_expr.as_ref(),
                        path_mode,
                        scope_match_variables,
                    )?;
                    self.apply_schemaless_traverse_filter(
                        vlp_plan,
                        target_filter.as_ref(),
                        source_variable,
                        target_variable,
                        step_variable.as_deref(),
                        path_variable.as_deref(),
                        true, // is_variable_length
                        *optional,
                        optional_pattern_vars,
                    )
                } else {
                    let base_plan = self.plan_traverse_main_by_type(
                        input,
                        type_names,
                        virtual_type_ids,
                        direction.clone(),
                        source_variable,
                        target_variable,
                        step_variable.as_deref(),
                        *optional,
                        optional_pattern_vars,
                        all_properties,
                        scope_match_variables,
                    )?;
                    // Apply edge property filter first, then target node filter.
                    // Without the target_filter, MATCH (a)-[r]->(b {prop: val}) SET r.x
                    // would apply SET to ALL edges from a, ignoring b's properties.
                    let edge_filtered = self.apply_schemaless_traverse_filter(
                        base_plan,
                        edge_filter_expr.as_ref(),
                        source_variable,
                        target_variable,
                        step_variable.as_deref(),
                        path_variable.as_deref(),
                        false,
                        *optional,
                        optional_pattern_vars,
                    )?;
                    self.apply_schemaless_traverse_filter(
                        edge_filtered,
                        target_filter.as_ref(),
                        source_variable,
                        target_variable,
                        step_variable.as_deref(),
                        path_variable.as_deref(),
                        false,
                        *optional,
                        optional_pattern_vars,
                    )
                }
            }

            LogicalPlan::Traverse {
                input,
                edge_type_ids,
                direction,
                source_variable,
                target_variable,
                target_label_id,
                step_variable,
                min_hops,
                max_hops,
                optional,
                target_filter,
                path_variable,
                is_variable_length,
                optional_pattern_vars,
                scope_match_variables,
                edge_filter_expr,
                path_mode,
                qpp_steps,
                qpp_inner_source,
                ..
            } => self.plan_traverse(
                input,
                edge_type_ids,
                direction.clone(),
                source_variable,
                target_variable,
                *target_label_id,
                step_variable.as_deref(),
                *min_hops,
                *max_hops,
                path_variable.as_deref(),
                *optional,
                target_filter.as_ref(),
                *is_variable_length,
                optional_pattern_vars,
                all_properties,
                scope_match_variables,
                edge_filter_expr.as_ref(),
                path_mode,
                qpp_steps.as_deref(),
                qpp_inner_source.as_deref(),
            ),

            LogicalPlan::ShortestPath {
                input,
                edge_type_ids,
                direction,
                source_variable,
                target_variable,
                target_label_id: _,
                path_variable,
                step_variable,
                min_hops,
                max_hops,
                edge_filter_expr,
                edge_row_conditions,
                optional,
                optional_pattern_vars,
            } => self.plan_shortest_path(
                input,
                edge_type_ids,
                direction.clone(),
                source_variable,
                target_variable,
                path_variable,
                step_variable.as_deref(),
                false,
                *min_hops,
                *max_hops,
                edge_filter_expr.as_ref(),
                edge_row_conditions,
                *optional,
                optional_pattern_vars,
                all_properties,
            ),

            // === Relational Operations ===
            LogicalPlan::Filter {
                input,
                predicate,
                optional_variables,
            } => self.plan_filter(input, predicate, optional_variables, all_properties),

            LogicalPlan::Project { input, projections } => {
                // Build alias map for ORDER BY alias resolution
                // When plan is Project(Limit(Sort(...))), Sort needs to know aliases
                let alias_map: HashMap<String, Expr> = projections
                    .iter()
                    .filter_map(|(expr, alias)| alias.as_ref().map(|a| (a.clone(), expr.clone())))
                    .collect();

                // Check if the input chain contains a Sort and pass alias map
                self.plan_project_with_aliases(input, projections, all_properties, &alias_map)
            }

            LogicalPlan::Aggregate {
                input,
                group_by,
                aggregates,
            } => self.plan_aggregate(input, group_by, aggregates, all_properties),

            LogicalPlan::Distinct { input } => {
                let input_plan = self.plan_internal(input, all_properties)?;
                // Group by all columns with no aggregates = deduplication
                let projected = projection_columns(input).unwrap_or_default();
                plan_equivalence_distinct(input_plan, &projected)
            }

            LogicalPlan::Sort { input, order_by } => {
                self.plan_sort(input, order_by, all_properties, &HashMap::new())
            }

            LogicalPlan::Limit { input, skip, fetch } => {
                self.plan_limit(input, skip.as_ref(), fetch.as_ref(), all_properties)
            }

            LogicalPlan::Union { left, right, all } => {
                self.plan_union(left, right, *all, all_properties)
            }

            LogicalPlan::Empty => self.plan_empty(),

            LogicalPlan::OuterRow { variables } => self.plan_outer_row(variables, all_properties),

            LogicalPlan::BindZeroLengthPath {
                input,
                node_variable,
                path_variable,
            } => {
                self.plan_bind_zero_length_path(input, node_variable, path_variable, all_properties)
            }

            LogicalPlan::BindPath {
                input,
                node_variables,
                edge_variables,
                edge_type_names,
                path_variable,
            } => self.plan_bind_path(
                input,
                node_variables,
                edge_variables,
                edge_type_names,
                path_variable,
                all_properties,
            ),

            // === Mutation operators ===
            LogicalPlan::Create { input, pattern } => {
                tracing::debug!("Planning MutationCreateExec");
                let child = self.plan_internal(input, all_properties)?;
                let mutation_ctx = self.require_mutation_ctx()?;
                Ok(Arc::new(new_create_exec(
                    child,
                    pattern.clone(),
                    mutation_ctx,
                )))
            }
            LogicalPlan::CreateBatch { input, patterns } => {
                tracing::debug!(
                    patterns = patterns.len(),
                    "Planning MutationCreateExec (batch)"
                );
                let child = self.plan_internal(input, all_properties)?;
                let mutation_ctx = self.require_mutation_ctx()?;
                // Use a single MutationExec with CreateBatch to avoid N nested
                // operators (which cause stack overflow for large N).
                let output_schema = extended_schema_for_new_vars(&child.schema(), patterns);
                Ok(Arc::new(MutationExec::new_with_schema(
                    child,
                    MutationKind::CreateBatch {
                        patterns: patterns.clone(),
                    },
                    "MutationCreateExec",
                    mutation_ctx,
                    output_schema,
                )))
            }
            LogicalPlan::Set { input, items } => {
                tracing::debug!(items = items.len(), "Planning MutationSetExec");
                let child = self.plan_internal(input, all_properties)?;
                let mutation_ctx = self.require_mutation_ctx()?;
                Ok(Arc::new(new_set_exec(child, items.clone(), mutation_ctx)))
            }
            LogicalPlan::Remove { input, items } => {
                tracing::debug!(items = items.len(), "Planning MutationRemoveExec");
                let child = self.plan_internal(input, all_properties)?;
                let mutation_ctx = self.require_mutation_ctx()?;
                Ok(Arc::new(new_remove_exec(
                    child,
                    items.clone(),
                    mutation_ctx,
                )))
            }
            LogicalPlan::Delete {
                input,
                items,
                detach,
            } => {
                tracing::debug!(
                    items = items.len(),
                    detach = detach,
                    "Planning MutationDeleteExec"
                );
                let child = self.plan_internal(input, all_properties)?;
                let mutation_ctx = self.require_mutation_ctx()?;
                Ok(Arc::new(new_delete_exec(
                    child,
                    items.clone(),
                    *detach,
                    mutation_ctx,
                )))
            }
            LogicalPlan::Merge {
                input,
                pattern,
                on_match,
                on_create,
            } => {
                tracing::debug!("Planning MutationMergeExec");
                let child = self.plan_internal(input, all_properties)?;
                let mutation_ctx = self.require_mutation_ctx()?;
                Ok(Arc::new(new_merge_exec(
                    child,
                    pattern.clone(),
                    on_match.clone(),
                    on_create.clone(),
                    mutation_ctx,
                )))
            }

            LogicalPlan::Window {
                input,
                window_exprs,
            } => {
                let input_plan = self.plan_internal(input, all_properties)?;
                if !window_exprs.is_empty() {
                    self.plan_window_functions(input_plan, window_exprs, Some(input.as_ref()))
                } else {
                    Ok(input_plan)
                }
            }

            LogicalPlan::CrossJoin { left, right } => {
                let left_plan = self.plan_internal(left, all_properties)?;
                let right_plan = self.plan_internal(right, all_properties)?;

                // For Locy IS-ref joins (graph scan × derived scan), strip structural
                // projection columns (Struct-typed bare variable columns like "a", "b")
                // from the graph scan output that conflict with derived scan column names.
                // Non-conflicting struct columns (e.g., edge "e") are preserved for
                // typed property access.
                let left_plan = if matches!(right.as_ref(), LogicalPlan::LocyDerivedScan { .. }) {
                    let derived_schema = right_plan.schema();
                    let derived_names: HashSet<&str> = derived_schema
                        .fields()
                        .iter()
                        .map(|f| f.name().as_str())
                        .collect();
                    strip_conflicting_structural_columns(left_plan, &derived_names)?
                } else {
                    left_plan
                };

                Ok(Arc::new(
                    datafusion::physical_plan::joins::CrossJoinExec::new(left_plan, right_plan),
                ))
            }

            LogicalPlan::Apply {
                input,
                subquery,
            } => self.plan_apply(input, subquery, all_properties),

            LogicalPlan::Unwind {
                input,
                expr,
                variable,
            } => self.plan_unwind(
                input.as_ref().clone(),
                expr.clone(),
                variable.clone(),
                all_properties,
            ),

            LogicalPlan::VectorKnn {
                label_id,
                variable,
                property,
                query,
                k,
                optional,
            } => self.plan_vector_knn(
                *label_id,
                variable,
                property,
                query.clone(),
                *k,
                *optional,
                all_properties,
            ),

            LogicalPlan::AllShortestPaths {
                input,
                edge_type_ids,
                direction,
                source_variable,
                target_variable,
                target_label_id: _,
                path_variable,
                step_variable,
                min_hops,
                max_hops,
                edge_filter_expr,
                edge_row_conditions,
                optional,
                optional_pattern_vars,
            } => self.plan_shortest_path(
                input,
                edge_type_ids,
                direction.clone(),
                source_variable,
                target_variable,
                path_variable,
                step_variable.as_deref(),
                true,
                *min_hops,
                *max_hops,
                edge_filter_expr.as_ref(),
                edge_row_conditions,
                *optional,
                optional_pattern_vars,
                all_properties,
            ),

            LogicalPlan::QuantifiedPattern { .. } => Err(anyhow!(
                "Quantified patterns not yet supported in DataFusion engine"
            )),

            LogicalPlan::RecursiveCTE {
                cte_name,
                initial,
                recursive,
            } => self.plan_recursive_cte(cte_name, initial, recursive, all_properties),

            LogicalPlan::ProcedureCall {
                procedure_name,
                arguments,
                judged,
                yield_items,
            } => self.plan_procedure_call(
                procedure_name,
                (arguments, judged),
                yield_items,
                all_properties,
            ),

            LogicalPlan::SubqueryCall {
                input, subquery, ..
            } => self.plan_apply(input, subquery, all_properties),

            LogicalPlan::SubqueryJoin { input, spec } => {
                self.plan_subquery_join(input, spec, all_properties)
            }

            LogicalPlan::ExtIdLookup {
                variable,
                ext_id,
                filter,
                optional,
            } => self.plan_ext_id_lookup(variable, ext_id, filter.as_ref(), *optional),

            LogicalPlan::Foreach {
                input,
                variable,
                list,
                body,
            } => {
                tracing::debug!(variable = variable.as_str(), "Planning ForeachExec");
                let child = self.plan_internal(input, all_properties)?;
                let mutation_ctx = self.require_mutation_ctx()?;
                Ok(Arc::new(
                    super::df_graph::mutation_foreach::ForeachExec::new(
                        child,
                        variable.clone(),
                        list.clone(),
                        body.clone(),
                        mutation_ctx,
                    ),
                ))
            }

            // Locy standalone operators
            LogicalPlan::LocyPriority { input, key_columns } => {
                let child = self.plan_internal(input, all_properties)?;
                let key_indices = resolve_column_indices(&child.schema(), key_columns)?;
                let priority_col_index = child.schema().index_of("__priority").map_err(|_| {
                    anyhow::anyhow!("LocyPriority input must contain __priority column")
                })?;
                Ok(Arc::new(super::df_graph::locy_priority::PriorityExec::new(
                    child,
                    key_indices,
                    priority_col_index,
                )))
            }

            LogicalPlan::LocyBestBy {
                input,
                key_columns,
                criteria,
            } => {
                let child = self.plan_internal(input, all_properties)?;
                let key_indices = resolve_column_indices(&child.schema(), key_columns)?;
                let sort_criteria = resolve_best_by_criteria(&child.schema(), criteria)?;
                Ok(Arc::new(super::df_graph::locy_best_by::BestByExec::new(
                    child,
                    key_indices,
                    sort_criteria,
                    true, // LocyBestBy logical plan always uses deterministic ordering
                )))
            }

            LogicalPlan::LocyFold {
                input,
                key_columns,
                fold_bindings,
                strict_probability_domain,
                probability_epsilon,
            } => {
                let child = self.plan_internal(input, all_properties)?;
                let key_indices = resolve_column_indices(&child.schema(), key_columns)?;
                let bindings =
                    resolve_fold_bindings(&child.schema(), fold_bindings, &self.plugin_registry)?;
                Ok(Arc::new(super::df_graph::locy_fold::FoldExec::new(
                    child,
                    key_indices,
                    bindings,
                    *strict_probability_domain,
                    *probability_epsilon,
                )))
            }

            LogicalPlan::LocyDerivedScan {
                scan_index: _,
                rule_name,
                data,
                schema,
            } => Ok(Arc::new(
                super::df_graph::locy_fixpoint::DerivedScanExec::new(
                    rule_name.clone(),
                    Arc::clone(data),
                    Arc::clone(schema),
                ),
            )),

            LogicalPlan::LocyProject {
                input,
                projections,
                target_types,
            } => self.plan_locy_project(input, projections, target_types, all_properties),

            LogicalPlan::LocyGenerate {
                input,
                name,
                args,
                outputs,
            } => self.plan_locy_generate(input, name, args, outputs, all_properties),

            LogicalPlan::LocyModelInvoke {
                input,
                invocations,
                classifier_registry,
                classifier_cache,
                classifier_provenance_store,
                path_context_handles,
            } => {
                let input_plan = self.plan_internal(input, all_properties)?;
                // Phase D D2 runtime: inject the Xervo embedder runtime
                // from graph_ctx at physical lowering. The logical plan
                // is graph_ctx-agnostic; the physical exec carries the
                // shared `Arc<ModelRuntime>` needed to embed
                // `semantic_match` query literals.
                let xervo_runtime =
                    super::df_graph::locy_model_invoke::XervoRuntimeHandle(
                        self.graph_ctx.xervo_runtime().cloned(),
                    );
                // Phase D D1 graph-structural runtime: lift registry +
                // storage + L0 snapshot from graph_ctx. Construction
                // mirrors `execute_algo_procedure` in procedure_call.rs.
                let graph_algo = {
                    let l0_mgr = self.graph_ctx.l0_context().read_view();
                    let l0_buffers = self.graph_ctx.l0_context().current_l0.as_ref().map(
                        |current| super::df_graph::locy_model_invoke::L0Buffers {
                            current: current.clone(),
                            transaction: self.graph_ctx.l0_context().transaction_l0.clone(),
                            pending_flush: self.graph_ctx.l0_context().pending_flush_l0s.clone(),
                        },
                    );
                    super::df_graph::locy_model_invoke::GraphAlgoHandle {
                        registry: self.graph_ctx.algo_registry().cloned(),
                        storage: Some(self.graph_ctx.storage().clone()),
                        l0_manager: l0_mgr,
                        property_manager: Some(self.graph_ctx.property_manager().clone()),
                        l0_buffers,
                        warnings: Arc::clone(self.graph_ctx.warnings()),
                    }
                };
                Ok(Arc::new(
                    super::df_graph::locy_model_invoke::LocyModelInvokeExec::new(
                        input_plan,
                        invocations.clone(),
                        Arc::clone(classifier_registry),
                        classifier_cache.as_ref().map(Arc::clone),
                        classifier_provenance_store.as_ref().map(Arc::clone),
                        path_context_handles.clone(),
                        xervo_runtime,
                        graph_algo,
                    ),
                ))
            }

            LogicalPlan::LocyProgram {
                strata,
                commands,
                derived_scan_registry,
                max_iterations,
                timeout,
                max_derived_bytes,
                deterministic_best_by,
                strict_probability_domain,
                probability_epsilon,
                exact_probability,
                max_bdd_variables,
                top_k_proofs,
                semiring_kind,
                classifier_registry,
                classifier_provenance_store,
            } => {
                let output_schema = super::df_graph::locy_program::stats_schema();

                Ok(Arc::new(
                    super::df_graph::locy_program::LocyProgramExec::new_with_semiring_classifiers_and_provenance(
                        strata.clone(),
                        commands.clone(),
                        Arc::clone(derived_scan_registry),
                        Arc::clone(&self.plugin_registry),
                        Arc::clone(&self.graph_ctx),
                        Arc::clone(&self.session_ctx),
                        Arc::clone(&self.storage),
                        Arc::clone(&self.schema),
                        self.params.clone(),
                        output_schema,
                        *max_iterations,
                        *timeout,
                        *max_derived_bytes,
                        *deterministic_best_by,
                        *strict_probability_domain,
                        *probability_epsilon,
                        *exact_probability,
                        *max_bdd_variables,
                        *top_k_proofs,
                        *semiring_kind,
                        Arc::clone(classifier_registry),
                        classifier_provenance_store.as_ref().map(Arc::clone),
                    ),
                ))
            }

            // DDL operations should be handled separately
            LogicalPlan::CreateVectorIndex { .. }
            | LogicalPlan::CreateSparseIndex { .. }
            | LogicalPlan::CreateInvertedIndex { .. }
            | LogicalPlan::CreateFullTextIndex { .. }
            | LogicalPlan::CreateScalarIndex { .. }
            | LogicalPlan::CreateJsonFtsIndex { .. }
            | LogicalPlan::DropIndex { .. }
            | LogicalPlan::ShowIndexes { .. }
            | LogicalPlan::Backup { .. }
            | LogicalPlan::ShowDatabase
            | LogicalPlan::ShowConfig
            | LogicalPlan::ShowStatistics
            | LogicalPlan::Vacuum
            | LogicalPlan::Checkpoint
            | LogicalPlan::CopyTo { .. }
            | LogicalPlan::CopyFrom { .. }
            | LogicalPlan::CreateLabel(_)
            | LogicalPlan::CreateEdgeType(_)
            | LogicalPlan::AlterLabel(_)
            | LogicalPlan::AlterEdgeType(_)
            | LogicalPlan::DropLabel(_)
            | LogicalPlan::DropEdgeType(_)
            | LogicalPlan::CreateConstraint(_)
            | LogicalPlan::DropConstraint(_)
            | LogicalPlan::ShowConstraints(_)
            | LogicalPlan::Explain { .. } => {
                Err(anyhow!("DDL/Admin operations should be handled separately"))
            }
        }
    }

    /// Like `plan_internal`, but propagates alias mappings to Sort nodes.
    /// This is used when a Project wraps a Sort (possibly through Limit)
    /// so that ORDER BY can reference projection aliases.
    fn plan_internal_with_aliases(
        &self,
        logical: &LogicalPlan,
        all_properties: &HashMap<String, HashSet<String>>,
        alias_map: &HashMap<String, Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match logical {
            LogicalPlan::Sort { input, order_by } => {
                self.plan_sort(input, order_by, all_properties, alias_map)
            }
            LogicalPlan::Limit { input, skip, fetch } => {
                let (input, skip, fetch) =
                    self.resolve_limit_counts(input, skip.as_ref(), fetch.as_ref())?;
                // Propagate aliases through Limit to reach Sort
                let input_plan =
                    self.plan_internal_with_aliases(&input, all_properties, alias_map)?;
                Ok(Self::limit_exec(input_plan, skip, fetch))
            }
            // For all other nodes, fall through to normal planning
            _ => self.plan_internal(logical, all_properties),
        }
    }

    /// Apply a node-level filter to a scan or lookup plan.
    ///
    /// Wraps the input plan with a `FilterExec` if `filter` is `Some`.
    /// Builds a `TranslationContext` marking `variable` as `VariableKind::Node`
    /// for correct expression translation.
    /// Extract a VID literal from a Cypher filter expression for scan-level
    /// optimization. Looks for `_vid = <int>` patterns (produced by the
    /// `id()` → `_vid` rewrite). Returns the VID if found, enabling L0
    /// short-circuit and Lance _vid pushdown inside the scan.
    /// Extract VID(s) from a Cypher WHERE filter for scan-level pushdown.
    ///
    /// Returns the list of VIDs the filter constrains for `variable`, or
    /// `None` if the filter doesn't contain a recognised `_vid = lit` /
    /// `_vid IN (lit, ...)` predicate. A single-element vec means single-VID
    /// pushdown; multi-element vec means IN-list pushdown. See issue #55 PR #4.
    fn extract_vid_from_cypher_filter(
        filter: Option<&Expr>,
        variable: &str,
        params: &uni_common::Params,
    ) -> Option<Vec<u64>> {
        use uni_cypher::ast::BinaryOp;
        let filter = filter?;
        match filter {
            Expr::BinaryOp {
                left,
                op: BinaryOp::Eq,
                right,
            } => {
                // Check: variable._vid = literal/param
                if let Expr::Property(var_expr, prop) = left.as_ref()
                    && let Expr::Variable(v) = var_expr.as_ref()
                    && v == variable
                    && prop == "_vid"
                {
                    return Self::resolve_vid_value(right, params).map(|v| vec![v]);
                }
                // Check: literal/param = variable._vid
                if let Expr::Property(var_expr, prop) = right.as_ref()
                    && let Expr::Variable(v) = var_expr.as_ref()
                    && v == variable
                    && prop == "_vid"
                {
                    return Self::resolve_vid_value(left, params).map(|v| vec![v]);
                }
                None
            }
            Expr::In { expr, list } => {
                // Check: variable._vid IN (literals)
                let Expr::Property(var_expr, prop) = expr.as_ref() else {
                    return None;
                };
                let Expr::Variable(v) = var_expr.as_ref() else {
                    return None;
                };
                if v != variable || prop != "_vid" {
                    return None;
                }
                if let Expr::Parameter(name) = list.as_ref()
                    && let Some(uni_common::Value::List(values)) = params.get(name)
                {
                    let mut vids: Vec<u64> = values
                        .iter()
                        .map(|v| match v {
                            uni_common::Value::Int(i) => Some(*i as u64),
                            _ => v.as_u64(),
                        })
                        .collect::<Option<_>>()?;
                    vids.sort_unstable();
                    vids.dedup();
                    return Some(vids);
                }
                let Expr::List(items) = list.as_ref() else {
                    return None;
                };
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(Self::resolve_vid_value(item, params)?);
                }
                if out.is_empty() { None } else { Some(out) }
            }
            Expr::BinaryOp {
                left,
                op: BinaryOp::And,
                right,
            } => Self::extract_vid_from_cypher_filter(Some(left), variable, params)
                .or_else(|| Self::extract_vid_from_cypher_filter(Some(right), variable, params)),
            _ => None,
        }
    }

    /// Build a physical `_vid = literal` filter expression for scan-level
    /// optimization (single-VID case). For multi-VID IN-list, use
    /// `GraphScanExec::vid_list_filter` directly — it bypasses the
    /// PhysicalExpr roundtrip.
    fn build_vid_physical_filter(
        col_name: &str,
        vid: u64,
    ) -> Arc<dyn datafusion::physical_expr::PhysicalExpr> {
        use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new(col_name, 0)),
            datafusion::logical_expr::Operator::Eq,
            Arc::new(Literal::new(datafusion::common::ScalarValue::UInt64(Some(
                vid,
            )))),
        ))
    }

    fn resolve_vid_value(expr: &Expr, params: &uni_common::Params) -> Option<u64> {
        match expr {
            Expr::Literal(CypherLiteral::Integer(v)) if *v >= 0 => Some(*v as u64),
            Expr::Parameter(name) => match params.get(name) {
                Some(uni_common::Value::Int(v)) if *v >= 0 => Some(*v as u64),
                _ => None,
            },
            _ => None,
        }
    }

    /// AND-combine a non-empty list of predicates into a single `Expr`.
    /// Trivial for length 0/1 (returns true / the single expr); folds left
    /// for length >= 2.
    fn and_join_predicates(mut preds: Vec<Expr>) -> Expr {
        if preds.is_empty() {
            return uni_cypher::ast::Expr::TRUE;
        }
        let mut acc = preds.remove(0);
        for p in preds {
            acc = Expr::BinaryOp {
                left: Box::new(acc),
                op: uni_cypher::ast::BinaryOp::And,
                right: Box::new(p),
            };
        }
        acc
    }

    /// Build the indexed-property pushdown for a vertex scan: a Lance SQL
    /// filter string AND an Arrow-side `PhysicalExpr`, both derived from the
    /// same set of indexed-property conjuncts.
    ///
    /// - The Lance string lets a scalar index serve the lookup against on-disk
    ///   data: equality / `IN` (issue #57) and, since perf audit F1, ranges,
    ///   `STARTS WITH` prefixes and null tests.
    /// - The Arrow filter applies to the merged (Lance + L0) batch in-process,
    ///   so L0 rows that haven't been flushed yet are still index-bounded.
    ///
    /// The two halves are deliberately not the same predicate. The Arrow
    /// filter is the original conjunct (parameters resolved), translated with
    /// Cypher semantics; the Lance half is a type-exact rendering that may
    /// accept *more* rows — `n.x < 9.5` on an INT column goes to Lance as
    /// `x < 10`, a prefix as a half-open string range. Both sit below the
    /// outer `FilterExec`, which re-applies the whole WHERE.
    ///
    /// Returns `None` when no indexed predicate exists or any parameter of an
    /// indexed equality fails to resolve — in that case the planner falls back
    /// to the regular post-scan `FilterExec`. See issue #57.
    /// The index candidate prefilter for a scan of `variable` (C11, C24): an
    /// inverted index's terms for an `ANY(x IN n.p WHERE x IN …)` conjunct,
    /// else a JSON full-text index's text for a `CONTAINS` on the column or a
    /// path in it, with parameters resolved.
    ///
    /// `None` when there is no such conjunct; when an inverted term is not a
    /// string (the index holds string terms only, so it could not vouch for a
    /// non-string match); when a `CONTAINS` term is not a string or is one the
    /// storage filter cannot render exactly (`%`, `_`); or when the view is
    /// pinned (a transaction included) or forked: the postings are maintained
    /// for primary's newest state, and a vertex deleted since a pinned version
    /// is gone from them while that version still sees it.
    fn candidate_prefilter(
        &self,
        filter: Option<&Expr>,
        variable: &str,
        label_id: u16,
    ) -> Option<crate::query::df_graph::scan::CandidatePrefilter> {
        use crate::query::df_graph::scan::CandidatePrefilter;
        let filter = filter?;
        let storage = self.graph_ctx.storage();
        if storage.version_high_water_mark().is_some() || storage.fork_scope().is_some() {
            return None;
        }
        let analyzer = crate::query::pushdown::IndexAwareAnalyzer::new(&self.schema);
        let strategy = analyzer.analyze(filter, variable, label_id);
        let inverted = strategy
            .inverted_prefilters
            .into_iter()
            .find_map(|(property, list)| {
                let values: Vec<uni_common::Value> = match &list {
                    Expr::List(items) => items
                        .iter()
                        .map(|item| match item {
                            Expr::Literal(lit) => Some(lit.to_value()),
                            _ => None,
                        })
                        .collect::<Option<_>>()?,
                    Expr::Parameter(name) => match self.params.get(name)? {
                        uni_common::Value::List(items) => items.clone(),
                        _ => return None,
                    },
                    _ => return None,
                };
                let mut terms = Vec::with_capacity(values.len());
                for value in values {
                    match value {
                        uni_common::Value::String(s) => terms.push(s),
                        // `x IN [null]` is never true.
                        uni_common::Value::Null => {}
                        _ => return None,
                    }
                }
                Some(CandidatePrefilter::Inverted { property, terms })
            });
        if inverted.is_some() {
            return inverted;
        }
        let label_name = self.schema.label_name_by_id(label_id)?;
        strategy
            .json_fts_predicates
            .into_iter()
            .find_map(|(column, term, _path)| {
                let term = match &term {
                    Expr::Literal(uni_cypher::ast::CypherLiteral::String(s)) => s.clone(),
                    Expr::Parameter(name) => self.params.get(name)?.as_str()?.to_string(),
                    _ => return None,
                };
                let cfg = self.schema.indexes.iter().find_map(|idx| match idx {
                    uni_common::core::schema::IndexDefinition::JsonFullText(cfg)
                        if cfg.label == *label_name && cfg.column == column =>
                    {
                        Some(cfg)
                    }
                    _ => None,
                })?;
                let derived = cfg.derived_column();
                if !self
                    .schema
                    .properties
                    .get(label_name)
                    .is_some_and(|p| p.contains_key(&derived))
                {
                    return None;
                }
                // The storage filter must render the substring exactly.
                uni_store::backend::types::FilterExpr::StringMatch {
                    column: derived.clone(),
                    kind: uni_store::backend::types::StringMatchKind::Contains,
                    pattern: term.clone(),
                }
                .to_sql()
                .ok()?;
                Some(CandidatePrefilter::JsonText {
                    source: column,
                    derived,
                    paths: cfg.paths.clone(),
                    term,
                })
            })
    }

    fn build_indexed_property_pushdown(
        &self,
        filter: Option<&Expr>,
        above: Option<&Expr>,
        variable: &str,
        label_id: u16,
        scan_schema: &SchemaRef,
    ) -> Option<(String, Arc<dyn datafusion::physical_expr::PhysicalExpr>)> {
        let analyzer = crate::query::pushdown::IndexAwareAnalyzer::new(&self.schema);
        let mut strategy = filter
            .map(|f| analyzer.analyze(f, variable, label_id))
            .unwrap_or_default();
        // A conjunct the logical planner left above the scan (a comparison
        // with `datetime(...)` is not a pushable operand) still bounds the
        // key; it is applied in full by that `Filter` too.
        if let Some(above) = above {
            strategy
                .keyed_predicates
                .extend(analyzer.analyze(above, variable, label_id).keyed_predicates);
        }
        // No key bound where the index cannot vouch for the view: a pinned
        // snapshot (a transaction's included) may predate the key columns,
        // and a fork's branch holds them all NULL (widened, never
        // backfilled). The same rule as `candidate_prefilter`.
        let keyed: &[crate::query::pushdown::KeyedPredicate] = {
            let storage = self.graph_ctx.storage();
            if storage.version_high_water_mark().is_some() || storage.fork_scope().is_some() {
                &[]
            } else {
                &strategy.keyed_predicates
            }
        };
        if strategy.indexed_equality_columns.is_empty()
            && strategy.indexed_range_columns.is_empty()
            && keyed.is_empty()
        {
            return None;
        }

        // Collect lance_predicates that touch an indexed column. Other
        // lance_predicates (e.g. range on non-indexed props) are deliberately
        // left for the outer FilterExec: pushing them inside the scan
        // would also filter L0 rows that match the indexed conjunct but not
        // the residual conjunct on the SAME row — which is fine — but the
        // outer FilterExec already handles them, so keeping the boundary
        // simple keeps the merge behaviour obvious.
        let label_name = self.schema.label_name_by_id(label_id)?;
        let label_props = self.schema.label_properties(label_name);
        let column_type_of = |col: &str| label_props.and_then(|p| p.get(col)).map(|m| &m.r#type);
        let mut indexed_preds: Vec<Expr> = Vec::new();
        for pred in &strategy.lance_predicates {
            if let Some(col) = crate::query::pushdown::predicate_target_column(pred, variable)
                && matches!(
                    pred,
                    Expr::In { .. }
                        | Expr::BinaryOp {
                            op: uni_cypher::ast::BinaryOp::Eq,
                            ..
                        }
                )
                && strategy
                    .indexed_equality_columns
                    .iter()
                    .any(|(c, _)| c == &col)
            {
                let resolved = crate::query::pushdown::substitute_params(pred, &self.params)?;
                // Lance coerces the literal to the column type, and refuses
                // when it cannot (`n.x = 41.5` on an INT column failed the
                // whole query). Such a predicate stays with the outer
                // `FilterExec`, which applies Cypher's comparison semantics.
                if !index_operand_fits_column(&resolved, column_type_of(&col)) {
                    continue;
                }
                indexed_preds.push(resolved);
            }
        }
        let mut lance_expr = crate::query::pushdown::LanceFilterGenerator::generate_expr(
            &indexed_preds,
            variable,
            label_props,
        );

        // Ranges, prefixes and null tests (F1). Each conjunct goes to Lance in
        // its type-exact rendering and to the Arrow filter as written; one
        // that has no exact rendering is skipped and left to the outer
        // `FilterExec` alone.
        if !strategy.indexed_range_columns.is_empty() {
            let mut range_parts = Vec::new();
            for conj in filter
                .map(crate::query::pushdown::conjuncts)
                .unwrap_or_default()
            {
                let Some(col) = crate::query::pushdown::predicate_target_column(conj, variable)
                else {
                    continue;
                };
                if !strategy
                    .indexed_range_columns
                    .iter()
                    .any(|(c, _)| c == &col)
                {
                    continue;
                }
                let Some(resolved) = crate::query::pushdown::substitute_params(conj, &self.params)
                else {
                    continue;
                };
                if let Some(part) = crate::query::pushdown::indexed_range_filter(
                    &resolved,
                    variable,
                    column_type_of(&col),
                ) {
                    range_parts.push(part);
                    indexed_preds.push(resolved);
                }
            }
            lance_expr = uni_store::backend::types::FilterExpr::all(
                std::iter::once(lance_expr).chain(range_parts),
            );
        }
        // Keyed properties (DATETIME, ...). The bound on the key goes to Lance
        // only; the Arrow filter keeps the conjunct as written, because
        // unflushed rows have no key columns, and the outer `FilterExec`
        // re-applies it too. A key bound is a superset, never the answer.
        // A keyed conjunct whose Arrow translation fails is skipped on its
        // own, leaving the other conjuncts' pushdown in place.
        let mut variable_kinds = HashMap::new();
        variable_kinds.insert(variable.to_string(), VariableKind::Node);
        let mut variable_labels = HashMap::new();
        variable_labels.insert(variable.to_string(), label_name.to_string());
        let ctx = TranslationContext {
            statement_time: self.graph_ctx.statement_time(),
            parameters: self.params.clone(),
            variable_labels,
            variable_kinds,
            ..Default::default()
        };
        // A key path's conjunct (`n.m.k = c`) has no Arrow translation (only
        // the Cypher filter compiler reads into a map), so its bound goes to
        // Lance alone, as the `ext_id` equality's does: the filters above the
        // scan (`apply_scan_filter` and the `Filter` it came from) apply the
        // conjunct to every row, unflushed ones included.
        let mut lance_only = false;
        if !keyed.is_empty() {
            let mut key_parts = Vec::new();
            for predicate in keyed {
                let Some(bound) =
                    predicate.lance_bound(&self.params, self.graph_ctx.statement_time())
                else {
                    continue;
                };
                if !self.translates_to_physical(&predicate.conjunct, &ctx, scan_schema) {
                    if matches!(
                        predicate.key.kind,
                        uni_common::core::schema::KeyKind::MapPath { .. }
                    ) {
                        key_parts.push(bound);
                        lance_only = true;
                    }
                    continue;
                }
                key_parts.push(bound);
                indexed_preds.push(predicate.conjunct.clone());
            }
            lance_expr = uni_store::backend::types::FilterExpr::all(
                std::iter::once(lance_expr).chain(key_parts),
            );
        }
        if indexed_preds.is_empty() && !lance_only {
            return None;
        }

        // Render the Lance SQL filter string for storage-side pushdown. A
        // conjunct the dialect cannot spell is dropped (a superset, which the
        // filters above re-apply); nothing left means nothing to push.
        let lance_expr = lance_expr.sql_pushable();
        if lance_expr.is_trivially_true() {
            return None;
        }
        let lance_str = lance_expr.to_sql().ok()?;

        // Build the Arrow-side PhysicalExpr from the same predicates. The
        // GraphScanExec applies it to the merged (Lance+L0) batch so the
        // scan output is index-bounded regardless of where the data lives.
        if indexed_preds.is_empty() {
            let always: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
                Arc::new(datafusion::physical_expr::expressions::Literal::new(
                    datafusion::scalar::ScalarValue::Boolean(Some(true)),
                ));
            return Some((lance_str, always));
        }
        let combined = Self::and_join_predicates(indexed_preds.clone());
        let df_filter = cypher_expr_to_df(&combined, Some(&ctx)).ok()?;
        let session = self.session_ctx.read();
        let physical = self
            .create_physical_filter_expr(&df_filter, scan_schema, &session)
            .ok()?;
        Some((lance_str, physical))
    }

    /// Whether `expr` translates to a physical filter over `scan_schema`.
    fn translates_to_physical(
        &self,
        expr: &Expr,
        ctx: &TranslationContext,
        scan_schema: &SchemaRef,
    ) -> bool {
        let Ok(df_filter) = cypher_expr_to_df(expr, Some(ctx)) else {
            return false;
        };
        let session = self.session_ctx.read();
        self.create_physical_filter_expr(&df_filter, scan_schema, &session)
            .is_ok()
    }

    /// Wraps a leaf scan plan so surviving row identities feed the SSI read-set.
    ///
    /// No-op unless the current transaction has an optimistic read-set (a
    /// read-write transaction begun under `UniConfig::ssi_enabled`), so the wrap
    /// self-gates at runtime — when SSI is off, `occ_read_set` is `None` and the
    /// plan is returned verbatim. Must be inserted above the residual `FilterExec`
    /// and below any structural projection so the `{var}._vid` / `{var}._eid`
    /// columns are still present.
    fn wrap_read_set_recording(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        variable: &str,
    ) -> Arc<dyn ExecutionPlan> {
        let has_read_set = self
            .graph_ctx
            .l0_context()
            .transaction_l0
            .as_ref()
            .is_some_and(|l0| l0.read().occ_read_set.is_some());
        if !has_read_set {
            return plan;
        }
        Arc::new(ReadSetRecordingExec::new(
            plan,
            self.graph_ctx.clone(),
            variable,
        ))
    }

    fn apply_scan_filter(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        variable: &str,
        filter: Option<&Expr>,
        label_name: Option<&str>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(filter_expr) = filter else {
            return Ok(plan);
        };

        let mut variable_kinds = HashMap::new();
        variable_kinds.insert(variable.to_string(), VariableKind::Node);
        let mut variable_labels = HashMap::new();
        if let Some(label) = label_name {
            variable_labels.insert(variable.to_string(), label.to_string());
        }
        let ctx = TranslationContext {
            statement_time: self.graph_ctx.statement_time(),
            parameters: self.params.clone(),
            variable_labels,
            variable_kinds,
            ..Default::default()
        };
        let df_filter = cypher_expr_to_df(filter_expr, Some(&ctx))?;

        let schema = plan.schema();

        let session = self.session_ctx.read();
        let physical_filter = self.create_physical_filter_expr(&df_filter, &schema, &session)?;

        Ok(Arc::new(FilterExec::try_new(physical_filter, plan)?))
    }

    /// Apply a filter to a schemaless traverse plan (TraverseMainByType).
    ///
    /// Builds a `TranslationContext` with the appropriate variable kinds for
    /// source, target, edge, and path variables, then creates and applies the
    /// filter. Used by both VLP (target_filter) and fixed-length (edge_filter)
    /// branches of TraverseMainByType planning.
    #[expect(clippy::too_many_arguments)]
    fn apply_schemaless_traverse_filter(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        filter_expr: Option<&Expr>,
        source_variable: &str,
        target_variable: &str,
        step_variable: Option<&str>,
        path_variable: Option<&str>,
        is_variable_length: bool,
        optional: bool,
        optional_pattern_vars: &HashSet<String>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(filter_expr) = filter_expr else {
            return Ok(plan);
        };

        let mut variable_kinds = HashMap::new();
        variable_kinds.insert(source_variable.to_string(), VariableKind::Node);
        variable_kinds.insert(target_variable.to_string(), VariableKind::Node);
        if let Some(sv) = step_variable {
            variable_kinds.insert(sv.to_string(), VariableKind::edge_for(is_variable_length));
        }
        if let Some(pv) = path_variable {
            variable_kinds.insert(pv.to_string(), VariableKind::Path);
        }
        let ctx = TranslationContext {
            statement_time: self.graph_ctx.statement_time(),
            parameters: self.params.clone(),
            variable_kinds,
            ..Default::default()
        };
        let df_filter = cypher_expr_to_df(filter_expr, Some(&ctx))?;
        let schema = plan.schema();
        let session = self.session_ctx.read();
        let physical_filter = self.create_physical_filter_expr(&df_filter, &schema, &session)?;

        if optional {
            Ok(Arc::new(OptionalFilterExec::new(
                plan,
                physical_filter,
                optional_pattern_vars.clone(),
            )))
        } else {
            Ok(Arc::new(FilterExec::try_new(physical_filter, plan)?))
        }
    }

    /// Plan an external ID lookup.
    fn plan_ext_id_lookup(
        &self,
        variable: &str,
        ext_id: &str,
        filter: Option<&Expr>,
        optional: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Collect properties needed from the filter
        let properties = if let Some(filter_expr) = filter {
            crate::query::df_expr::collect_properties(filter_expr)
                .into_iter()
                .filter(|(var, _)| var == variable)
                .map(|(_, prop)| prop)
                .collect()
        } else {
            vec![]
        };

        let lookup_plan: Arc<dyn ExecutionPlan> = Arc::new(GraphExtIdLookupExec::new(
            self.graph_ctx.clone(),
            variable.to_string(),
            ext_id.to_string(),
            properties,
            optional,
        ));

        self.apply_scan_filter(lookup_plan, variable, filter, None)
    }

    /// Plan an UNWIND operation.
    ///
    /// UNWIND expands a list expression into multiple rows.
    fn plan_unwind(
        &self,
        input: LogicalPlan,
        expr: Expr,
        variable: String,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Recursively plan the input
        let mut input_plan = self.plan_internal(&input, all_properties)?;

        // Drop the source list when the planner proved nothing above reads it.
        // Without this the list rides through every operator above, and a
        // traversal replicates it once per fan-out row (#184).
        let mut drop_source = match &expr {
            Expr::Variable(name) => all_properties
                .get(crate::query::planner::DEAD_UNWIND_SOURCES_KEY)
                .filter(|dead| dead.contains(name))
                .map(|_| name.clone()),
            _ => None,
        };

        // Anything but a column, a parameter or a constant is computed by the
        // expression compiler into a hidden column first, and the operator
        // unwinds that column. The operator's own row evaluator knew a handful
        // of functions and answered `[]` for every other call and `NULL` for
        // every other expression, so `UNWIND labels(n)` produced no rows and
        // `UNWIND [id(n)]` produced `[]` — silently, while the same expression
        // under `WITH` or `RETURN` was right.
        let mut expr = expr;
        let is_column = matches!(&expr, Expr::Variable(name) if input_plan.schema().column_with_name(name).is_some());
        if !is_column && !matches!(expr, Expr::Parameter(_)) && !is_constant_literal(&expr) {
            let hidden = format!("__unwind_list_{variable}");
            input_plan = self.plan_project_from_input(
                input_plan,
                &[(Expr::Wildcard, None), (expr, Some(hidden.clone()))],
                Some(&input),
            )?;
            expr = Expr::Variable(hidden.clone());
            drop_source = Some(hidden);
        }

        let unwind = GraphUnwindExec::new_dropping_source(
            input_plan,
            expr,
            variable,
            self.params.clone(),
            drop_source.as_deref(),
        )
        .with_budget(self.graph_ctx.budget());

        Ok(Arc::new(unwind))
    }

    /// Plan a recursive CTE (`WITH RECURSIVE`).
    ///
    /// Creates a [`RecursiveCTEExec`] that stores the logical plans and
    /// re-plans/executes them iteratively at execution time.
    fn plan_recursive_cte(
        &self,
        cte_name: &str,
        initial: &LogicalPlan,
        recursive: &LogicalPlan,
        _all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(RecursiveCTEExec::new(
            cte_name.to_string(),
            initial.clone(),
            recursive.clone(),
            self.graph_ctx.clone(),
            self.session_ctx.clone(),
            self.storage.clone(),
            self.schema.clone(),
            self.params.clone(),
            self.mutation_ctx.clone(),
        )))
    }

    /// Records a declined rewrite in the query's counters and the
    /// process-wide metric.
    fn record_decline(&self, decline: &crate::query::diagnostics::Decline) {
        tracing::debug!(
            target: "uni_query::rewrites",
            code = decline.code,
            detail = ?decline.detail,
            "rewrite declined"
        );
        crate::query::diagnostics::emit_global_metric(decline);
        if let Some(counters) = self.graph_ctx.counters() {
            counters.add_rewrite_declined(decline.code);
        }
    }

    /// Unwraps a rewrite: the applied plan, or `None` after recording the
    /// decline.
    fn accept<T>(&self, rewrite: crate::query::diagnostics::Rewrite<T>) -> Option<T> {
        match rewrite {
            crate::query::diagnostics::Rewrite::Applied(t) => Some(t),
            crate::query::diagnostics::Rewrite::Declined(d) => {
                self.record_decline(&d);
                None
            }
        }
    }

    /// Plan a decorrelated subquery (`LogicalPlan::SubqueryJoin`).
    ///
    /// Builds `SubqueryJoinExec` over the planned input and the once-planned
    /// body. When that cannot be built exactly — a key whose sides differ in
    /// type, or a body the planner refuses — the decline is recorded and the
    /// subquery is answered per row, as it was before the pass rewrote it.
    fn plan_subquery_join(
        &self,
        input: &LogicalPlan,
        spec: &crate::query::decorrelate::SubqueryJoinSpec,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use crate::query::decorrelate::SubqueryFallback;
        let outer_plan = self.plan_internal(input, all_properties)?;
        let rewrite = self.build_subquery_join(Arc::clone(&outer_plan), input, spec)?;
        if let Some(plan) = self.accept(rewrite) {
            return Ok(plan);
        }
        match &spec.fallback {
            SubqueryFallback::Call(body) => self.plan_apply(input, body, all_properties),
            SubqueryFallback::Expressions(exprs) => {
                let schema = outer_plan.schema();
                let ctx = self.translation_context_for_plan(input);
                let session = self.session_ctx.read();
                let state = session.state();
                let compiler = self.expr_compiler(&state, Some(&ctx));
                let mut projections: Vec<(
                    Arc<dyn datafusion::physical_expr::PhysicalExpr>,
                    String,
                )> = schema
                    .fields()
                    .iter()
                    .enumerate()
                    .map(|(i, f)| {
                        (
                            Arc::new(datafusion::physical_expr::expressions::Column::new(
                                f.name(),
                                i,
                            ))
                                as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
                            f.name().clone(),
                        )
                    })
                    .collect();
                for (column, expr) in exprs {
                    projections.push((compiler.compile(expr, &schema)?, column.clone()));
                }
                Ok(Arc::new(ProjectionExec::try_new(projections, outer_plan)?))
            }
        }
    }

    /// The join half of [`Self::plan_subquery_join`].
    fn build_subquery_join(
        &self,
        outer_plan: Arc<dyn ExecutionPlan>,
        input: &LogicalPlan,
        spec: &crate::query::decorrelate::SubqueryJoinSpec,
    ) -> Result<crate::query::diagnostics::Rewrite<Arc<dyn ExecutionPlan>>> {
        use crate::query::decorrelate::SubqueryForm;
        use crate::query::df_graph::deep_stack_exec::DeepStackExec;
        use crate::query::df_graph::subquery_join::{JoinOutput, SubqueryJoinExec};
        use crate::query::diagnostics::{Decline, Rewrite};
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;

        let single = |plan: Arc<dyn ExecutionPlan>| -> Arc<dyn ExecutionPlan> {
            if plan.properties().output_partitioning().partition_count() > 1 {
                Arc::new(CoalescePartitionsExec::new(DeepStackExec::if_needed(
                    plan,
                    &self.graph_ctx,
                )))
            } else {
                plan
            }
        };

        // The body, planned once, with no outer reference left in it.
        let planner = self.graph_ctx.subquery_planner(&self.schema);
        let body_logical = match planner.plan(spec.body.clone()) {
            Ok(plan) => plan,
            Err(e) => {
                return Ok(Rewrite::Declined(Decline::with_detail(
                    "decorrelate.body_unplannable",
                    e.to_string(),
                )));
            }
        };
        let body_logical = merge_unwind_in_filters(body_logical, &self.params);
        self.warn_of_tests_no_node_passes(&body_logical);
        let body_properties = Self::properties_for(&body_logical);
        let body_plan = match self.plan_internal(&body_logical, &body_properties) {
            Ok(plan) => single(plan),
            Err(e) => {
                return Ok(Rewrite::Declined(Decline::with_detail(
                    "decorrelate.body_unplannable",
                    e.to_string(),
                )));
            }
        };
        let body_schema = body_plan.schema();
        let outer_plan = single(outer_plan);
        let outer_schema = outer_plan.schema();

        let column = |name: &str| body_schema.index_of(name).ok();
        let mut body_keys = Vec::with_capacity(spec.keys.len());
        let mut outer_keys = Vec::with_capacity(spec.keys.len());
        {
            let ctx = self.translation_context_for_plan(input);
            let session = self.session_ctx.read();
            let state = session.state();
            let compiler = self.expr_compiler(&state, Some(&ctx));
            for key in &spec.keys {
                let Some(b) = column(&key.body_column) else {
                    return Ok(Rewrite::Declined(Decline::new(
                        "decorrelate.body_unplannable",
                    )));
                };
                let outer = match compiler.compile(&key.outer, &outer_schema) {
                    Ok(expr) => expr,
                    Err(e) => {
                        return Ok(Rewrite::Declined(Decline::with_detail(
                            "decorrelate.key_type",
                            e.to_string(),
                        )));
                    }
                };
                let outer_type = outer.data_type(&outer_schema)?;
                let body_type = body_schema.field(b).data_type();
                if &outer_type != body_type || key_domain(body_type).is_none() {
                    return Ok(Rewrite::Declined(Decline::with_detail(
                        "decorrelate.key_type",
                        format!("{outer_type} = {body_type}"),
                    )));
                }
                body_keys.push(b);
                outer_keys.push(outer);
            }
        }
        let mut outputs = Vec::with_capacity(spec.outputs.len());
        for out in &spec.outputs {
            let value = match &out.value_column {
                Some(name) => match column(name) {
                    Some(i) => Some(i),
                    None => {
                        return Ok(Rewrite::Declined(Decline::new(
                            "decorrelate.body_unplannable",
                        )));
                    }
                },
                None => None,
            };
            outputs.push(JoinOutput {
                column: out.column.clone(),
                aggregate: out.aggregate,
                value,
            });
        }
        let form = match spec.form {
            SubqueryForm::Exists => "EXISTS",
            SubqueryForm::Count => "COUNT",
            SubqueryForm::Collect => "COLLECT",
            SubqueryForm::Call => "CALL",
        };
        Ok(Rewrite::Applied(Arc::new(SubqueryJoinExec::try_new(
            outer_plan, body_plan, outer_keys, body_keys, outputs, form,
        )?)))
    }

    /// Every property a logical plan reads, prepared the way [`Self::plan`]
    /// prepares them.
    fn properties_for(logical: &LogicalPlan) -> HashMap<String, HashSet<String>> {
        let mut all_properties = collect_properties_from_plan(logical);
        apply_passthrough_reconciliation(logical, &mut all_properties);
        crate::query::planner::mark_dead_unwind_sources(logical, &mut all_properties);
        crate::query::planner::relax_count_only_entities(logical, &mut all_properties);
        all_properties
    }

    /// Plan an Apply (correlated subquery) or SubqueryCall.
    fn plan_apply(
        &self,
        input: &LogicalPlan,
        subquery: &LogicalPlan,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use crate::query::df_graph::common::{infer_logical_plan_schema, may_change_labels};
        use crate::query::df_graph::mutation_common::{any_property_schema, relabeled_by};

        // 1. Plan input physically
        let input_exec = self.plan_internal(input, all_properties)?;

        // Once labels have changed, a body can write a property of another
        // type than the `MATCH` typed its column with. It then runs on rows
        // whose properties are encoded, and hands those on.
        let relabels = may_change_labels(
            subquery,
            self.graph_ctx.procedure_registry().map(Arc::as_ref),
        );
        let encodes_properties =
            relabels || (subquery.contains_writes() && relabeled_by(&input_exec));
        let input_schema = if encodes_properties {
            any_property_schema(&input_exec.schema())
        } else {
            input_exec.schema()
        };

        // 1a. Unit-subquery unwrap: write-only `CALL { ... }` (no inner
        // RETURN) is wrapped in `Limit { fetch: Some(0), input: Set/... }` by
        // the planner so the subquery emits zero rows. At the physical layer,
        // `GlobalLimitExec(fetch=0)` short-circuits and never polls its input
        // — so the embedded write operator never runs. Strip that wrapper so
        // the side effect executes per outer row; output emptiness is still
        // signaled via the schema (sub_schema has no fields → unit detection
        // in `GraphApplyExec`).
        let subquery_effective = match subquery {
            LogicalPlan::Limit {
                input: inner,
                skip: None,
                fetch: Some(crate::query::planner::CountExpr::Const(0)),
            } => inner.as_ref(),
            _ => subquery,
        };

        // 2. Infer subquery output schema from logical plan + UniSchema metadata.
        // Use the ORIGINAL (still-wrapped) subquery so a unit subquery resolves
        // to an empty schema, which `GraphApplyExec` reads as the unit signal.
        //
        // A node-yielding procedure is the exception: its columns depend on
        // what the clauses after it read from the node (`node.k`, `RETURN
        // node`), which the logical walk cannot type — it saw one `Utf8`
        // column, so `id(node)` after a second `CALL` failed to plan with
        // `No field named "node._vid"`. Plan it here with those requirements
        // and take its schema; each row's sub-plan is planned with the same
        // requirements (`with_subplan_properties`), so they agree.
        let node_yield_properties =
            node_yield_subplan_properties(subquery_effective, all_properties);
        let sub_schema = match &node_yield_properties {
            Some(extra) => {
                let mut properties = collect_properties_from_plan(subquery_effective);
                for (var, props) in extra {
                    properties
                        .entry(var.clone())
                        .or_default()
                        .extend(props.iter().cloned());
                }
                self.plan_internal(subquery_effective, &properties)?
                    .schema()
            }
            None => infer_logical_plan_schema(
                subquery,
                &self.schema,
                self.graph_ctx.procedure_registry().map(Arc::as_ref),
            ),
        };

        // 3. Merge schemas: subquery fields override input fields with the
        //    same name. The subquery's RETURN list is authoritative for the
        //    names it lists, which is what `CALL { WITH n SET n.x = ...
        //    RETURN n }` semantically requires — the outer plan must see the
        //    post-SET `n`, not the pre-SET copy carried through from the
        //    correlated input. For correlated subqueries that don't re-emit
        //    an imported variable (EXISTS, COUNT, non-SET CALLs), there is no
        //    name collision and behavior is unchanged.
        let sub_field_names: HashSet<&str> = sub_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        // Input columns whose name collides with a subquery RETURN field are
        // dropped (sub wins). Dotted columns (`v.prop`) whose base variable
        // `v` is overridden by the subquery are kept in the schema (so the
        // expr compiler resolves `v.prop` via the flat-column path) but at
        // data-fill time they're refreshed from the post-SET bare `v` Map
        // in the subquery output. See `append_cross_join_row` /
        // `kept_input_overrides`.
        let kept_input_indices: Vec<usize> = input_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| !sub_field_names.contains(f.name().as_str()))
            .map(|(i, _)| i)
            .collect();
        // For each kept input column, pre-compute whether it should be
        // sourced from the subquery's bare entity Map instead of the input
        // batch. Some((var, prop)) means refresh `var.prop` from
        // `sub_row[var]`; None means slice from input as usual.
        let kept_input_overrides: Vec<Option<(String, String)>> = kept_input_indices
            .iter()
            .map(|&i| {
                let name = input_schema.field(i).name();
                let (base, field) = crate::query::df_expr::split_column(name, |base| {
                    sub_field_names.contains(base)
                })?;
                Some((base.to_string(), field.to_string()))
            })
            .collect();
        let mut fields: Vec<Arc<arrow_schema::Field>> = kept_input_indices
            .iter()
            .map(|&i| input_schema.fields()[i].clone())
            .collect();
        fields.extend(sub_schema.fields().iter().cloned());
        let output_schema: SchemaRef = Arc::new(Schema::new(fields));

        let apply = GraphApplyExec::new(
            input_exec,
            subquery_effective.clone(),
            self.graph_ctx.clone(),
            self.session_ctx.clone(),
            self.storage.clone(),
            self.schema.clone(),
            self.params.clone(),
            output_schema,
            kept_input_indices,
            kept_input_overrides,
            self.mutation_ctx.clone(),
        )
        .with_label_changes(relabels, encodes_properties);
        Ok(Arc::new(match node_yield_properties {
            Some(extra) => apply.with_subplan_properties(extra),
            None => apply,
        }))
    }

    /// Plan a vector KNN search.
    ///
    /// `k` is `None` when no `LIMIT` sized the search; the configured default
    /// (`UniConfig::vector_knn_default_k`) applies, and the exec warns when
    /// it returns exactly that many rows.
    #[expect(
        clippy::too_many_arguments,
        reason = "one argument per `LogicalPlan::VectorKnn` field plus the property map"
    )]
    fn plan_vector_knn(
        &self,
        label_id: u16,
        variable: &str,
        property: &str,
        query_expr: Expr,
        k: Option<usize>,
        optional: bool,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (k, k_defaulted) = match k {
            Some(k) => (k, false),
            None => (self.graph_ctx.vector_knn_default_k(), true),
        };
        let label_name = self
            .schema
            .label_name_by_id(label_id)
            .ok_or_else(|| anyhow!("Unknown label ID: {}", label_id))?;

        let target_properties = self.resolve_properties(variable, label_name, all_properties);

        // M5b follow-up #4 (IndexProbeExec bridge): look up the index by
        // name for this `(label, property)` pair, then ask the plugin
        // registry whether a live `IndexHandle` has been registered under
        // that name. If yes, dispatch the probe through the plugin handle
        // via `VectorSource::Plugin`; if no, fall through to the native
        // `StorageManager::vector_search` path (preserves the "no behavior
        // change for built-ins" invariant — native vector indexes never
        // register a handle in this table).
        let plugin_source = self
            .schema
            .online_vector_index(label_name, property)
            .and_then(|cfg| {
                self.plugin_registry
                    .index_handle(&cfg.name)
                    .map(|entry| (cfg.name.clone(), entry))
            });

        let knn = if let Some((index_name, entry)) = plugin_source {
            tracing::debug!(
                target: "uni.plugin.registry",
                index_kind = %entry.kind.0,
                index_name = %index_name,
                "plan_vector_knn: dispatching via plugin IndexHandle"
            );
            GraphVectorKnnExec::with_plugin_source(
                self.graph_ctx.clone(),
                label_id,
                label_name,
                variable.to_string(),
                property.to_string(),
                query_expr,
                k,
                self.params.clone(),
                target_properties,
                entry.kind,
                entry.handle,
            )
        } else {
            GraphVectorKnnExec::new(
                self.graph_ctx.clone(),
                label_id,
                label_name,
                variable.to_string(),
                property.to_string(),
                query_expr,
                k,
                self.params.clone(),
                target_properties,
            )
        };
        let knn = knn.with_k_defaulted(k_defaulted).with_optional(optional);

        // SSI read-set: a vector-KNN result is a set of *real* graph vertices
        // (the exec emits `{variable}._vid` from the native/plugin index over the
        // actual store), each of which a concurrent transaction can write. A
        // read-write antidependency through a KNN read must therefore abort, so
        // record the matched vids — exactly as `plan_scan` does for label scans.
        Ok(self.wrap_read_set_recording(Arc::new(knn), variable))
    }

    /// Plan a procedure call.
    fn plan_procedure_call(
        &self,
        procedure_name: &str,
        (arguments, judged): (&[Expr], &crate::authz::CallJudged),
        yield_items: &[(String, Option<String>)],
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use crate::query::df_graph::procedure_call::map_yield_to_canonical;

        // Build target_properties map for node-like yields in search procedures
        let mut target_properties: HashMap<String, Vec<String>> = HashMap::new();
        // Node yields used as whole entities (`RETURN node`, `labels(node)`,
        // `properties(node)`, `node {.*}`): they need the node struct column a
        // scan builds, not the VID-string placeholder the procedure emits.
        let mut structural_yields: Vec<String> = Vec::new();

        if crate::query::df_graph::procedure_call::is_node_yield_procedure_static(procedure_name) {
            for (name, alias) in yield_items {
                let output_name = alias.as_ref().unwrap_or(name);
                let canonical = map_yield_to_canonical(name);
                if canonical == "node" {
                    // Collect properties requested for this node variable
                    if let Some(props) = all_properties.get(output_name.as_str()) {
                        let mut prop_list: Vec<String> = props
                            .iter()
                            .filter(|p| {
                                *p != "*" && !uni_common::core::schema::is_reserved_property_name(p)
                            })
                            .cloned()
                            .collect();
                        // A whole-entity read needs every property, declared or
                        // not: `_all_props` carries them, the same column a
                        // scan adds for `"*"`. Dropping the marker emitted a
                        // node with no properties at all.
                        if props.contains("*") {
                            prop_list.push("_all_props".to_string());
                        }
                        if props.contains("*") || props.contains(STRUCT_ONLY_SENTINEL) {
                            structural_yields.push(output_name.clone());
                        }
                        target_properties.insert(output_name.clone(), prop_list);
                    }
                }
            }
        }

        // An argument the constant evaluator does not cover (a `CASE`, a list
        // comprehension, `reduce`, a predicate) is compiled here as a `RETURN`
        // expression is, and evaluated over one empty row when the call runs,
        // so a call's arguments accept what `RETURN` accepts on this engine
        // too. Arguments that read the input row were hoisted into a
        // projection by the logical planner, so what is left reads no row.
        let compiled_arguments = {
            let session = self.session_ctx.read();
            let state = session.state();
            let ctx = self.translation_context_for_plan(&LogicalPlan::Empty);
            let compiler = self.expr_compiler(&state, Some(&ctx));
            let empty = arrow_schema::Schema::empty();
            arguments
                .iter()
                .map(|arg| {
                    if matches!(arg, Expr::Variable(_))
                        || crate::query::df_graph::common::is_simple_evaluable(arg)
                    {
                        Ok(None)
                    } else {
                        compiler.compile(arg, &empty).map(Some)
                    }
                })
                .collect::<Result<Vec<_>>>()?
        };
        let exec = GraphProcedureCallExec::new(
            self.graph_ctx.clone(),
            procedure_name.to_string(),
            arguments.to_vec(),
            yield_items.to_vec(),
            self.params.clone(),
            self.outer_values.clone(),
            target_properties.clone(),
        )
        .with_compiled_arguments(compiled_arguments)
        .with_judged(judged.clone());

        let mut plan: Arc<dyn ExecutionPlan> = Arc::new(exec);
        for output_name in structural_yields {
            plan = self.replace_vid_placeholder_with_node_struct(
                plan,
                &output_name,
                target_properties
                    .get(&output_name)
                    .map_or(&[][..], Vec::as_slice),
            )?;
        }
        Ok(plan)
    }

    /// Replace a procedure's VID-string placeholder column for a node yield
    /// with the node struct a scan builds (`_vid`, `_labels`, properties).
    ///
    /// Inside the query the placeholder is only a string, so entity functions
    /// (`labels`, `properties`, `keys`) and map projection saw no node at all;
    /// only the final result conversion rebuilt one, from the narrowed property
    /// columns.
    fn replace_vid_placeholder_with_node_struct(
        &self,
        input: Arc<dyn ExecutionPlan>,
        variable: &str,
        properties: &[String],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_plan::projection::ProjectionExec;

        let input_schema = input.schema();
        let proj_exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> =
            input_schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, f)| f.name() != variable)
                .map(|(i, f)| {
                    (
                        Arc::new(datafusion::physical_expr::expressions::Column::new(
                            f.name(),
                            i,
                        ))
                            as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
                        f.name().clone(),
                    )
                })
                .collect();
        let without_placeholder: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(proj_exprs, input)?);
        self.add_structural_projection(without_placeholder, variable, properties)
    }

    /// Plan a vertex scan.
    fn plan_scan(
        &self,
        label_id: u16,
        variable: &str,
        filter: Option<&Expr>,
        optional: bool,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.plan_scan_hinted(
            label_id,
            variable,
            filter,
            optional,
            all_properties,
            None,
            None,
        )
    }

    /// [`Self::plan_scan`], with the index candidate prefilter a `Filter`
    /// directly above found in its predicate (`candidates`), which the scan's
    /// own filter does not carry, and that predicate itself (`above`), whose
    /// conjuncts on a keyed property bound the scan's index-key filter.
    #[expect(clippy::too_many_arguments)]
    fn plan_scan_hinted(
        &self,
        label_id: u16,
        variable: &str,
        filter: Option<&Expr>,
        optional: bool,
        all_properties: &HashMap<String, HashSet<String>>,
        candidates: Option<crate::query::df_graph::scan::CandidatePrefilter>,
        above: Option<&Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Virtual label: dispatch to a `CatalogVertexScanExec` that wraps
        // the plugin-registered `CatalogTable` (M5 follow-up #6). The
        // plan caches the virtual id, not the table — every execute
        // resolves the latest table from `PluginRegistry::virtual_label_by_id`,
        // so a re-registered provider naturally picks up.
        if uni_common::core::schema::is_virtual_label_id(label_id) {
            let entry = self
                .plugin_registry
                .virtual_label_by_id(label_id)
                .ok_or_else(|| {
                    anyhow!(
                        "Virtual label id {label_id:#x} has no registered CatalogTable; \
                         the originating CatalogProvider may have been deregistered \
                         after the plan was cached"
                    )
                })?;
            let label_name = entry.name.as_str();
            let properties = self.resolve_properties(variable, label_name, all_properties);
            let exec = crate::query::df_graph::catalog_scan::CatalogVertexScanExec::try_new(
                entry.table,
                label_id,
                label_name.to_string(),
                variable.to_string(),
                properties,
            )?;
            // The table is not told of the filter: the position of a row in the
            // whole scan is part of the node's id.
            let plan =
                self.apply_scan_filter(Arc::new(exec), variable, filter, Some(label_name))?;
            // SSI read-set: deliberately NOT recorded. A virtual (catalog-backed)
            // label is read-only — CREATE/SET/DELETE on it is rejected at both
            // planner and runtime — so no uni transaction can ever write a
            // virtual vertex, and a read-write antidependency through one is
            // impossible. Its `_vid` is also synthetic (`label_id << 48 | row`,
            // ≥ 0xFF00…), disjoint from real vids, so recording it could only add
            // never-matching keys (and risk a false abort if the spaces ever
            // overlapped). Excluding it is the sound choice, not a gap.
            let plan = self.add_wildcard_structural_projection(plan, variable, all_properties)?;
            return self.wrap_optional(plan, optional);
        }

        let label_name = self
            .schema
            .label_name_by_id(label_id)
            .ok_or_else(|| anyhow!("Unknown label ID: {}", label_id))?;

        // Resolve properties collected from the entire plan tree, expanding "*" wildcards
        let mut properties = self.resolve_properties(variable, label_name, all_properties);

        // Check if any projected property is NOT in the schema (needs overflow_json)
        let label_props = self.schema.label_properties(label_name);
        let has_projection_overflow = properties.iter().any(|p| {
            p != "overflow_json"
                && !uni_common::core::schema::is_reserved_property_name(p)
                && !label_props.is_some_and(|lp| lp.contains_key(p.as_str()))
        });
        if has_projection_overflow && !properties.iter().any(|p| p == "overflow_json") {
            properties.push("overflow_json".to_string());
        }

        // If the filter references overflow properties (not in schema), ensure
        // `overflow_json` is projected so the DataFusion FilterExec can read it.
        if let Some(filter_expr) = filter {
            let filter_props = crate::query::df_expr::collect_properties(filter_expr);
            let has_overflow = filter_props.iter().any(|(var, prop)| {
                var == variable
                    && !uni_common::core::schema::is_reserved_property_name(prop)
                    && label_props.is_none_or(|props| !props.contains_key(prop.as_str()))
            });
            if has_overflow && !properties.iter().any(|p| p == "overflow_json") {
                properties.push("overflow_json".to_string());
            }
        }

        // Structural projection is needed if EITHER:
        //   - "*"            (full record requested — bare variable, REMOVE,
        //                    Labels/Variable/VariablePlus SET, etc.), or
        //   - STRUCT_ONLY_SENTINEL  (Property SET only — needs the bare struct
        //                    column for `row.get(var)` but not the full schema).
        // Only "*" pushes `_all_props` / `overflow_json` into the scan; the
        // sentinel deliberately skips these so wide columns (e.g. embeddings)
        // are NOT materialized.
        let var_props = all_properties.get(variable);
        let need_full =
            var_props.is_some_and(|p| p.contains("*") || p.contains(STRUCT_ONLY_SENTINEL));
        let need_full_record = var_props.is_some_and(|p| p.contains("*"));
        if need_full_record {
            if !properties.contains(&"_all_props".to_string()) {
                properties.push("_all_props".to_string());
            }
            if !properties.contains(&"overflow_json".to_string()) {
                properties.push("overflow_json".to_string());
            }
        }

        // Extract VID(s) from filter for scan-level optimization (L0
        // short-circuit + Lance pushdown). Single-VID becomes a `_vid = N`
        // physical filter that GraphScanExec uses both in L0 short-circuit and
        // in the Lance pushdown string. Multi-VID (from
        // `_vid IN (literals)`) bypasses the PhysicalExpr roundtrip and goes
        // direct to GraphScanExec via `with_vid_list_filter` — at runtime
        // it becomes `_vid IN (v1, v2, ...)` for Lance pushdown. See issue #55 PR #4.
        let extracted_vids = Self::extract_vid_from_cypher_filter(filter, variable, &self.params);
        let scan_filter = extracted_vids
            .as_deref()
            .filter(|v| v.len() == 1)
            .map(|v| Self::build_vid_physical_filter(&format!("{variable}._vid"), v[0]));
        let mut scan_exec = GraphScanExec::new_vertex_scan(
            self.graph_ctx.clone(),
            label_name.to_string(),
            variable.to_string(),
            properties.clone(),
            scan_filter,
        );
        if let Some(vids) = extracted_vids
            && vids.len() > 1
        {
            scan_exec = scan_exec.with_vid_list_filter(vids);
        }

        // `ANY(x IN n.p WHERE x IN <list>)` on an inverted-indexed property,
        // or `CONTAINS` on a JSON full-text-indexed column: the index's vids,
        // plus the matching unflushed rows, become the scan's candidate vids
        // at execute time. The predicate stays in the Cypher filter applied
        // above the scan.
        if let Some(prefilter) =
            candidates.or_else(|| self.candidate_prefilter(filter, variable, label_id))
        {
            scan_exec = scan_exec.with_candidate_prefilter(prefilter);
        }

        // Indexed-property pushdown — issue #57. Detect equality / IN
        // predicates against hash-indexed properties on (label, prop), resolve
        // any parameters at plan time, render BOTH a Lance SQL filter (for
        // on-disk index lookup) and an Arrow PhysicalExpr (for in-process
        // L0 filtering). The redundant FilterExec on top (added by
        // `apply_scan_filter` below) is harmless and keeps residual conjuncts
        // (e.g. non-indexed multi-property AND) correct.
        let scan_schema_for_idx = scan_exec.schema();
        let indexed = self.build_indexed_property_pushdown(
            filter,
            above,
            variable,
            label_id,
            &scan_schema_for_idx,
        );
        // `(n:L {ext_id: 'x'})` / `WHERE n.ext_id = 'x'`: `ext_id` is never a
        // declared property, so the analyzer above cannot see it, but every
        // per-label table carries it as a BTree-indexed column (A10). Pushed
        // as Lance SQL only, like the unlabelled scan's: the outer
        // `FilterExec` re-applies it to every row, unflushed ones included.
        //
        // The same equality narrows the scan's L0 read: without a runtime
        // filter there is nothing for the scan to recover an L0 prefilter
        // from, so it is handed one, and an unflushed lookup builds the
        // matching L0 rows instead of the label's whole L0 set.
        let ext_id_value = ext_id_equality(filter, variable, &self.params);
        if let Some(ext_id) = &ext_id_value {
            scan_exec = scan_exec.with_planner_l0_prefilter(Some(
                uni_store::runtime::columnar_scan::L0PropertyPrefilter {
                    property: uni_store::storage::property_builder::EXT_ID_COLUMN.to_string(),
                    one_of: Some(vec![uni_common::Value::String(ext_id.clone())]),
                    bounds: Vec::new(),
                },
            ));
        }
        let ext_id_lance = ext_id_value
            .map(|ext_id| {
                uni_store::backend::types::FilterExpr::equals(
                    uni_store::storage::property_builder::EXT_ID_COLUMN,
                    uni_store::backend::types::Scalar::Str(ext_id),
                )
                .to_sql()
                .map_err(|e| crate::typed_error::anyhow_with(format!("ext_id pushdown: {e}"), e))
            })
            .transpose()?;
        match (indexed, ext_id_lance) {
            (Some((lance_str, runtime_filter)), ext) => {
                let lance_str = match ext {
                    Some(e) => format!("({lance_str}) AND ({e})"),
                    None => lance_str,
                };
                scan_exec = scan_exec
                    .with_extra_lance_filter(lance_str)
                    .with_extra_runtime_filter(runtime_filter);
            }
            (None, Some(e)) => scan_exec = scan_exec.with_extra_lance_filter(e),
            (None, None) => {}
        }
        let mut scan_plan: Arc<dyn ExecutionPlan> = Arc::new(scan_exec);

        // Apply filter BEFORE structural projection so that the schema is
        // unambiguous (no duplicate `variable._vid` from both flat column and
        // struct field). This prevents "Ambiguous reference" errors when
        // comparing `_vid` (UInt64) against Int64 literals in type coercion.
        scan_plan = self.apply_scan_filter(scan_plan, variable, filter, Some(label_name))?;

        // Record surviving (post-filter) row ids into the SSI read-set so keyed
        // matches conflict only with writers touching the same rows.
        scan_plan = self.wrap_read_set_recording(scan_plan, variable);

        if need_full {
            // Filter sentinel markers and overflow_json from the structural
            // projection. Keep _all_props so properties()/keys() UDFs can use it.
            let struct_props: Vec<String> = properties
                .iter()
                .filter(|p| *p != "overflow_json" && *p != "*" && *p != STRUCT_ONLY_SENTINEL)
                .cloned()
                .collect();
            scan_plan = self.add_structural_projection(scan_plan, variable, &struct_props)?;
        }

        self.wrap_optional(scan_plan, optional)
    }

    /// Plan a schemaless vertex scan using the main vertices table.
    ///
    /// Used for labels that aren't in the schema - queries the main table
    /// with `array_contains(labels, 'X')` filter and extracts properties from `props_json`.
    /// Add a structural projection for a variable if wildcard access ("*") is needed.
    ///
    /// Derives the property list from the plan's output schema (columns with the
    /// variable prefix) and wraps them into a Struct column via `add_structural_projection`.
    fn add_wildcard_structural_projection(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        variable: &str,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !all_properties
            .get(variable)
            .is_some_and(|p| p.contains("*") || p.contains(STRUCT_ONLY_SENTINEL))
        {
            return Ok(plan);
        }
        let prefix = format!("{}.", variable);
        let struct_props: Vec<String> = plan
            .schema()
            .fields()
            .iter()
            .filter_map(|f| {
                f.name()
                    .strip_prefix(&prefix)
                    .filter(|prop| {
                        !uni_common::core::schema::is_reserved_property_name(prop)
                            || *prop == "_all_props"
                    })
                    .map(|prop| prop.to_string())
            })
            .collect();
        self.add_structural_projection(plan, variable, &struct_props)
    }

    /// Detect whether a target variable is already bound in the input plan's schema.
    ///
    /// Returns `Some("{target_variable}._vid")` when the column is present.
    fn detect_bound_target(input_schema: &SchemaRef, target_variable: &str) -> Option<String> {
        // Standard: {var}._vid from ScanNodes output
        let col = format!("{}._vid", target_variable);
        if input_schema.column_with_name(&col).is_some() {
            return Some(col);
        }
        // Fallback: bare variable name if it's a numeric (VID) column.
        // This handles EXISTS subquery contexts where imported variables are
        // projected as Parameter("{var}") → bare VID column.
        // VIDs are UInt64 in Arrow, but may become Int64 after parameter
        // round-tripping through Value::Integer → ScalarValue::Int64.
        if let Ok(field) = input_schema.field_with_name(target_variable)
            && matches!(
                field.data_type(),
                datafusion::arrow::datatypes::DataType::UInt64
                    | datafusion::arrow::datatypes::DataType::Int64
            )
        {
            return Some(target_variable.to_string());
        }
        // A target already in scope is traversed into a temporary
        // `__rebound_{var}` and reconciled afterwards by a
        // `{var}._vid = __rebound_{var}._vid` filter, so the bound column is
        // under the *original* name and the two lookups above both miss it.
        //
        // Missing it is not merely a lost optimisation. Without the bound
        // column the traversal has no endpoint to aim at, so every reachable
        // vertex is an accepting endpoint and
        // `MATCH (b {..}) WITH b MATCH p = (a)-[:R*]->(b)` enumerates paths to
        // all of them -- measured at 23-46 s on a 30-vertex cyclic graph, while
        // the same pattern with the predicate written inline answers in under a
        // second.
        if let Some(original) = target_variable.strip_prefix("__rebound_") {
            let col = format!("{original}._vid");
            if input_schema.column_with_name(&col).is_some() {
                return Some(col);
            }
        }
        None
    }

    /// Resolve the property list and wildcard flag for a schemaless vertex scan.
    ///
    /// Filters out `"*"` and the structural-only sentinel, ensures `_all_props`
    /// is present (schemaless backend requirement — properties live in a JSON
    /// blob), and returns `(properties, need_full)` where `need_full`
    /// indicates structural access (either marker triggers it).
    fn resolve_schemaless_properties(
        variable: &str,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> (Vec<String>, bool) {
        let mut properties: Vec<String> = all_properties
            .get(variable)
            .map(|s| {
                s.iter()
                    .filter(|p| *p != "*" && *p != STRUCT_ONLY_SENTINEL && *p != EDGE_IDENTITY)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        let need_full = all_properties
            .get(variable)
            .is_some_and(|p| p.contains("*") || p.contains(STRUCT_ONLY_SENTINEL));
        let need_full_record = all_properties
            .get(variable)
            .is_some_and(|p| p.contains("*"));
        // Schemaless properties live in one JSON blob, so reading *any* of them
        // means reading it -- a named property is extracted from the blob just
        // as `_all_props` is. A full record needs it; so does any specific
        // property.
        //
        // What does not is a variable nothing reads at all. That used to be
        // unreachable, because every pattern variable arrived marked `"*"`.
        // `relax_count_only_entities` makes it reachable by downgrading a
        // count-only entity to the structural marker, and this is the half that
        // turns the downgrade into a narrower scan -- forcing the blob
        // unconditionally here would discard it before it reached storage.
        let reads_a_property = !properties.is_empty();
        if (need_full_record || reads_a_property) && !properties.iter().any(|p| p == "_all_props") {
            properties.push("_all_props".to_string());
        }
        (properties, need_full)
    }

    /// Collect edge columns (`._eid`, `__eid_to_*`, and a variable-length step
    /// variable's `List<Edge>`) from a schema, filtered to the current MATCH
    /// scope. Optionally excludes a specific column (for rebound edge patterns).
    ///
    /// The list column is how a relationship after a variable-length one learns
    /// which edges that one walked; without it the later hop could reuse them.
    fn collect_used_edge_columns(
        schema: &SchemaRef,
        scope_match_variables: &HashSet<String>,
        exclude_col: Option<&str>,
    ) -> Vec<String> {
        schema
            .fields()
            .iter()
            .filter_map(|f| {
                let name = f.name();
                if exclude_col.is_some_and(|exc| name == exc) {
                    None
                } else if let Some(var_name) = name.strip_suffix("._eid") {
                    scope_match_variables
                        .contains(var_name)
                        .then(|| name.clone())
                } else if name.starts_with("__eid_to_") {
                    let var_name = name.trim_start_matches("__eid_to_");
                    scope_match_variables
                        .contains(var_name)
                        .then(|| name.clone())
                } else if scope_match_variables.contains(name.as_str())
                    && Self::is_edge_list(f.data_type())
                {
                    Some(name.clone())
                } else {
                    None
                }
            })
            .collect()
    }

    /// Whether `data_type` is a list of edge structs, the shape of a
    /// variable-length step variable.
    fn is_edge_list(data_type: &DataType) -> bool {
        match data_type {
            DataType::List(item) => matches!(
                item.data_type(),
                DataType::Struct(fields) if fields.iter().any(|f| f.name() == "_eid")
            ),
            _ => false,
        }
    }

    /// Conditionally add edge structural projection when the edge variable has wildcard access.
    /// Skips if `skip_if_vlp` is true (VLP step variables are already `List<Edge>`).
    #[expect(
        clippy::too_many_arguments,
        reason = "direction joins seven existing plan-context parameters; grouping \
                  them into a struct is a wider refactor than this fix warrants"
    )]
    fn maybe_add_edge_structural_projection(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        step_variable: Option<&str>,
        source_variable: &str,
        target_variable: &str,
        all_properties: &HashMap<String, HashSet<String>>,
        skip_if_vlp: bool,
        direction: &AstDirection,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if skip_if_vlp {
            return Ok(plan);
        }
        let Some(edge_var) = step_variable else {
            return Ok(plan);
        };
        if !all_properties
            .get(edge_var)
            .is_some_and(|p| p.contains("*") || p.contains(STRUCT_ONLY_SENTINEL))
        {
            return Ok(plan);
        }
        // Derive edge properties from the plan's output schema
        let prefix = format!("{}.", edge_var);
        let edge_props: Vec<String> = plan
            .schema()
            .fields()
            .iter()
            .filter_map(|f| {
                f.name()
                    .strip_prefix(&prefix)
                    .filter(|prop| {
                        !uni_common::core::schema::is_reserved_property_name(prop)
                            && *prop != "overflow_json"
                    })
                    .map(|prop| prop.to_string())
            })
            .collect();
        self.add_edge_structural_projection(
            plan,
            edge_var,
            &edge_props,
            source_variable,
            target_variable,
            direction,
        )
    }

    /// Apply filter, optional structural projection, and optional wrapping to a schemaless scan.
    fn finalize_schemaless_scan(
        &self,
        scan_plan: Arc<dyn ExecutionPlan>,
        variable: &str,
        filter: Option<&Expr>,
        optional: bool,
        properties: &[String],
        need_full: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Apply filter BEFORE structural projection to avoid ambiguous column
        // references (flat `var._vid` vs struct `var._vid` field).
        let mut plan = self.apply_scan_filter(scan_plan, variable, filter, None)?;

        // Record surviving (post-filter) row ids into the SSI read-set so keyed
        // matches conflict only with writers touching the same rows.
        plan = self.wrap_read_set_recording(plan, variable);

        // If we need the full object (structural access), build a struct with _labels + properties.
        // This enables labels(n)/keys(n) UDFs which expect a Struct column with a _labels field.
        if need_full {
            // Filter out "*" (wildcard marker) and the structural-only sentinel
            // from struct_props. Keep "_all_props" so that keys()/properties()
            // UDFs can extract property names at runtime from the CypherValue
            // blob.
            let struct_props: Vec<String> = properties
                .iter()
                .filter(|p| *p != "*" && *p != STRUCT_ONLY_SENTINEL)
                .cloned()
                .collect();
            plan = self.add_structural_projection(plan, variable, &struct_props)?;
        }

        self.wrap_optional(plan, optional)
    }

    fn plan_schemaless_scan(
        &self,
        label_name: &str,
        variable: &str,
        filter: Option<&Expr>,
        optional: bool,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (properties, need_full) = Self::resolve_schemaless_properties(variable, all_properties);
        let scan_plan: Arc<dyn ExecutionPlan> = Arc::new(
            GraphScanExec::new_schemaless_vertex_scan(
                self.graph_ctx.clone(),
                label_name.to_string(),
                variable.to_string(),
                properties.clone(),
                None,
            )
            .with_planner_l0_prefilter(schemaless_l0_prefilter(
                filter,
                variable,
                &self.params,
            )),
        );
        self.finalize_schemaless_scan(
            scan_plan,
            variable,
            filter,
            optional,
            &properties,
            need_full,
        )
    }

    /// Split a label list into `(virtual_labels, native_labels)` against the plugin registry.
    ///
    /// A label is virtual when `PluginRegistry::virtual_label_by_name` returns
    /// a registered id; otherwise it is treated as native. Used by both the
    /// single- and multi-label scan paths to decide whether to dispatch a
    /// `CatalogVertexScanExec`, a `GraphScanExec`, or a join of the two.
    fn classify_labels(
        registry: &uni_plugin::PluginRegistry,
        labels: &[String],
    ) -> (Vec<(String, u16)>, Vec<String>) {
        let mut virtual_labels: Vec<(String, u16)> = Vec::new();
        let mut native_labels: Vec<String> = Vec::new();
        for label in labels {
            if let Some(id) = registry.virtual_label_by_name(label) {
                virtual_labels.push((label.clone(), id));
            } else {
                native_labels.push(label.clone());
            }
        }
        (virtual_labels, native_labels)
    }

    /// Plan a multi-label vertex scan using the main vertices table.
    ///
    /// For patterns like `(n:A:B)`, scans vertices that carry ALL labels
    /// (intersection semantics). When some labels are plugin-registered
    /// virtual labels and others are native, builds a `CatalogVertexScanExec`
    /// for the virtual side, a `GraphScanExec` for the native side, and a
    /// `LeftSemi` `HashJoinExec` keyed on `{variable}._vid` so the catalog
    /// rows are filtered by native presence (and the output schema stays
    /// clean — only the catalog side's columns flow through).
    ///
    /// # Errors
    ///
    /// Returns an error if a virtual-label entry is missing at plan time
    /// (a `CatalogProvider` was deregistered after the plan was cached)
    /// or if the underlying scan / join construction fails.
    fn plan_multi_label_scan(
        &self,
        labels: &[String],
        variable: &str,
        filter: Option<&Expr>,
        optional: bool,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (virtual_labels, native_labels) = Self::classify_labels(&self.plugin_registry, labels);

        // All-native: keep the legacy schemaless multi-label scan.
        if virtual_labels.is_empty() {
            let (properties, need_full) =
                Self::resolve_schemaless_properties(variable, all_properties);
            let scan_plan: Arc<dyn ExecutionPlan> = Arc::new(
                GraphScanExec::new_multi_label_vertex_scan(
                    self.graph_ctx.clone(),
                    labels.to_vec(),
                    variable.to_string(),
                    properties.clone(),
                    None,
                )
                .with_planner_l0_prefilter(schemaless_l0_prefilter(
                    filter,
                    variable,
                    &self.params,
                )),
            );
            return self.finalize_schemaless_scan(
                scan_plan,
                variable,
                filter,
                optional,
                &properties,
                need_full,
            );
        }

        // Build the virtual side: one `CatalogVertexScanExec` per virtual
        // label, unioned when there's more than one. The union is per the
        // plan-doc contract ("union if >1"); each catalog table contributes
        // its own vid space (encoded with the per-label id), so the unioned
        // stream is well-formed.
        let virtual_side =
            self.build_virtual_union_scan(&virtual_labels, variable, all_properties)?;

        // All-virtual: no native filter to apply.
        if native_labels.is_empty() {
            // As in `plan_scan`, the tables are not told of the filter.
            let plan = self.apply_scan_filter(virtual_side, variable, filter, None)?;
            return self.wrap_optional(plan, optional);
        }

        // Mixed: build the native side (schemaless multi-label scan projecting
        // only `_vid`) and `LeftSemi`-join the virtual side against it. The
        // semi-join shape mirrors the plan-doc's "inner on _vid" intent but
        // emits only the left (catalog) columns, so downstream consumers see
        // a clean `{variable}.{prop}` schema instead of duplicate vid columns.
        let native_properties: Vec<String> = vec!["_all_props".to_string()];
        let native_scan: Arc<dyn ExecutionPlan> =
            Arc::new(GraphScanExec::new_multi_label_vertex_scan(
                self.graph_ctx.clone(),
                native_labels,
                variable.to_string(),
                native_properties,
                None,
            ));

        let joined = self.semi_join_on_vid(virtual_side, native_scan, variable)?;
        let plan = self.apply_scan_filter(joined, variable, filter, None)?;
        self.wrap_optional(plan, optional)
    }

    /// Build the virtual-side scan: a single `CatalogVertexScanExec` for one
    /// virtual label, or a `UnionExec` of one-per-label scans when several.
    /// SSI note: like the single virtual scan, the catalog scans built here are
    /// deliberately NOT wrapped in read-set recording — virtual labels are
    /// read-only with synthetic vids, so no antidependency is possible. See the
    /// rationale at the single-label virtual scan in `plan_scan`.
    fn build_virtual_union_scan(
        &self,
        virtual_labels: &[(String, u16)],
        variable: &str,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut scans: Vec<Arc<dyn ExecutionPlan>> = Vec::with_capacity(virtual_labels.len());
        for (label_name, label_id) in virtual_labels {
            let entry = self
                .plugin_registry
                .virtual_label_by_id(*label_id)
                .ok_or_else(|| {
                    anyhow!(
                        "Virtual label `{label_name}` (id {label_id:#x}) has no \
                             registered CatalogTable; the originating CatalogProvider \
                             may have been deregistered after the plan was cached"
                    )
                })?;
            let properties = self.resolve_properties(variable, label_name, all_properties);
            let exec = crate::query::df_graph::catalog_scan::CatalogVertexScanExec::try_new(
                entry.table,
                *label_id,
                label_name.clone(),
                variable.to_string(),
                properties,
            )?;
            scans.push(Arc::new(exec));
        }

        if scans.len() == 1 {
            Ok(scans.pop().expect("len == 1 implies non-empty"))
        } else {
            UnionExec::try_new(scans).map_err(|e| {
                crate::typed_error::anyhow_with(format!("UnionExec construction failed: {e}"), e)
            })
        }
    }

    /// Build a `LeftSemi` `HashJoinExec` keyed on `{variable}._vid` between
    /// `left` (the catalog side carrying the row data) and `right` (the
    /// native side acting as a presence filter).
    fn semi_join_on_vid(
        &self,
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        variable: &str,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::expressions::Column;
        use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};

        let vid_col = format!("{variable}._vid");
        let left_idx = left.schema().index_of(&vid_col).map_err(|e| {
            crate::typed_error::anyhow_with(
                format!("virtual scan output missing `{vid_col}`: {e}"),
                e,
            )
        })?;
        let right_idx = right.schema().index_of(&vid_col).map_err(|e| {
            crate::typed_error::anyhow_with(
                format!("native scan output missing `{vid_col}`: {e}"),
                e,
            )
        })?;
        let on: Vec<(
            Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        )> = vec![(
            Arc::new(Column::new(&vid_col, left_idx)),
            Arc::new(Column::new(&vid_col, right_idx)),
        )];
        let join = HashJoinExec::try_new(
            left,
            right,
            on,
            None,
            &JoinType::LeftSemi,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?;
        Ok(Arc::new(join))
    }

    /// Inner-join the traverse output (carrying `{target}._vid`) with a
    /// `CatalogVertexScanExec` for a virtual destination label, projecting
    /// away the duplicate `_vid` column from the catalog side.
    ///
    /// Used by `plan_traverse`, for a step over a stored type, when the
    /// destination label is plugin-registered. The catalog side contributes
    /// `{target}._labels` and `{target}.<prop>` for every requested
    /// property; the traverse side contributes everything else (source
    /// vid/properties, edge columns, the destination vid we join on).
    ///
    /// # Errors
    ///
    /// Returns an error if the virtual label entry has been deregistered
    /// since plan time, if either side of the join is missing
    /// `{target}._vid`, or if the underlying DataFusion plan construction
    /// fails.
    fn hydrate_virtual_target_from_catalog(
        &self,
        traverse_plan: Arc<dyn ExecutionPlan>,
        target_label_id: u16,
        target_variable: &str,
        all_properties: &HashMap<String, HashSet<String>>,
        optional: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::common::NullEquality;
        use datafusion::physical_expr::expressions::{Column, col as col_expr};
        use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};

        let entry = self
            .plugin_registry
            .virtual_label_by_id(target_label_id)
            .ok_or_else(|| {
                anyhow!(
                    "Virtual label id {target_label_id:#x} for target `{target_variable}` has no \
                     registered CatalogTable; the originating CatalogProvider may have been \
                     deregistered after the plan was cached"
                )
            })?;
        let label_name = entry.name.as_str();
        let properties = self.resolve_properties(target_variable, label_name, all_properties);
        // The outer `target_filter` FilterExec at the end of `plan_traverse`
        // applies the filter on the target.
        let catalog_exec = crate::query::df_graph::catalog_scan::CatalogVertexScanExec::try_new(
            entry.table,
            target_label_id,
            label_name.to_string(),
            target_variable.to_string(),
            properties,
        )?;
        let catalog_plan: Arc<dyn ExecutionPlan> = Arc::new(catalog_exec);

        let vid_col_name = format!("{target_variable}._vid");
        let left_idx = traverse_plan
            .schema()
            .index_of(&vid_col_name)
            .map_err(|e| {
                crate::typed_error::anyhow_with(
                    format!("traverse plan missing `{vid_col_name}` for hydration: {e}"),
                    e,
                )
            })?;
        let right_idx = catalog_plan.schema().index_of(&vid_col_name).map_err(|e| {
            crate::typed_error::anyhow_with(
                format!("catalog scan missing `{vid_col_name}`: {e}"),
                e,
            )
        })?;
        let on: Vec<(
            Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        )> = vec![(
            Arc::new(Column::new(&vid_col_name, left_idx)),
            Arc::new(Column::new(&vid_col_name, right_idx)),
        )];
        // An OPTIONAL traverse emits NULL-target rows (unmatched `{target}._vid`);
        // a Left join preserves them (right side null-padded) instead of dropping
        // them as an Inner join would, keeping OPTIONAL MATCH semantics intact for
        // a plugin virtual target.
        let join_type = if optional {
            JoinType::Left
        } else {
            JoinType::Inner
        };
        let join = HashJoinExec::try_new(
            traverse_plan,
            catalog_plan,
            on,
            None,
            &join_type,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?;
        let join_plan: Arc<dyn ExecutionPlan> = Arc::new(join);

        // Project away the duplicate `{target}._vid` from the catalog side.
        // HashJoinExec emits left columns followed by right columns; the
        // left already has `{target}._vid` from the traverse, so we drop
        // the right-side copy (which sits at left_schema_len + right_idx
        // before re-ordering — DataFusion's HashJoinExec preserves the
        // left/right column order, so the duplicate is in the right
        // section).
        let join_schema = join_plan.schema();
        let mut projection_exprs: Vec<(Arc<dyn datafusion::physical_plan::PhysicalExpr>, String)> =
            Vec::with_capacity(join_schema.fields().len() - 1);
        let mut seen_vid = false;
        for field in join_schema.fields().iter() {
            if field.name() == &vid_col_name {
                if seen_vid {
                    continue;
                }
                seen_vid = true;
            }
            let expr = col_expr(field.name(), &join_schema).map_err(|e| {
                crate::typed_error::anyhow_with(
                    format!("hydrate_virtual_target_from_catalog projection: {e}"),
                    e,
                )
            })?;
            projection_exprs.push((expr, field.name().clone()));
        }
        let projected = ProjectionExec::try_new(projection_exprs, join_plan).map_err(|e| {
            crate::typed_error::anyhow_with(
                format!("hydrate_virtual_target_from_catalog projection: {e}"),
                e,
            )
        })?;
        Ok(Arc::new(projected))
    }

    /// Plan a scan of all vertices regardless of label.
    ///
    /// This is used for `MATCH (n)` without a label filter.
    fn plan_scan_all(
        &self,
        variable: &str,
        filter: Option<&Expr>,
        optional: bool,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.plan_scan_all_restricted(variable, filter, optional, all_properties, None)
    }

    /// [`Self::plan_scan_all`], optionally restricted to the sources of
    /// `edge_sources` — the edge types and direction of the traversal the scan
    /// feeds — by an [`EdgeSourceScanExec`] directly over the scan.
    ///
    /// The restriction sits below the filter, read-set recording and
    /// structural projection, so everything above the scan is planned exactly
    /// as for the unrestricted scan.
    fn plan_scan_all_restricted(
        &self,
        variable: &str,
        filter: Option<&Expr>,
        optional: bool,
        all_properties: &HashMap<String, HashSet<String>>,
        edge_sources: Option<(&[u32], Direction)>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (properties, need_full) = Self::resolve_schemaless_properties(variable, all_properties);
        // Extract VID(s) from filter for scan-level optimization. See the
        // detailed comment at the per-label scan site (issue #55 PR #4).
        let extracted_vids = Self::extract_vid_from_cypher_filter(filter, variable, &self.params);
        let scan_filter = extracted_vids
            .as_deref()
            .filter(|v| v.len() == 1)
            .map(|v| Self::build_vid_physical_filter(&format!("{variable}._vid"), v[0]));
        let mut scan_exec = GraphScanExec::new_schemaless_all_scan(
            self.graph_ctx.clone(),
            variable.to_string(),
            properties.clone(),
            scan_filter,
        )
        .with_planner_l0_prefilter(schemaless_l0_prefilter(filter, variable, &self.params));
        if let Some(vids) = extracted_vids
            && vids.len() > 1
        {
            scan_exec = scan_exec.with_vid_list_filter(vids);
        }
        // `(n {ext_id: 'x'})`: push the equality down so the main table's
        // `ext_id` index answers it. Flushed rows only — the Cypher filter the
        // scan is finalized with still applies to every row, unflushed ones
        // included, and remains the authoritative check.
        if let Some(ext_id) = ext_id_equality(filter, variable, &self.params) {
            let lance = uni_store::backend::types::FilterExpr::equals(
                "ext_id",
                uni_store::backend::types::Scalar::Str(ext_id),
            )
            .to_sql()
            .map_err(|e| crate::typed_error::anyhow_with(format!("ext_id pushdown: {e}"), e))?;
            scan_exec = scan_exec.with_extra_lance_filter(lance);
        }
        let mut scan_plan: Arc<dyn ExecutionPlan> = Arc::new(scan_exec);
        if let Some((edge_type_ids, direction)) = edge_sources {
            scan_plan = Arc::new(EdgeSourceScanExec::try_new(
                scan_plan,
                self.graph_ctx.clone(),
                edge_type_ids.to_vec(),
                direction,
            )?);
        }
        self.finalize_schemaless_scan(
            scan_plan,
            variable,
            filter,
            optional,
            &properties,
            need_full,
        )
    }

    /// The traversal's source planned as an all-vertex scan restricted to the
    /// vertices with an edge of `edge_type_ids` along `direction`, when that
    /// cannot change the traversal's rows; declined (`edge_source.*`) when it
    /// can, and `None` when the input is not the traversal's own unfiltered
    /// `ScanAll` (not a candidate).
    ///
    /// Restricting is sound exactly when the source is an unfiltered,
    /// non-optional `ScanAll` of `source_variable` and the traversal drops a
    /// source with no neighbor: a fixed-length hop, not optional (an optional
    /// one null-extends such a source), over native edge types only (a
    /// virtual type has no adjacency to enumerate). See
    /// [`EdgeSourceScanExec`] for why the rows are then unchanged.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the traversal parameters the soundness test reads"
    )]
    fn plan_edge_driven_source(
        &self,
        input: &LogicalPlan,
        source_variable: &str,
        edge_type_ids: &[u32],
        direction: Direction,
        is_variable_length: bool,
        optional: bool,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Option<crate::query::diagnostics::Rewrite<Arc<dyn ExecutionPlan>>>> {
        let LogicalPlan::ScanAll {
            variable,
            filter: None,
            optional: false,
        } = input
        else {
            return Ok(None);
        };
        if variable != source_variable || is_variable_length || optional || edge_type_ids.is_empty()
        {
            // Not the traversal's own source scan: not a candidate.
            if variable != source_variable {
                return Ok(None);
            }
            return Ok(Some(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("edge_source.traversal_shape"),
            )));
        }
        self.plan_scan_all_restricted(
            variable,
            None,
            false,
            all_properties,
            Some((edge_type_ids, direction)),
        )
        .map(|plan| Some(crate::query::diagnostics::Rewrite::Applied(plan)))
    }

    /// Plan a graph traversal.
    #[expect(
        clippy::too_many_arguments,
        reason = "Graph traversal requires many parameters"
    )]
    fn plan_traverse(
        &self,
        input: &LogicalPlan,
        edge_type_ids: &[u32],
        direction: AstDirection,
        source_variable: &str,
        target_variable: &str,
        target_label_id: u16,
        step_variable: Option<&str>,
        min_hops: usize,
        max_hops: usize,
        path_variable: Option<&str>,
        optional: bool,
        target_filter: Option<&Expr>,
        is_variable_length: bool,
        optional_pattern_vars: &HashSet<String>,
        all_properties: &HashMap<String, HashSet<String>>,
        scope_match_variables: &HashSet<String>,
        edge_filter_expr: Option<&Expr>,
        path_mode: &crate::query::df_graph::nfa::PathMode,
        qpp_steps: Option<&[crate::query::planner::QppStepInfo]>,
        qpp_inner_source: Option<&str>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let adj_direction = convert_direction(direction.clone());
        let input_plan = match self
            .plan_edge_driven_source(
                input,
                source_variable,
                edge_type_ids,
                adj_direction,
                is_variable_length,
                optional,
                all_properties,
            )?
            .and_then(|rewrite| self.accept(rewrite))
        {
            Some(plan) => plan,
            None => {
                self.plan_optional_input(input, optional, optional_pattern_vars, all_properties)?
            }
        };
        let (input_plan, source_col) = Self::resolve_source_vid_col(input_plan, source_variable)?;

        let traverse_plan: Arc<dyn ExecutionPlan> = if !is_variable_length {
            // Extract edge properties for pushdown hydration, expanding "*" wildcards
            let mut edge_properties: Vec<String> = if let Some(edge_var) = step_variable {
                let has_wildcard = all_properties
                    .get(edge_var)
                    .is_some_and(|props| props.contains("*"));
                if has_wildcard {
                    // Expand to all schema-defined properties across all matching
                    // edge types, each name once: two types that both declare `w`
                    // would otherwise make two `r.w` columns, and a reference
                    // DataFusion resolves by name (`r['w']`) is then ambiguous.
                    let mut schema_props: Vec<String> = Vec::new();
                    for name in edge_type_ids
                        .iter()
                        .filter_map(|eid| self.schema.edge_type_name_by_id(*eid))
                    {
                        for prop in self
                            .schema
                            .properties
                            .get(name)
                            .into_iter()
                            .flat_map(|p| p.keys())
                        {
                            if !schema_props.contains(prop) {
                                schema_props.push(prop.clone());
                            }
                        }
                    }

                    // Also include explicitly referenced properties (non-wildcard, non-internal)
                    // that may be overflow properties not in the schema. System-managed
                    // timestamp columns (`_created_at`, `_updated_at`) requested via
                    // `created_at(r)` / `updated_at(r)` are kept too.
                    if let Some(props) = all_properties.get(edge_var) {
                        for p in props {
                            let passthrough =
                                !uni_common::core::schema::is_reserved_property_name(p)
                                    || matches!(p.as_str(), "_created_at" | "_updated_at");
                            if p != "*" && passthrough && !schema_props.contains(p) {
                                schema_props.push(p.clone());
                            }
                        }
                    }
                    schema_props
                } else {
                    all_properties
                        .get(edge_var)
                        .map(|props| {
                            props
                                .iter()
                                .filter(|p| is_edge_property(p))
                                .cloned()
                                .collect()
                        })
                        .unwrap_or_default()
                }
            } else {
                Vec::new()
            };

            // Check if any edge property is NOT in the schema (needs overflow_json)
            if let Some(edge_var) = step_variable {
                let has_wildcard = all_properties
                    .get(edge_var)
                    .is_some_and(|props| props.contains("*"));
                let edge_type_props = self.merged_edge_type_properties(edge_type_ids);
                let has_overflow_edge_props = edge_properties.iter().any(|p| {
                    p != "overflow_json"
                        && !uni_common::core::schema::is_reserved_property_name(p)
                        && !edge_type_props.contains_key(p.as_str())
                });
                // Add overflow_json if:
                // 1. Wildcard was used AND edge_properties is empty (no schema props for this edge type)
                // 2. OR there are overflow properties explicitly referenced
                let needs_overflow =
                    (has_wildcard && edge_properties.is_empty()) || has_overflow_edge_props;
                if needs_overflow && !edge_properties.contains(&"overflow_json".to_string()) {
                    edge_properties.push("overflow_json".to_string());
                }

                // Add _all_props for L0 edge property visibility: schemaless edges
                // store properties by name in L0, not as overflow_json blobs, so we
                // need _all_props to surface them through the DataFusion path.
                if has_wildcard && !edge_properties.contains(&"_all_props".to_string()) {
                    edge_properties.push("_all_props".to_string());
                }

                // An undirected hop files the edge under both endpoints, so the
                // traversal's source is whichever end this row matched from —
                // not the edge's stored tail. Materialising the whole
                // relationship without knowing which is which reports the same
                // edge as `b->a` on the row that walked it backwards. `_fwd`
                // carries the per-row answer; `add_edge_structural_projection`
                // uses it to put `_src`/`_dst` back the way they are stored.
                //
                // Requested only when a struct will actually be built: tracking
                // orientation costs the traversal a second adjacency probe, and
                // a directed hop knows the answer statically.
                if wants_orientation_column(
                    &direction,
                    is_variable_length,
                    edge_var,
                    all_properties,
                ) && !edge_properties.iter().any(|p| p == COL_FWD)
                {
                    edge_properties.push(COL_FWD.to_string());
                }
            }

            // Extract target vertex properties, expanding "*" wildcards
            let target_label_name_str = self.schema.label_name_by_id(target_label_id).unwrap_or("");
            let mut target_properties =
                self.resolve_properties(target_variable, target_label_name_str, all_properties);

            // Filter out "*" and the structural-only sentinel from
            // target_properties — they are used for structural projection
            // (bare variable access like `RETURN t`, or SET t.prop) but must
            // not be passed to GraphTraverseExec as actual property column
            // names.
            target_properties.retain(|p| p != "*" && p != STRUCT_ONLY_SENTINEL);

            // When wildcard access was requested, add `_all_props` — the same
            // rule `plan_scan_*` applies, and the same rule the two schemaless
            // traverse planners below already apply.
            //
            // This used to require `target_properties.is_empty()` as well, so a
            // schema-defined label never reached it: `resolve_properties`
            // expands `"*"` into the declared property names, leaving the list
            // non-empty. The result was that `RETURN n` produced a node struct
            // carrying `_all_props` from a scan and not from a traversal — the
            // same Cypher type with two Arrow types, which `UNION` rejects
            // outright (#191). The comment claimed to mirror `plan_scan_all`
            // and did not.
            let target_has_wildcard = all_properties
                .get(target_variable)
                .is_some_and(|p| p.contains("*"));
            if target_has_wildcard && !target_properties.iter().any(|p| p == "_all_props") {
                target_properties.push("_all_props".to_string());
            }

            // Check for non-schema properties that need CypherValue extraction.
            // For the traverse path, always use _all_props (not overflow_json) as
            // the CypherValue source since get_property_value handles _all_props directly.
            let target_label_props = if !target_label_name_str.is_empty() {
                self.schema.label_properties(target_label_name_str)
            } else {
                None
            };
            // Whether a name is declared by the schema, when the target's label
            // is known and when it is not.
            //
            // An uninferable label is not the same as a schemaless property. A
            // traversal whose edge type has several source labels — LDBC's
            // `HAS_CREATOR`, whose sources are `Comment` and `Post` — leaves
            // `target_label_id` at 0, and treating every name as non-schema
            // then forced `_all_props` onto a read that had asked for one
            // column. `_all_props` subsumes the narrow list downstream
            // (`build_target_property_columns`), so the traversal encoded every
            // property of every target row: at LDBC SF1, reading an 8-byte
            // `creationDate` off 83k rows cost 1131 MiB against 185 MiB for
            // binding the entity and reading nothing, and reading the 2000-char
            // `content` instead cost 1232 MiB — within 6%, because the name
            // requested made no difference (#209).
            //
            // So when the label is unknown, ask whether *any* label declares
            // the name. Only a name no label declares is genuinely schemaless
            // and needs the wildcard payload.
            let is_schema_prop = |p: &str| match target_label_props {
                Some(lp) => lp.contains_key(p),
                None => self.schema.properties.values().any(|lp| lp.contains_key(p)),
            };
            let has_non_schema_props = target_properties.iter().any(|p| {
                p != "overflow_json"
                    && p != "_all_props"
                    && !uni_common::core::schema::is_reserved_property_name(p)
                    && !is_schema_prop(p.as_str())
            });
            if has_non_schema_props && !target_properties.iter().any(|p| p == "_all_props") {
                target_properties.push("_all_props".to_string());
            }
            // Also check the filter for non-schema property references
            if let Some(filter_expr) = target_filter {
                let filter_props = crate::query::df_expr::collect_properties(filter_expr);
                // Same reasoning as above: an unknown label does not make a
                // filtered property schemaless.
                let has_overflow_filter = filter_props.iter().any(|(var, prop)| {
                    var == target_variable
                        && !uni_common::core::schema::is_reserved_property_name(prop)
                        && !is_schema_prop(prop.as_str())
                });
                if has_overflow_filter && !target_properties.iter().any(|p| p == "_all_props") {
                    target_properties.push("_all_props".to_string());
                }
            }
            // For schema-defined labels that also have overflow properties, add overflow_json
            // for the scan path compatibility (Lance storage has overflow_json column).
            if !target_label_name_str.is_empty()
                && has_non_schema_props
                && !target_properties.iter().any(|p| p == "overflow_json")
            {
                target_properties.push("overflow_json".to_string());
            }

            // Resolve target label name for property type lookups
            let target_label_name = if target_label_name_str.is_empty() {
                None
            } else {
                Some(target_label_name_str.to_string())
            };

            // Single-hop traversal
            // Note: target_label_id is not passed here because VIDs no longer embed label info.
            // Label filtering for traversals is handled via the fallback executor when DataFusion
            // cannot handle the query, or via explicit filter predicates.

            // Check if target variable is already bound (for cycle patterns like n-->k<--n)
            let bound_target_column =
                Self::detect_bound_target(&input_plan.schema(), target_variable);

            // Collect edge ID columns from previous hops for relationship uniqueness.
            // Look for both explicit edge variables (ending in "._eid") and
            // internal tracking columns (starting with "__eid_to_").
            //
            // Rebound edge patterns (e.g. OPTIONAL MATCH ()-[r]->() where `r` is already bound)
            // use a temporary edge variable `__rebound_{r}` for traversal and then filter on eid.
            // Do not treat the already-bound `{r}._eid` as "used" here, otherwise the only
            // candidate edge is filtered out before rebound matching.
            // Handle rebound struct variables from WITH + aggregation.
            // When edge or target variables have passed through aggregation, they become
            // struct columns. Extract ALL fields as flat columns so that:
            // 1. {edge}._eid is available for uniqueness checking
            // 2. {edge}.{property} is available for downstream RETURN/WHERE
            // 3. {target}._vid is available for the bound target filter
            // 4. {target}.{property} is available for downstream RETURN/WHERE
            let mut input_plan = input_plan;
            for rebound_var in [
                step_variable.and_then(|sv| sv.strip_prefix("__rebound_")),
                target_variable.strip_prefix("__rebound_"),
            ]
            .into_iter()
            .flatten()
            {
                if input_plan
                    .schema()
                    .field_with_name(rebound_var)
                    .ok()
                    .is_some_and(|f| {
                        matches!(
                            f.data_type(),
                            datafusion::arrow::datatypes::DataType::Struct(_)
                        )
                    })
                {
                    input_plan = Self::extract_all_struct_fields(input_plan, rebound_var)?;
                }
            }

            let rebound_bound_edge_col = step_variable
                .and_then(|sv| sv.strip_prefix("__rebound_"))
                .map(|bound| format!("{}._eid", bound));

            let used_edge_columns = Self::collect_used_edge_columns(
                &input_plan.schema(),
                scope_match_variables,
                rebound_bound_edge_col.as_deref(),
            );

            Arc::new(GraphTraverseExec::new(
                input_plan,
                source_col,
                edge_type_ids.to_vec(),
                adj_direction,
                target_variable.to_string(),
                step_variable.map(|s| s.to_string()),
                edge_properties,
                target_properties,
                target_label_name,
                None, // VIDs don't embed label - use VidLabelsIndex instead
                self.graph_ctx.clone(),
                optional,
                optional_pattern_vars.clone(),
                bound_target_column,
                used_edge_columns,
            ))
        } else {
            // Variable-length traversal
            let max_hops =
                Self::supported_hops(min_hops, max_hops, qpp_steps.map_or(1, <[_]>::len))?;
            {
                // Resolve target properties for VLP (same logic as single-hop above)
                let vlp_target_label_name_str =
                    self.schema.label_name_by_id(target_label_id).unwrap_or("");
                let vlp_target_properties_raw = self.resolve_properties(
                    target_variable,
                    vlp_target_label_name_str,
                    all_properties,
                );
                let target_has_wildcard = all_properties
                    .get(target_variable)
                    .is_some_and(|p| p.contains("*"));
                let vlp_target_label_props: Option<HashSet<String>> =
                    if vlp_target_label_name_str.is_empty() {
                        None
                    } else {
                        self.schema
                            .properties
                            .get(vlp_target_label_name_str)
                            .map(|props| props.keys().cloned().collect())
                    };
                let mut vlp_target_properties = sanitize_vlp_target_properties(
                    vlp_target_properties_raw,
                    target_has_wildcard,
                    vlp_target_label_props.as_ref(),
                );
                let vlp_target_label_name = if vlp_target_label_name_str.is_empty() {
                    None
                } else {
                    Some(vlp_target_label_name_str.to_string())
                };

                // Check if target variable is already bound (for patterns where target is in scope)
                let bound_target_column =
                    Self::detect_bound_target(&input_plan.schema(), target_variable);
                if bound_target_column.is_some() {
                    // For correlated patterns with bound target, traversal only needs reachability.
                    // Reuse existing bound target columns from input and avoid re-hydrating props.
                    vlp_target_properties.clear();
                }

                // VLP: extract simple property equality conditions for L0 checking
                let edge_property_conditions = edge_filter_expr
                    .map(|e| self.extract_edge_property_conditions(e))
                    .unwrap_or_default();

                // The same extraction applied to the *target* node's predicate,
                // so the traversal can narrow its accepting set instead of
                // treating every reachable vertex as an endpoint. Pruning only:
                // the `FilterExec` this planner puts above the traversal still
                // applies `target_filter` and remains the authoritative check,
                // which is what lets the narrowing be conservative.
                let target_property_conditions = target_filter
                    .map(|e| self.extract_edge_property_conditions(e))
                    .unwrap_or_default();

                // VLP: collect used edge columns for cross-pattern relationship uniqueness
                let used_edge_columns = Self::collect_used_edge_columns(
                    &input_plan.schema(),
                    scope_match_variables,
                    None,
                );

                // Group variables, derived from the SAME `steps` slice the NFA
                // and the per-hop filters come from, so their offsets cannot
                // drift from the slots the executor is handed.
                //
                // Pruned against the properties actually referenced by the
                // rest of the plan: a pattern may name its inner positions
                // without reading them, and materializing a group column
                // forces full path enumeration where endpoint-only BFS would
                // otherwise do.
                let qpp_group_bindings: Vec<crate::query::df_graph::nfa::QppGroupBinding> =
                    qpp_steps
                        .map(|steps| {
                            let step_names: Vec<(Option<String>, Option<String>)> = steps
                                .iter()
                                .map(|s| (s.edge_variable.clone(), s.target_variable.clone()))
                                .collect();
                            crate::query::df_graph::nfa::qpp_group_bindings(
                                qpp_inner_source,
                                &step_names,
                            )
                        })
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|b| all_properties.contains_key(&b.name))
                        .collect();

                // VLP: determine output mode based on bound variables
                let output_mode = if !qpp_group_bindings.is_empty() {
                    crate::query::df_graph::nfa::VlpOutputMode::GroupVariables
                } else if step_variable.is_some() {
                    crate::query::df_graph::nfa::VlpOutputMode::StepVariable
                } else if path_variable.is_some() {
                    crate::query::df_graph::nfa::VlpOutputMode::FullPath
                } else if self.multiplicity_insensitive.load(Ordering::Relaxed) {
                    crate::query::df_graph::nfa::VlpOutputMode::Reachability
                } else {
                    crate::query::df_graph::nfa::VlpOutputMode::EndpointsPerPath
                };

                // Compile QPP NFA if multi-step pattern, otherwise let exec compile VLP NFA
                // Per-hop filter specs, derived from the SAME `steps` slice
                // the NFA is built from, so the slot indices the NFA hands the
                // executor always line up with this list.
                let qpp_step_filters: Vec<QppStepFilterSpec> = qpp_steps
                    .map(|steps| {
                        steps
                            .iter()
                            .map(|s| QppStepFilterSpec {
                                edge_type_ids: s.edge_type_ids.clone(),
                                direction: convert_direction(s.direction.clone()),
                                target_label: s.target_label.clone(),
                                edge_conditions: s
                                    .edge_filter_expr
                                    .as_ref()
                                    .map(|e| self.extract_edge_property_conditions(e))
                                    .unwrap_or_default(),
                                target_conditions: s
                                    .target_property_expr
                                    .as_ref()
                                    .map(|e| self.extract_edge_property_conditions(e))
                                    .unwrap_or_default(),
                            })
                            .collect()
                    })
                    .unwrap_or_default();

                let qpp_nfa = qpp_steps.map(|steps| {
                    use crate::query::df_graph::nfa::{QppStep, VertexConstraint};
                    let hops_per_iter = steps.len();
                    let min_iter = min_hops / hops_per_iter;
                    let max_iter = max_hops / hops_per_iter;
                    let nfa_steps: Vec<QppStep> = steps
                        .iter()
                        .map(|s| QppStep {
                            edge_type_ids: s.edge_type_ids.clone(),
                            direction: convert_direction(s.direction.clone()),
                            target_constraint: s
                                .target_label
                                .as_ref()
                                .map(|l| VertexConstraint::Label(l.clone())),
                        })
                        .collect();
                    let nfa = crate::query::df_graph::nfa::PathNfa::from_qpp(
                        nfa_steps, min_iter, max_iter,
                    );
                    match steps.first().and_then(|s| s.source_label.clone()) {
                        Some(label) => nfa.with_iteration_source_constraint(
                            hops_per_iter,
                            VertexConstraint::Label(label),
                        ),
                        None => nfa,
                    }
                });

                Arc::new(GraphVariableLengthTraverseExec::new(
                    input_plan,
                    source_col,
                    edge_type_ids.to_vec(),
                    adj_direction,
                    min_hops,
                    max_hops,
                    target_variable.to_string(),
                    step_variable.map(|s| s.to_string()),
                    path_variable.map(|s| s.to_string()),
                    vlp_target_properties,
                    vlp_target_label_name,
                    self.graph_ctx.clone(),
                    optional,
                    bound_target_column,
                    edge_property_conditions,
                    target_property_conditions,
                    used_edge_columns,
                    path_mode.clone(),
                    output_mode,
                    qpp_nfa,
                    qpp_step_filters,
                    qpp_group_bindings,
                ))
            }
        };

        // Add structural projections for bare variable access (RETURN t, labels(t), etc.)
        let mut traverse_plan = traverse_plan;

        // M5b.3 — Native↔virtual joins mid-pattern. When the destination
        // label of the traversal is a plugin-registered virtual label, the
        // graph operator above has produced `{target}._vid` against the
        // native adjacency (so this only makes sense when host storage
        // contains edges whose destination vid is the virtual encoding).
        // Hydrate target properties from the corresponding `CatalogTable`
        // by inner-joining a `CatalogVertexScanExec` on `{target}._vid`.
        // The catalog scan side carries `_vid`, `_labels`, and the
        // requested properties — we drop its `_vid` after the join so the
        // output schema stays unambiguous for downstream consumers.
        if uni_common::core::schema::is_virtual_label_id(target_label_id) {
            traverse_plan = self.hydrate_virtual_target_from_catalog(
                traverse_plan,
                target_label_id,
                target_variable,
                all_properties,
                optional,
            )?;
        }

        // Structural projection for target variable
        traverse_plan = self.add_wildcard_structural_projection(
            traverse_plan,
            target_variable,
            all_properties,
        )?;

        // Structural projection for edge variable
        // Only for single-hop traversals; VLP step variables are already List<Edge>
        traverse_plan = self.maybe_add_edge_structural_projection(
            traverse_plan,
            step_variable,
            source_variable,
            target_variable,
            all_properties,
            is_variable_length,
            &direction,
        )?;

        // Apply target filter if present
        if let Some(filter_expr) = target_filter {
            // Build context with variable kinds for this traverse
            let mut variable_kinds = HashMap::new();
            variable_kinds.insert(source_variable.to_string(), VariableKind::Node);
            variable_kinds.insert(target_variable.to_string(), VariableKind::Node);
            if let Some(sv) = step_variable {
                variable_kinds.insert(sv.to_string(), VariableKind::edge_for(is_variable_length));
            }
            if let Some(pv) = path_variable {
                variable_kinds.insert(pv.to_string(), VariableKind::Path);
            }
            let mut variable_labels = HashMap::new();
            if let Some(sv) = step_variable
                && edge_type_ids.len() == 1
                && let Some(name) = self.schema.edge_type_name_by_id(edge_type_ids[0])
            {
                variable_labels.insert(sv.to_string(), name.to_string());
            }
            let target_label_name_str = self.schema.label_name_by_id(target_label_id).unwrap_or("");
            if !target_label_name_str.is_empty() {
                variable_labels.insert(
                    target_variable.to_string(),
                    target_label_name_str.to_string(),
                );
            }
            let ctx = TranslationContext {
                statement_time: self.graph_ctx.statement_time(),
                parameters: self.params.clone(),
                variable_labels,
                variable_kinds,
                ..Default::default()
            };
            let df_filter = cypher_expr_to_df(filter_expr, Some(&ctx))?;
            let schema = traverse_plan.schema();
            let session = self.session_ctx.read();
            let physical_filter =
                self.create_physical_filter_expr(&df_filter, &schema, &session)?;

            if optional {
                Ok(Arc::new(OptionalFilterExec::new(
                    traverse_plan,
                    physical_filter,
                    optional_pattern_vars.clone(),
                )))
            } else {
                Ok(Arc::new(FilterExec::try_new(
                    physical_filter,
                    traverse_plan,
                )?))
            }
        } else {
            Ok(traverse_plan)
        }
    }

    /// The scan of the relationships of the type `id`, which a plugin serves.
    ///
    /// `properties` are those a step reads of them; `_all_props` stands for every
    /// one the plugin's table has.
    ///
    /// # Errors
    ///
    /// Returns an error if the plugin no longer serves the type, or if its table
    /// cannot be read as relationships.
    fn plan_virtual_edges(&self, id: u32, properties: &[String]) -> Result<VirtualEdges> {
        let entry = self
            .plugin_registry
            .virtual_edge_type_by_id(id)
            .ok_or_else(|| {
                anyhow!(
                    "Virtual edge-type id {id:#x} has no registered CatalogTable; the originating \
                     CatalogProvider may have been deregistered after the plan was cached"
                )
            })?;
        let every = properties.iter().any(|p| p == "_all_props");
        let mut read = edge_properties(entry.table.as_ref());
        read.retain(|name| every || properties.contains(name));
        let scan = CatalogEdgeScanExec::try_new(
            Arc::clone(&entry.table),
            id,
            entry.name.as_str(),
            entry.name.as_str(),
            read,
        )?;
        Ok(VirtualEdges {
            type_name: entry.name.as_str().into(),
            scan: Arc::new(scan),
        })
    }

    /// Plan a schemaless edge traversal (TraverseMainByType).
    ///
    /// This is used for edges without a schema-defined type that must query the main edges table.
    /// Supports OR relationship types like `[:KNOWS|HATES]` via multiple type_names.
    #[expect(clippy::too_many_arguments)]
    fn plan_traverse_main_by_type(
        &self,
        input: &LogicalPlan,
        type_names: &[String],
        virtual_type_ids: &[u32],
        direction: AstDirection,
        source_variable: &str,
        target_variable: &str,
        step_variable: Option<&str>,
        optional: bool,
        optional_pattern_vars: &HashSet<String>,
        all_properties: &HashMap<String, HashSet<String>>,
        scope_match_variables: &HashSet<String>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_plan =
            self.plan_optional_input(input, optional, optional_pattern_vars, all_properties)?;

        let adj_direction = convert_direction(direction.clone());
        let (input_plan, source_col) = Self::resolve_source_vid_col(input_plan, source_variable)?;

        // Check if target variable is already bound (for patterns where target is in scope)
        let bound_target_column = Self::detect_bound_target(&input_plan.schema(), target_variable);

        // Extract edge properties for schemaless edges (all treated as Utf8/JSON).
        // `*` and the struct-only sentinel drive structural projection below and
        // are not column names — every other property list in this planner drops
        // both, and requesting `__set_struct__` as an edge column asks storage
        // for a property that cannot exist.
        let mut edge_properties: Vec<String> = if let Some(edge_var) = step_variable {
            all_properties
                .get(edge_var)
                .map(|props| {
                    props
                        .iter()
                        .filter(|p| is_edge_property(p))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        };

        // An undirected hop may walk an edge from either end, so which end is the
        // stored source is only knowable per row. Request `_fwd` so the structural
        // projection below can restore `_src`/`_dst` to the way the edge is
        // stored, exactly as the schema'd `Traverse` path does.
        //
        // Without it that projection still runs but silently takes its no-`_fwd`
        // fallback — raw traversal order — and the same edge comes back as `a->b`
        // on one row and `b->a` on the other. The schema'd path was fixed for
        // this; this one kept the defect because no test covered it (#193).
        //
        // Gated on a struct actually being built: tracking orientation costs the
        // traversal a second adjacency probe, and a directed hop knows the answer
        // statically.
        if let Some(edge_var) = step_variable {
            // `is_variable_length: false` is structural, not an assumption: a
            // schemaless variable-length hop is planned by
            // `plan_traverse_main_by_type_vlp`, never by this function. The
            // schema'd path needs the flag because one function serves both.
            if wants_orientation_column(&direction, false, edge_var, all_properties)
                && !edge_properties.iter().any(|p| p == COL_FWD)
            {
                edge_properties.push(COL_FWD.to_string());
            }
        }

        // If edge has wildcard, include _all_props for keys()/properties() support
        if let Some(edge_var) = step_variable
            && all_properties
                .get(edge_var)
                .is_some_and(|props| props.contains("*"))
            && !edge_properties.iter().any(|p| p == "_all_props")
        {
            edge_properties.push("_all_props".to_string());
        }

        // Extract target vertex properties
        let mut target_properties: Vec<String> = all_properties
            .get(target_variable)
            .map(|props| {
                props
                    .iter()
                    .filter(|p| *p != "*" && *p != EDGE_IDENTITY && *p != NODE_IDENTITY)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();

        // Always include _all_props so post-traverse filters can rewrite
        // property accesses to json_get_* calls against the CypherValue blob.
        // Also include it when wildcard access was requested (RETURN n) even if empty.
        let target_has_wildcard = all_properties
            .get(target_variable)
            .is_some_and(|p| p.contains("*"));
        if (target_has_wildcard || !target_properties.is_empty())
            && !target_properties.iter().any(|p| p == "_all_props")
        {
            target_properties.push("_all_props".to_string());
        }
        if bound_target_column.is_some() {
            // Target already comes from outer scope; avoid redundant property materialization.
            target_properties.clear();
        }

        // Compute used_edge_columns for relationship uniqueness (same logic as Traverse).
        // Exclude the rebound edge's own column so the BFS can match the bound edge.
        let rebound_bound_edge_col = step_variable
            .and_then(|sv| sv.strip_prefix("__rebound_"))
            .map(|bound| format!("{}._eid", bound));
        let used_edge_columns = Self::collect_used_edge_columns(
            &input_plan.schema(),
            scope_match_variables,
            rebound_bound_edge_col.as_deref(),
        );

        let virtual_edges = virtual_type_ids
            .iter()
            .map(|&id| self.plan_virtual_edges(id, &edge_properties))
            .collect::<Result<Vec<_>>>()?;
        let stored_types = type_names
            .iter()
            .filter(|name| !virtual_edges.iter().any(|v| *v.type_name == ***name))
            .cloned()
            .collect();

        // Create the schemaless traversal execution plan
        let traverse_plan: Arc<dyn ExecutionPlan> = Arc::new(GraphTraverseMainExec::new(
            input_plan,
            source_col,
            stored_types,
            virtual_edges,
            adj_direction,
            target_variable.to_string(),
            step_variable.map(|s| s.to_string()),
            edge_properties.clone(),
            target_properties,
            self.graph_ctx.clone(),
            optional,
            optional_pattern_vars.clone(),
            bound_target_column,
            used_edge_columns,
        ));

        let mut result_plan = traverse_plan;

        // Structural projection for target variable (RETURN t, labels(t), etc.)
        result_plan =
            self.add_wildcard_structural_projection(result_plan, target_variable, all_properties)?;

        // Structural projection for edge variable (type(r), RETURN r, etc.)
        result_plan = self.maybe_add_edge_structural_projection(
            result_plan,
            step_variable,
            source_variable,
            target_variable,
            all_properties,
            false, // not variable-length
            &direction,
        )?;

        Ok(result_plan)
    }

    /// The upper hop bound the path automaton can hold, given the pattern's.
    ///
    /// A bound past the limit is lowered to it, by whole repetitions of
    /// `hops_per_iteration`; the search reports it if that cut anything off.
    ///
    /// # Errors
    ///
    /// Returns an error if `min_hops` is past the limit: every path asked for
    /// is then longer than any the search can list, so an empty answer would
    /// claim something it did not check.
    fn supported_hops(
        min_hops: usize,
        max_hops: usize,
        hops_per_iteration: usize,
    ) -> Result<usize> {
        use crate::query::df_graph::nfa::MAX_NFA_HOPS;
        if max_hops <= MAX_NFA_HOPS || min_hops > max_hops {
            return Ok(max_hops.min(MAX_NFA_HOPS));
        }
        let limit = MAX_NFA_HOPS - MAX_NFA_HOPS % hops_per_iteration.max(1);
        if min_hops > limit {
            anyhow::bail!(
                "Variable-length pattern asks for at least {min_hops} hops; \
                 the most a path can have is {limit}"
            );
        }
        Ok(limit)
    }

    /// Plan a schemaless edge traversal with variable-length paths (TraverseMainByType VLP).
    ///
    /// This is used for VLP patterns on edges without a schema-defined type that must query the main edges table.
    /// Supports OR relationship types like `[:KNOWS|HATES]` via multiple type_names.
    #[expect(clippy::too_many_arguments)]
    fn plan_traverse_main_by_type_vlp(
        &self,
        input: &LogicalPlan,
        type_names: &[String],
        direction: AstDirection,
        source_variable: &str,
        target_variable: &str,
        step_variable: Option<&str>,
        min_hops: usize,
        max_hops: usize,
        path_variable: Option<&str>,
        optional: bool,
        optional_pattern_vars: &HashSet<String>,
        all_properties: &HashMap<String, HashSet<String>>,
        edge_filter_expr: Option<&Expr>,
        path_mode: &crate::query::df_graph::nfa::PathMode,
        scope_match_variables: &HashSet<String>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_plan =
            self.plan_optional_input(input, optional, optional_pattern_vars, all_properties)?;

        let adj_direction = convert_direction(direction);
        let (input_plan, source_col) = Self::resolve_source_vid_col(input_plan, source_variable)?;

        // Check if target variable is already bound (for patterns where target is in scope)
        let bound_target_column = Self::detect_bound_target(&input_plan.schema(), target_variable);

        // Extract target vertex properties
        let mut target_properties: Vec<String> = all_properties
            .get(target_variable)
            .map(|props| {
                props
                    .iter()
                    .filter(|p| *p != "*" && *p != EDGE_IDENTITY && *p != NODE_IDENTITY)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();

        // Always include _all_props so post-traverse filters can rewrite
        // property accesses to json_get_* calls against the CypherValue blob.
        // Also include it when wildcard access was requested (RETURN n) even if empty.
        let target_has_wildcard = all_properties
            .get(target_variable)
            .is_some_and(|p| p.contains("*"));
        if (target_has_wildcard || !target_properties.is_empty())
            && !target_properties.iter().any(|p| p == "_all_props")
        {
            target_properties.push("_all_props".to_string());
        }
        if bound_target_column.is_some() {
            // Correlated EXISTS only requires reachability; keep bound target columns from input.
            target_properties.clear();
        }

        // VLP: extract edge property conditions for BFS-level filtering
        let edge_property_conditions = edge_filter_expr
            .map(|e| self.extract_edge_property_conditions(e))
            .unwrap_or_default();

        // VLP: collect used edge columns for cross-pattern relationship uniqueness
        let used_edge_columns =
            Self::collect_used_edge_columns(&input_plan.schema(), scope_match_variables, None);

        // VLP: determine output mode based on bound variables
        let output_mode = if step_variable.is_some() {
            crate::query::df_graph::nfa::VlpOutputMode::StepVariable
        } else if path_variable.is_some() {
            crate::query::df_graph::nfa::VlpOutputMode::FullPath
        } else if self.multiplicity_insensitive.load(Ordering::Relaxed) {
            crate::query::df_graph::nfa::VlpOutputMode::Reachability
        } else {
            crate::query::df_graph::nfa::VlpOutputMode::EndpointsPerPath
        };

        let traverse_plan = Arc::new(GraphVariableLengthTraverseMainExec::new(
            input_plan,
            source_col,
            type_names.to_vec(),
            adj_direction,
            min_hops,
            max_hops,
            target_variable.to_string(),
            step_variable.map(|s| s.to_string()),
            path_variable.map(|s| s.to_string()),
            target_properties,
            self.graph_ctx.clone(),
            optional,
            bound_target_column,
            edge_property_conditions,
            used_edge_columns,
            path_mode.clone(),
            output_mode,
        ));

        Ok(traverse_plan)
    }

    /// Plan a shortest path computation.
    #[expect(clippy::too_many_arguments)]
    fn plan_shortest_path(
        &self,
        input: &LogicalPlan,
        edge_type_ids: &[u32],
        direction: AstDirection,
        source_variable: &str,
        target_variable: &str,
        path_variable: &str,
        step_variable: Option<&str>,
        all_shortest: bool,
        min_hops: u32,
        max_hops: u32,
        edge_filter_expr: Option<&Expr>,
        edge_row_conditions: &[(String, Expr)],
        optional: bool,
        optional_pattern_vars: &HashSet<String>,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // A map with per-row values may read the open end, so its rows need it.
        let open_end = if edge_row_conditions.is_empty() {
            OpenEnd::of(input, source_variable, target_variable)
        } else {
            None
        };
        // Under OPTIONAL MATCH an end that was bound before the clause is part
        // of the entering row, and each of those rows wants an answer.
        let open_end = open_end.filter(|end| {
            let open = match end.expansion {
                Expansion::FromSource => target_variable,
                Expansion::FromTarget => source_variable,
            };
            !optional || optional_pattern_vars.contains(open)
        });
        let input = open_end.as_ref().map_or(input, |end| &end.rows);
        let input_plan =
            self.plan_optional_input(input, optional, optional_pattern_vars, all_properties)?;

        let mut adj_direction = convert_direction(direction);
        let mut source_col = format!("{}._vid", source_variable);
        let mut target_col = format!("{}._vid", target_variable);
        if let Some(end) = &open_end
            && end.expansion == Expansion::FromTarget
        {
            std::mem::swap(&mut source_col, &mut target_col);
            adj_direction = match adj_direction {
                Direction::Outgoing => Direction::Incoming,
                Direction::Incoming => Direction::Outgoing,
                Direction::Both => Direction::Both,
            };
        }
        let open_col = target_col.clone();

        // An inline property map is always a conjunction of equalities, which
        // is exactly what this extractor supports — the same conversion the
        // variable-length path performs before building its `EidFilter`.
        let edge_property_conditions = edge_filter_expr
            .map(|e| self.extract_edge_property_conditions(e))
            .unwrap_or_default();

        // Map values computed per row, compiled against the rows entering the
        // search; the operator evaluates them per batch.
        let row_conditions = if edge_row_conditions.is_empty() {
            Vec::new()
        } else {
            let schema = input_plan.schema();
            let mut ctx = self.translation_context_for_plan(input);
            ctx.available_columns =
                Some(schema.fields().iter().map(|f| f.name().clone()).collect());
            let session = self.session_ctx.read();
            let state = session.state();
            let compiler = self.expr_compiler(&state, Some(&ctx));
            edge_row_conditions
                .iter()
                .map(|(name, value)| Ok((name.clone(), compiler.compile(value, &schema)?)))
                .collect::<Result<Vec<_>>>()?
        };

        let search = GraphShortestPathExec::new(
            input_plan,
            source_col,
            target_col,
            edge_type_ids.to_vec(),
            adj_direction,
            path_variable.to_string(),
            step_variable.map(str::to_string),
            self.graph_ctx.clone(),
            all_shortest,
            min_hops,
            max_hops,
            edge_property_conditions,
            row_conditions,
            optional,
        );
        let Some(end) = open_end else {
            return Ok(Arc::new(search));
        };
        let nodes = self.plan_internal(end.nodes, all_properties)?;
        Self::join_reached(
            nodes,
            &open_col,
            Arc::new(search.expanding(end.expansion)),
            &reached_column(path_variable),
            optional,
        )
    }

    /// Joins `nodes` to the rows of an expanding `search` by the vertex each
    /// of them reached, and drops the column that names it.
    ///
    /// A row that reached nothing stays, without a node, when `optional`.
    fn join_reached(
        nodes: Arc<dyn ExecutionPlan>,
        node_column: &str,
        search: Arc<dyn ExecutionPlan>,
        reached_column: &str,
        optional: bool,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::common::NullEquality;
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::PhysicalExpr;
        use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};

        let column = |plan: &Arc<dyn ExecutionPlan>, name: &str| -> Result<Arc<dyn PhysicalExpr>> {
            Ok(Arc::new(Column::new_with_schema(name, &plan.schema())?))
        };
        let on = vec![(
            column(&nodes, node_column)?,
            column(&search, reached_column)?,
        )];
        let join = HashJoinExec::try_new(
            nodes,
            search,
            on,
            None,
            &if optional {
                JoinType::Right
            } else {
                JoinType::Inner
            },
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?;
        let kept: Vec<(Arc<dyn PhysicalExpr>, String)> = join
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| field.name() != reached_column)
            .map(|(i, field)| {
                let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), i));
                (column, field.name().clone())
            })
            .collect();
        Ok(Arc::new(ProjectionExec::try_new(kept, Arc::new(join))?))
    }

    /// Plans the input of a step, tagging the rows entering its clause when the
    /// clause is an `OPTIONAL MATCH`.
    fn plan_optional_input(
        &self,
        input: &LogicalPlan,
        optional: bool,
        clause_vars: &HashSet<String>,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if optional {
            self.plan_tagging_optional_entry(input, clause_vars, all_properties)
        } else {
            self.plan_internal(input, all_properties)
        }
    }

    /// Plan the input of a step of an `OPTIONAL MATCH`, or of the filter that
    /// closes it, tagging the rows that enter the clause.
    ///
    /// A node the clause scans for itself is cross-joined onto the entering
    /// rows, so one entering row reaches the operator as one row per candidate.
    /// The closing `OptionalFilterExec` must decide per *entering* row, which
    /// only a tag applied before those cross joins identifies: grouping by the
    /// bound node ids instead merges entering rows that bind the same nodes, or
    /// none (`UNWIND [1, 1] AS x OPTIONAL MATCH (b:B) WHERE b.v > x` kept one
    /// NULL row of two). Walks the left spine of cross joins past each
    /// right side that binds one of `clause_vars`, tags what is left, and
    /// rebuilds the joins as `plan_internal` would. `tag_optional_source`
    /// declines to tag a subtree that still binds a clause variable, so an
    /// unexpected shape is left untagged rather than tagged wrongly.
    fn plan_tagging_optional_entry(
        &self,
        plan: &LogicalPlan,
        clause_vars: &HashSet<String>,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if let LogicalPlan::CrossJoin { left, right } = plan
            && collect_plan_variables(right)
                .iter()
                .any(|v| clause_vars.contains(v))
        {
            let left_plan = self.plan_tagging_optional_entry(left, clause_vars, all_properties)?;
            let right_plan = self.plan_internal(right, all_properties)?;
            return Ok(Arc::new(
                datafusion::physical_plan::joins::CrossJoinExec::new(left_plan, right_plan),
            ));
        }
        let planned = self.plan_internal(plan, all_properties)?;
        Ok(tag_optional_source(planned, true, clause_vars))
    }

    /// Plan a filter operation.
    ///
    /// When `optional_variables` is non-empty, applies OPTIONAL MATCH WHERE semantics:
    /// rows where all optional variables are NULL are preserved regardless of the predicate.
    fn plan_filter(
        &self,
        input: &LogicalPlan,
        predicate: &Expr,
        optional_variables: &HashSet<String>,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Optimization (issue #53): when input is a CrossJoin and the predicate
        // contains equi-join conditions across the two sides, emit HashJoinExec
        // instead of FilterExec(CrossJoinExec). Issue #54 extends this to
        // OPTIONAL MATCH (LeftOuter/RightOuter HashJoin) when the predicate is
        // a pure equi-join — see try_plan_cross_join_as_hash_join for the
        // safety conditions.
        if let Some(rewrite) =
            self.try_plan_exists_as_join(input, predicate, optional_variables, all_properties)?
            && let Some(plan) = self.accept(rewrite)
        {
            return Ok(plan);
        }
        if let LogicalPlan::CrossJoin { left, right } = input {
            let rewrite = self.try_plan_cross_join_as_hash_join(
                left,
                right,
                predicate,
                optional_variables,
                all_properties,
            )?;
            if let Some(plan) = self.accept(rewrite) {
                return Ok(plan);
            }
        }

        // `ANY(x IN n.p WHERE x IN …)` and a `CONTAINS` on a JSON path stay
        // in this filter (its compiler is the only one that handles
        // quantifiers and nested property access), but the scan below can
        // read their candidates from an index (C11, C24).
        let inverted_scan = match input {
            LogicalPlan::Scan {
                label_id,
                labels,
                variable,
                filter,
                optional: false,
            } if labels.len() <= 1 => {
                let hint = self.candidate_prefilter(Some(predicate), variable, *label_id);
                // A conjunct on a keyed property (`m.ts > datetime(...)`)
                // also bounds the scan's index-key filter.
                let keyed = !crate::query::pushdown::IndexAwareAnalyzer::new(&self.schema)
                    .analyze(predicate, variable, *label_id)
                    .keyed_predicates
                    .is_empty();
                (hint.is_some() || keyed).then_some((*label_id, variable, filter, hint))
            }
            _ => None,
        };
        let input_plan = match inverted_scan {
            Some((label_id, variable, filter, hint)) => self.plan_scan_hinted(
                label_id,
                variable,
                filter.as_ref(),
                false,
                all_properties,
                hint,
                Some(predicate),
            )?,
            None => self.plan_optional_input(
                input,
                !optional_variables.is_empty(),
                optional_variables,
                all_properties,
            )?,
        };
        let input_width = input_plan.schema().fields().len();
        // An unresolved `startNode(r)` in the predicate reads `r`'s endpoint
        // from a hydrated column, as it does in a projection
        // (`plan_project_from_input`); the columns are dropped again below.
        let input_plan = self.hydrate_endpoints_for(input_plan, &[(predicate.clone(), None)])?;
        let schema = input_plan.schema();

        // Use CypherPhysicalExprCompiler for all filters (handles both schema-typed
        // and schemaless LargeBinary/CypherValue columns without coercion failures).
        let mut ctx = self.translation_context_for_plan(input);
        ctx.available_columns = Some(schema.fields().iter().map(|f| f.name().clone()).collect());
        ctx.node_variable_hints.extend(
            schema
                .fields()
                .iter()
                .map(|f| f.name())
                .filter(|name| name.starts_with(ENDPOINT_COLUMN_PREFIX))
                .cloned(),
        );
        let ctx = ctx;
        let session = self.session_ctx.read();
        let state = session.state();
        let compiler = self.expr_compiler(&state, Some(&ctx));
        let physical_predicate = compiler.compile_predicate(predicate, &schema)?;

        // For OPTIONAL MATCH: use OptionalFilterExec for proper NULL row preservation.
        let filtered: Arc<dyn ExecutionPlan> = if optional_variables.is_empty() {
            Arc::new(FilterExec::try_new(physical_predicate, input_plan)?)
        } else {
            Arc::new(OptionalFilterExec::new(
                input_plan,
                physical_predicate,
                optional_variables.clone(),
            ))
        };
        if schema.fields().len() == input_width {
            return Ok(filtered);
        }
        let kept = schema
            .fields()
            .iter()
            .take(input_width)
            .enumerate()
            .map(|(idx, field)| {
                (
                    Arc::new(datafusion::physical_expr::expressions::Column::new(
                        field.name(),
                        idx,
                    )) as Arc<dyn datafusion::physical_expr::PhysicalExpr>,
                    field.name().clone(),
                )
            })
            .collect::<Vec<_>>();
        Ok(Arc::new(ProjectionExec::try_new(kept, filtered)?))
    }

    /// Issue #53 optimization: try to convert Filter(CrossJoin(L, R), pred) into
    /// HashJoinExec when `pred` contains an equi-join condition across the two
    /// sides. Declines (and the caller falls through to `FilterExec`) when
    /// the pattern doesn't apply or when join key types can't be unified; the
    /// decline carries the reason (`hash_join.*`).
    ///
    /// Left/right-only conjuncts are pushed into a wrapper `Filter` over each
    /// subtree before planning, so nested CrossJoins re-trigger the same
    /// optimization recursively via `plan_internal`.
    fn try_plan_cross_join_as_hash_join(
        &self,
        left: &LogicalPlan,
        right: &LogicalPlan,
        predicate: &Expr,
        optional_variables: &HashSet<String>,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<crate::query::diagnostics::Rewrite<Arc<dyn ExecutionPlan>>> {
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};

        let left_vars = collect_plan_variables(left);
        let right_vars = collect_plan_variables(right);
        let cls = classify_join_predicate(predicate, &left_vars, &right_vars);

        if cls.equi_pairs.is_empty() {
            return Ok(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("hash_join.no_equi_predicate"),
            ));
        }

        // Determine join type from optional_variables.
        //
        // OPTIONAL MATCH semantics (per OptionalFilterExec) require that for
        // each "source group" (rows of the required side), if all rows fail
        // the predicate we still emit one row with the optional side NULLed.
        // A LeftOuter HashJoin gives the same behavior **only when** the
        // predicate is a pure equi-join across the required and optional
        // sides — any non-equi conjunct (left_only, right_only, residual) on
        // either side could drop a row that OPTIONAL semantics would have
        // NULL-preserved. So for the OPTIONAL path we accept only pure
        // equi-joins; everything else falls back to OptionalFilterExec.
        let left_optional: HashSet<&String> = optional_variables
            .iter()
            .filter(|v| left_vars.contains(*v))
            .collect();
        let right_optional: HashSet<&String> = optional_variables
            .iter()
            .filter(|v| right_vars.contains(*v))
            .collect();

        let join_type = match (left_optional.is_empty(), right_optional.is_empty()) {
            (true, true) => JoinType::Inner,
            (true, false) => JoinType::Left,
            (false, true) => JoinType::Right,
            (false, false) => {
                return Ok(crate::query::diagnostics::Rewrite::Declined(
                    crate::query::diagnostics::Decline::new("hash_join.optional_both_sides"),
                ));
            } // optional vars on both sides — bail
        };

        // For outer joins: only safe when the predicate is purely equi-joins
        // (no left_only/right_only/residual conjuncts).
        if !matches!(join_type, JoinType::Inner)
            && (!cls.left_only.is_empty() || !cls.right_only.is_empty() || cls.residual.is_some())
        {
            return Ok(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("hash_join.outer_non_equi"),
            ));
        }

        // UNWIND IN-list scan pushdown (issue #54 part 3) is now handled
        // by the standalone `merge_unwind_in_filters` pre-pass at
        // `HybridPhysicalPlanner::plan`. That pass walks the LogicalPlan
        // tree BEFORE any physical-plan optimization can bail (e.g.,
        // `unify_join_key_types` refusing a dtype pairing), so the
        // scan-side filters always survive — regardless of whether this
        // function emits HashJoinExec or falls back to FilterExec(CrossJoin).
        //
        // Left-only / right-only conjuncts (from `classify_join_predicate`)
        // remain handled here because they're predicate-decomposition
        // concerns specific to HashJoin emission, not UNWIND-IN-list
        // pushdown. They flow into wrap_with_filter below.
        tracing::debug!(
            target: "uni_query::cross_join_in_pushdown",
            equi_pairs = cls.equi_pairs.len(),
            left_only = cls.left_only.len(),
            right_only = cls.right_only.len(),
            has_residual = cls.residual.is_some(),
            "try_plan_cross_join_as_hash_join: classified predicate"
        );

        let left_filters: Vec<Expr> = cls.left_only.clone();
        let right_filters: Vec<Expr> = cls.right_only.clone();
        let left_with_filter = filter_join_side(left.clone(), &left_filters);
        let right_with_filter = filter_join_side(right.clone(), &right_filters);
        let left_plan = self.plan_internal(&left_with_filter, all_properties)?;
        let right_plan = self.plan_internal(&right_with_filter, all_properties)?;

        // Mirror the CrossJoin lowering (the `LogicalPlan::CrossJoin` arm): for a
        // Locy IS-ref join (graph scan × derived scan), strip the structural
        // bare-variable struct columns ("it", "b", …) from the left that collide
        // with the derived scan's column names. Without this, the left subtree
        // exposes both `it._vid` (flat) and a bare struct `it`, and the derived
        // scan re-introduces a bare `it` (UInt64) — so downstream references and
        // the post-join filter resolve the wrong "it"/"b" (Struct vs UInt64),
        // failing physical planning. The CrossJoin path strips these before the
        // join; the HashJoin path must too (issue #131).
        let left_plan = if matches!(right, LogicalPlan::LocyDerivedScan { .. }) {
            let derived_schema = right_plan.schema();
            let derived_names: HashSet<&str> = derived_schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            strip_conflicting_structural_columns(left_plan, &derived_names)?
        } else {
            left_plan
        };

        // Compile each (l_expr, r_expr) pair into hash keys of one dtype (see
        // `unify_join_key_types`). If any pair can't be unified, fall through
        // to FilterExec.
        let left_schema = left_plan.schema();
        let right_schema = right_plan.schema();
        let left_ctx = self.translation_context_for_plan(&left_with_filter);
        let right_ctx = self.translation_context_for_plan(&right_with_filter);

        // Build join keys. A pair keyed through a coarse bucket key also
        // yields its original equality, re-checked as a join filter below.
        // Drop the session lock between this scope and HashJoinExec construction.
        let mut rechecks: Vec<Expr> = Vec::new();
        let on: Vec<(
            Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        )> = {
            let session = self.session_ctx.read();
            let state = session.state();

            let left_compiler = self.expr_compiler(&state, Some(&left_ctx));
            let right_compiler = self.expr_compiler(&state, Some(&right_ctx));

            let mut pairs: Vec<(
                Arc<dyn datafusion::physical_plan::PhysicalExpr>,
                Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            )> = Vec::with_capacity(cls.equi_pairs.len());

            for (l_expr, r_expr) in &cls.equi_pairs {
                // Join two entities on identity, not on their whole structs.
                //
                // `compile_binary_op_dispatch` performs this rewrite for a
                // comparison it sees whole, but an equi-join splits `a = b`
                // into a key per side and compiles each against a context
                // holding only its own variable — so neither compiler can see
                // that both sides are entities, and each asks for a bare `a` /
                // `b` column. That forces the property collector to widen both
                // operands to the full schema purely to satisfy a join key
                // (#215), and joins on a struct where a u64 would do.
                let rewritten = identity_join_key(l_expr, r_expr, &left_ctx, &right_ctx);
                let (l_expr, r_expr) = match &rewritten {
                    Some((l, r)) => (l, r),
                    None => (l_expr, r_expr),
                };
                let l_phys = left_compiler.compile(l_expr, &left_schema)?;
                let r_phys = right_compiler.compile(r_expr, &right_schema)?;
                let Some(key) = unify_join_key_types(l_phys, r_phys, &left_schema, &right_schema)
                else {
                    return Ok(crate::query::diagnostics::Rewrite::Declined(
                        crate::query::diagnostics::Decline::new("hash_join.key_types"),
                    ));
                };
                if key.needs_recheck {
                    rechecks.push(Expr::BinaryOp {
                        left: Box::new(l_expr.clone()),
                        op: uni_cypher::ast::BinaryOp::Eq,
                        right: Box::new(r_expr.clone()),
                    });
                }
                pairs.push((key.left, key.right));
            }
            pairs
        };

        // Issue #55 PR #5+#6: cross-MATCH dynamic VID-filter pushdown.
        // When the equi-pairs include exactly one anchor pair on the
        // probe-side `_vid`, and the probe-side planned subtree is a
        // fresh `GraphScanExec`, replace `HashJoinExec{build, full_scan}`
        // with `VidLookupJoinExec`. Supports INNER and LEFT outer; falls
        // through to HashJoinExec for RIGHT outer, non-Scan probes, or
        // computed (non-Column) join keys.
        // `VidLookupJoinExec` compares non-anchor pairs by exact `ScalarValue`
        // equality, which is only Cypher equality on a type that has a key
        // domain — a pair that needs re-checking needs `HashJoinExec`'s join filter.
        if matches!(join_type, JoinType::Inner | JoinType::Left)
            && cls.residual.is_none()
            && rechecks.is_empty()
        {
            let rewrite = self.try_emit_vid_lookup_join(
                &cls.equi_pairs,
                join_type,
                &left_plan,
                &right_plan,
                &left_with_filter,
                &right_with_filter,
            )?;
            if let Some(plan) = self.accept(rewrite) {
                return Ok(crate::query::diagnostics::Rewrite::Applied(plan));
            }
        }

        // A7: sideways information passing. When one side is a scan joined on
        // an indexed property, look it up by the other side's key values
        // instead of scanning it whole (`PropertyLookupJoinExec`). Same
        // exactness conditions as the vid lookup above; a cross-side residual
        // is applied above it exactly as above the hash join, and only an
        // INNER join can carry one (outer joins bailed earlier).
        let lookup = if matches!(join_type, JoinType::Inner | JoinType::Left) && rechecks.is_empty()
        {
            let rewrite = self.try_emit_property_lookup_join(
                &cls.equi_pairs,
                join_type,
                &left_plan,
                &right_plan,
                &left_with_filter,
                &right_with_filter,
            )?;
            self.accept(rewrite)
        } else {
            None
        };

        let join: Arc<dyn ExecutionPlan> = match lookup {
            Some(lookup) => lookup,
            None => {
                let filter = if rechecks.is_empty() {
                    None
                } else {
                    Some(self.build_recheck_join_filter(
                        &rechecks,
                        &left_plan,
                        &right_plan,
                        &left_with_filter,
                        &right_with_filter,
                    )?)
                };
                Arc::new(HashJoinExec::try_new(
                    left_plan,
                    right_plan,
                    on,
                    filter,
                    &join_type,
                    None,
                    PartitionMode::CollectLeft,
                    NullEquality::NullEqualsNothing,
                    false,
                )?)
            }
        };

        // Apply mixed-non-equi residual (predicates referencing both sides
        // that aren't equi-joins) as a post-join FilterExec.
        if let Some(residual) = cls.residual {
            let join_schema = join.schema();
            let crossjoin_for_ctx = LogicalPlan::CrossJoin {
                left: Box::new(left_with_filter.clone()),
                right: Box::new(right_with_filter.clone()),
            };
            let merged_ctx = self.translation_context_for_plan(&crossjoin_for_ctx);
            let session = self.session_ctx.read();
            let state = session.state();
            let compiler = self.expr_compiler(&state, Some(&merged_ctx));
            let physical_residual = compiler.compile_predicate(&residual, &join_schema)?;
            return Ok(crate::query::diagnostics::Rewrite::Applied(Arc::new(
                FilterExec::try_new(physical_residual, join)?,
            )));
        }

        Ok(crate::query::diagnostics::Rewrite::Applied(join))
    }

    /// Plans a filter holding `[NOT] EXISTS { MATCH pattern WHERE p }` as a
    /// semi- or anti-join of the filter's input with the pattern, when `p`
    /// alone ties the two together.
    ///
    /// The subquery otherwise runs once per input row, scanning the pattern's
    /// labels each time (`ExistsExecExpr`): a "no other row like this one"
    /// test over N rows is N scans of N rows. As a join the pattern is scanned
    /// once.
    ///
    /// Accepted: a top-level `AND` conjunct that is such an `EXISTS` or its
    /// `NOT`, whose body is one `MATCH` of plain nodes (no relationship, no
    /// property map, no inline `WHERE`) binding only new variables, and whose
    /// `WHERE` conjuncts each read a body variable: those reading only body
    /// variables filter the body, the rest (at least one) form the join
    /// condition. A join-condition conjunct holding a subquery, and a
    /// conjunct reading no body variable, are declined: the first needs the
    /// per-row machinery, the second would be evaluated per pair where it
    /// must decide the row once. Everything declined keeps the per-row path,
    /// so a decline (`exists_join.*`) is never an error. `None` means the
    /// filter has no `[NOT] EXISTS` conjunct and so is not a candidate.
    ///
    /// Semantics held: `EXISTS` is never NULL. A NULL join key matches
    /// nothing (`NullEqualsNothing`) and a join condition that is not `true`
    /// is no match, for both kinds; the anti-join is not null-aware.
    ///
    /// The pattern is the build side and the input the probe side
    /// (`RightSemi` / `RightAnti`), so input rows stream through in order and
    /// only the pattern's rows are held.
    ///
    /// # Errors
    ///
    /// Planning either side, or compiling the join condition, once the shape
    /// is accepted.
    fn try_plan_exists_as_join(
        &self,
        input: &LogicalPlan,
        predicate: &Expr,
        optional_variables: &HashSet<String>,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Option<crate::query::diagnostics::Rewrite<Arc<dyn ExecutionPlan>>>> {
        use crate::query::planner::WhereScope;
        use datafusion::common::NullEquality;
        use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec, PartitionMode};

        // Not a candidate at all without a `[NOT] EXISTS { … }` conjunct.
        if !split_and_conjuncts(predicate)
            .iter()
            .any(is_exists_subquery_conjunct)
        {
            return Ok(None);
        }
        if !exists_join_enabled() {
            return Ok(Some(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("exists_join.disabled"),
            )));
        }
        if !optional_variables.is_empty() {
            return Ok(Some(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("exists_join.optional_filter"),
            )));
        }
        let conjuncts = split_and_conjuncts(predicate);
        let outer_vars = collect_plan_variables(input);
        let Some((position, shape)) = conjuncts
            .iter()
            .enumerate()
            .find_map(|(i, c)| exists_join_shape(c, &outer_vars).map(|s| (i, s)))
        else {
            return Ok(Some(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("exists_join.shape"),
            )));
        };

        // The body: its pattern, filtered by the conjuncts that read it alone.
        let planner = self.graph_ctx.subquery_planner(&self.schema);
        let mut body_scope = Vec::new();
        let Ok(body) =
            planner.plan_pattern_scoped(shape.pattern, &[], &mut body_scope, &HashMap::new())
        else {
            return Ok(Some(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("exists_join.body_unplannable"),
            )));
        };
        let body = match and_combine(shape.body_only.clone()) {
            Some(own) => {
                match planner.plan_where_clause(&own, body, &body_scope, WhereScope::Mandatory) {
                    Ok(filtered) => filtered,
                    Err(_) => {
                        return Ok(Some(crate::query::diagnostics::Rewrite::Declined(
                            crate::query::diagnostics::Decline::new("exists_join.body_unplannable"),
                        )));
                    }
                }
            }
            None => body,
        };
        let body_vars = collect_plan_variables(&body);
        if !body_vars.is_disjoint(&outer_vars) {
            return Ok(Some(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("exists_join.name_clash"),
            )));
        }
        let condition = and_combine(shape.condition.clone()).expect("a join condition");

        // The body's scans read what the join condition names of them.
        let mut properties = all_properties.clone();
        let joined = LogicalPlan::Filter {
            input: Box::new(body.clone()),
            predicate: condition.clone(),
            optional_variables: HashSet::new(),
        };
        self.warn_of_tests_no_node_passes(&joined);
        let reads = crate::query::planner::collect_properties_from_plan(&joined);
        for (variable, names) in reads {
            properties.entry(variable).or_default().extend(names);
        }

        // The input, under the filter's other conjuncts.
        let rest: Vec<Expr> = conjuncts
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != position)
            .map(|(_, c)| c.clone())
            .collect();
        let (outer_logical, outer_plan) = match and_combine(rest) {
            Some(rest) => (
                LogicalPlan::Filter {
                    input: Box::new(input.clone()),
                    predicate: rest.clone(),
                    optional_variables: HashSet::new(),
                },
                self.plan_filter(input, &rest, optional_variables, all_properties)?,
            ),
            None => (input.clone(), self.plan_internal(input, all_properties)?),
        };
        let body_plan = self.plan_internal(&body, &properties)?;
        let body_schema = body_plan.schema();
        let outer_schema = outer_plan.schema();
        // The join condition is compiled over both sides' columns by name.
        if body_schema
            .fields()
            .iter()
            .any(|f| outer_schema.field_with_name(f.name()).is_ok())
        {
            return Ok(Some(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("exists_join.name_clash"),
            )));
        }

        // Hash keys from the cross-side equalities; the rest of the condition,
        // and any equality only bucketed by its key, is the join filter.
        let cls = classify_join_predicate(&condition, &body_vars, &outer_vars);
        let mut filters: Vec<Expr> = cls.left_only.clone();
        filters.extend(cls.right_only.clone());
        filters.extend(cls.residual.clone());
        let body_ctx = self.translation_context_for_plan(&body);
        let outer_ctx = self.translation_context_for_plan(&outer_logical);
        let mut on: Vec<(
            Arc<dyn datafusion::physical_plan::PhysicalExpr>,
            Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        )> = Vec::new();
        {
            let session = self.session_ctx.read();
            let state = session.state();
            let body_compiler = self.expr_compiler(&state, Some(&body_ctx));
            let outer_compiler = self.expr_compiler(&state, Some(&outer_ctx));
            for (b_expr, o_expr) in &cls.equi_pairs {
                let equality = || Expr::BinaryOp {
                    left: Box::new(b_expr.clone()),
                    op: uni_cypher::ast::BinaryOp::Eq,
                    right: Box::new(o_expr.clone()),
                };
                let rewritten = identity_join_key(b_expr, o_expr, &body_ctx, &outer_ctx);
                let (b_key, o_key) = match &rewritten {
                    Some((b, o)) => (b, o),
                    None => (b_expr, o_expr),
                };
                let compiled = body_compiler
                    .compile(b_key, &body_schema)
                    .and_then(|b| Ok((b, outer_compiler.compile(o_key, &outer_schema)?)));
                let key = compiled
                    .ok()
                    .and_then(|(b, o)| unify_join_key_types(b, o, &body_schema, &outer_schema));
                match key {
                    Some(key) => {
                        if key.needs_recheck {
                            filters.push(equality());
                        }
                        on.push((key.left, key.right));
                    }
                    // Not hashable as a key: tested per candidate pair.
                    None => filters.push(equality()),
                }
            }
        }
        let filter = if filters.is_empty() {
            None
        } else {
            Some(self.build_recheck_join_filter(
                &filters,
                &body_plan,
                &outer_plan,
                &body,
                &outer_logical,
            )?)
        };
        let join_type = if shape.anti {
            JoinType::RightAnti
        } else {
            JoinType::RightSemi
        };
        let join: Arc<dyn ExecutionPlan> = if on.is_empty() {
            Arc::new(NestedLoopJoinExec::try_new(
                body_plan, outer_plan, filter, &join_type, None,
            )?)
        } else {
            Arc::new(HashJoinExec::try_new(
                body_plan,
                outer_plan,
                on,
                filter,
                &join_type,
                None,
                PartitionMode::CollectLeft,
                NullEquality::NullEqualsNothing,
                false,
            )?)
        };
        Ok(Some(crate::query::diagnostics::Rewrite::Applied(join)))
    }

    /// Build the join filter that re-checks equi-pairs keyed by a bucket key.
    ///
    /// `_cypher_join_key` puts every pair of equal values in one bucket but may
    /// put unequal ones there too (see `unify_join_key_types`), so each
    /// candidate pair is re-tested with the original equality, compiled exactly
    /// as the cross-join fallback compiles it. A join filter rather than a
    /// post-join `FilterExec` keeps outer joins right: a candidate that fails
    /// the re-check leaves the outer row unmatched and NULL-padded instead of
    /// dropping it.
    ///
    /// # Errors
    ///
    /// Returns an error if the re-check predicate fails to compile.
    fn build_recheck_join_filter(
        &self,
        rechecks: &[Expr],
        left_plan: &Arc<dyn ExecutionPlan>,
        right_plan: &Arc<dyn ExecutionPlan>,
        left_logical: &LogicalPlan,
        right_logical: &LogicalPlan,
    ) -> Result<datafusion::physical_plan::joins::utils::JoinFilter> {
        use datafusion::common::JoinSide;
        use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};

        let left_schema = left_plan.schema();
        let right_schema = right_plan.schema();
        let fields: Vec<arrow_schema::FieldRef> = left_schema
            .fields()
            .iter()
            .chain(right_schema.fields().iter())
            .cloned()
            .collect();
        let column_indices: Vec<ColumnIndex> = (0..left_schema.fields().len())
            .map(|index| ColumnIndex {
                index,
                side: JoinSide::Left,
            })
            .chain((0..right_schema.fields().len()).map(|index| ColumnIndex {
                index,
                side: JoinSide::Right,
            }))
            .collect();
        let intermediate = Arc::new(Schema::new(fields));

        let predicate = and_combine(rechecks.to_vec()).ok_or_else(|| {
            anyhow::anyhow!("build_recheck_join_filter called without a re-check")
        })?;
        let crossjoin_for_ctx = LogicalPlan::CrossJoin {
            left: Box::new(left_logical.clone()),
            right: Box::new(right_logical.clone()),
        };
        let merged_ctx = self.translation_context_for_plan(&crossjoin_for_ctx);
        let session = self.session_ctx.read();
        let state = session.state();
        let compiler = self.expr_compiler(&state, Some(&merged_ctx));
        let expression = compiler.compile_predicate(&predicate, &intermediate)?;
        Ok(JoinFilter::new(expression, column_indices, intermediate))
    }

    /// Issue #55 PR #5+#6: detect the cross-MATCH dynamic VID-filter pushdown
    /// pattern and emit `VidLookupJoinExec` instead of `HashJoinExec`.
    /// Declines (`vid_lookup.*`) any pattern that doesn't match — the caller
    /// falls through to the standard HashJoin emission.
    ///
    /// Pattern recognised:
    ///   * One equi-pair (the *anchor*) has the probe side equal to
    ///     `Property(Variable(scan_var), "_vid")`. Its values drive the
    ///     IN-list pushdown.
    ///   * Other equi-pairs (if any) compile to `Column` references on
    ///     both sides; they're applied in-memory as post-match filters.
    ///   * The probe-side planned subtree is a top-level `GraphScanExec`.
    ///   * The anchor build column is UInt64 (a VID).
    ///   * Join is INNER or LEFT outer (RIGHT outer rejected — we can't
    ///     produce probe rows that don't match any build VID).
    fn try_emit_vid_lookup_join(
        &self,
        equi_pairs: &[(Expr, Expr)],
        join_type: JoinType,
        left_plan: &Arc<dyn ExecutionPlan>,
        right_plan: &Arc<dyn ExecutionPlan>,
        left_logical: &LogicalPlan,
        right_logical: &LogicalPlan,
    ) -> Result<crate::query::diagnostics::Rewrite<Arc<dyn ExecutionPlan>>> {
        use crate::query::df_graph::vid_lookup_join::{
            EquiPair, ProbeSide, VidJoinKind, VidLookupJoinExec,
        };
        use datafusion::physical_expr::expressions::Column;

        if equi_pairs.is_empty() {
            return Ok(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("vid_lookup.no_equi_pairs"),
            ));
        }

        // 1. Find the anchor pair: the one where the probe side is
        // `Property(Variable(_), "_vid")`. The classifier's invariant is
        // that `l_expr` references LEFT subtree variables and `r_expr`
        // references RIGHT subtree variables, so detecting `_vid` on
        // `l_expr` means the probe is on the left.
        let mut anchor_idx: Option<(usize, ProbeSide)> = None;
        for (i, (l_expr, r_expr)) in equi_pairs.iter().enumerate() {
            if expr_is_vid_property(l_expr) {
                anchor_idx = Some((i, ProbeSide::Left));
                break;
            }
            if expr_is_vid_property(r_expr) {
                anchor_idx = Some((i, ProbeSide::Right));
                break;
            }
        }
        let Some((anchor_pair_idx, probe_side)) = anchor_idx else {
            return Ok(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("vid_lookup.no_vid_anchor"),
            ));
        };

        let probe_plan = match probe_side {
            ProbeSide::Left => left_plan,
            ProbeSide::Right => right_plan,
        };
        let build_plan = match probe_side {
            ProbeSide::Left => right_plan,
            ProbeSide::Right => left_plan,
        };
        let build_logical = match probe_side {
            ProbeSide::Left => right_logical,
            ProbeSide::Right => left_logical,
        };

        // 2. Probe-side plan must be a top-level GraphScanExec, optionally
        // under an SSI `ReadSetRecordingExec`.
        //
        // That wrapper is inserted for read-write transactions with an active
        // read-set — which includes every Locy evaluation, so a recursive
        // clause walked from its derived delta (issue #301) could never use
        // this operator while the wrapper masked the scan. The rewrite now
        // looks *through* it (`vid_lookup_join::probe_scan`) but keeps it as
        // the probe child: `VidLookupJoinExec::try_new` wires the vid slot into
        // the inner scan and re-parents it under the same wrapper, so the probe
        // rows are still recorded. Discarding the wrapper is what used to make
        // peeking unsafe, and is still never done.
        //
        // (The probe runs through `execute()` like any other child (#179), so
        // the wrapper records exactly the rows the lookup returned — the read
        // set of a vid-filtered scan.)
        //
        // We also peek through the `wrap_optional` wrapper, and only that one.
        // An OPTIONAL MATCH scan is wrapped in
        // `NestedLoopJoinExec(PlaceholderRowExec, GraphScanExec, Left)` whose
        // sole purpose is to emit one all-NULL row when the scan is empty
        // (`wrap_optional`). For `VidJoinKind::Left` that wrapper is redundant:
        // this operator already null-pads every unmatched build row, which
        // covers the empty-probe case. And because the placeholder carries
        // `Schema::empty()`, the wrapper's schema equals the scan's, so
        // unwrapping does not shift any downstream column index.
        //
        // Without this, `VidJoinKind::Left` was unreachable *by construction*:
        // for LEFT the probe is necessarily the optional side, and the optional
        // side is always wrapped. It had been dead since the commit that
        // introduced it.
        let probe_plan = Self::unwrap_optional_scan(probe_plan);
        if crate::query::df_graph::vid_lookup_join::probe_scan(&probe_plan).is_none() {
            return Ok(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("vid_lookup.probe_not_scan"),
            ));
        }

        // 3. Compile every equi-pair's expressions against their respective
        // schemas, requiring each side to resolve to a Column. The anchor
        // pair additionally requires the build side to be UInt64.
        let left_schema = left_plan.schema();
        let right_schema = right_plan.schema();
        let left_ctx = self.translation_context_for_plan(left_logical);
        let right_ctx = self.translation_context_for_plan(right_logical);
        let _ = build_logical; // contexts already covered by left/right_ctx

        let session = self.session_ctx.read();
        let state = session.state();
        let left_compiler = self.expr_compiler(&state, Some(&left_ctx));
        let right_compiler = self.expr_compiler(&state, Some(&right_ctx));

        let mut compiled: Vec<EquiPair> = Vec::with_capacity(equi_pairs.len());
        for (l_expr, r_expr) in equi_pairs {
            let l_phys = left_compiler.compile(l_expr, &left_schema)?;
            let r_phys = right_compiler.compile(r_expr, &right_schema)?;
            let (Some(l_col), Some(r_col)) = (
                l_phys.downcast_ref::<Column>(),
                r_phys.downcast_ref::<Column>(),
            ) else {
                // Computed expression on either side → bail to HashJoinExec.
                return Ok(crate::query::diagnostics::Rewrite::Declined(
                    crate::query::diagnostics::Decline::new("vid_lookup.computed_key"),
                ));
            };
            compiled.push(EquiPair {
                left_col_idx: l_col.index(),
                right_col_idx: r_col.index(),
            });
        }

        // 4. Anchor build column must be UInt64.
        let anchor = compiled[anchor_pair_idx];
        let anchor_build_idx = match probe_side {
            ProbeSide::Left => anchor.right_col_idx,
            ProbeSide::Right => anchor.left_col_idx,
        };
        let build_schema = build_plan.schema();
        // A vid is a `u64`, but Cypher has no unsigned integer type, so a vid
        // stored in a user property arrives as `Int64`. Accepting only `UInt64`
        // here excluded the operator's own motivating shape
        // (`id(b) = a.linked_vid`) and left it able to fire on nothing but
        // `id(a) = id(b)` — where both keys are already vids and there is
        // nothing to look up. The conversion is range-checked at the read site.
        if !matches!(
            build_schema.field(anchor_build_idx).data_type(),
            datafusion::arrow::datatypes::DataType::UInt64
                | datafusion::arrow::datatypes::DataType::Int64
        ) {
            return Ok(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("vid_lookup.anchor_type"),
            ));
        }

        // 5. Reorder so the anchor pair is at index 0 (operator's invariant).
        if anchor_pair_idx != 0 {
            compiled.swap(0, anchor_pair_idx);
        }

        // 6. Translate join_type. This operator is build-outer: it fully
        // materializes the build side and fetches the probe *by* build VIDs, so
        // it can only null-pad unmatched BUILD rows — never unmatched probe rows
        // (those are never scanned). RIGHT outer is therefore rejected, and LEFT
        // outer is correct only when the build side IS the left (outer) side, i.e.
        // the probe is on the right. When the probe is on the left, emitting this
        // fast-path would preserve the right side instead — inverting LEFT to
        // RIGHT semantics — so bail and let the standard join handle it.
        let join_kind = match (join_type, probe_side) {
            (JoinType::Inner, _) => VidJoinKind::Inner,
            (JoinType::Left, ProbeSide::Right) => VidJoinKind::Left,
            _ => {
                return Ok(crate::query::diagnostics::Rewrite::Declined(
                    crate::query::diagnostics::Decline::new("vid_lookup.join_type"),
                ));
            }
        };

        drop(session);

        // Hand `try_new` the unwrapped probe: it re-validates that the probe
        // child is a `GraphScanExec` and wires it with the `DynamicVidFilter`
        // it will publish vids into at execute time.
        let (final_left, final_right) = match probe_side {
            ProbeSide::Left => (probe_plan.clone(), right_plan.clone()),
            ProbeSide::Right => (left_plan.clone(), probe_plan.clone()),
        };

        Ok(crate::query::diagnostics::Rewrite::Applied(Arc::new(
            VidLookupJoinExec::try_new(final_left, final_right, probe_side, compiled, join_kind)?,
        )))
    }

    /// A7: emit `PropertyLookupJoinExec` for an equi-join whose probe side is
    /// a scan keyed on an indexed property. Declines (`property_lookup.*`) any
    /// shape it does not take; the caller then emits the hash join.
    ///
    /// Conditions, each of which keeps the rewrite exact (see the module docs
    /// of `property_lookup_join`):
    ///
    /// - some equi-pair has, on one side, `v.prop` where that side plans to a
    ///   row-wise chain over a per-label `GraphScanExec` of `v`, and `prop` has
    ///   an online Hash or BTree scalar index on the scan's label;
    /// - every equi-pair compiles to a bare column on both sides of one data
    ///   type (with no re-check, the caller's guard, that is an exact native
    ///   key), and the anchor's type is a string or `Int64`;
    /// - the join is INNER, or LEFT with the probe on the right (only build
    ///   rows can be null-padded).
    ///
    /// When both sides qualify, the side whose scan carries no pushed filter
    /// is probed: a filtered scan is the anchored, smaller side.
    ///
    /// # Errors
    ///
    /// Returns an error if compiling a join key fails.
    fn try_emit_property_lookup_join(
        &self,
        equi_pairs: &[(Expr, Expr)],
        join_type: JoinType,
        left_plan: &Arc<dyn ExecutionPlan>,
        right_plan: &Arc<dyn ExecutionPlan>,
        left_logical: &LogicalPlan,
        right_logical: &LogicalPlan,
    ) -> Result<crate::query::diagnostics::Rewrite<Arc<dyn ExecutionPlan>>> {
        use crate::query::df_graph::property_lookup_join::{
            LookupKeyType, ProbeKey, PropertyLookupJoinExec, probe_scan,
        };
        use crate::query::df_graph::vid_lookup_join::{EquiPair, ProbeSide, VidJoinKind};
        use datafusion::physical_expr::expressions::Column;

        // Nothing to look up unless some side is a plain user property.
        let is_property_key = |e: &Expr| {
            matches!(e, Expr::Property(base, prop)
                if !uni_common::core::schema::is_reserved_property_name(prop) && matches!(base.as_ref(), Expr::Variable(_)))
        };
        if !equi_pairs
            .iter()
            .any(|(l, r)| is_property_key(l) || is_property_key(r))
        {
            return Ok(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("property_lookup.no_property_key"),
            ));
        }

        // Compile every pair to (left column, right column); any computed key
        // keeps the hash join. Entity equality is keyed on identity, exactly as
        // the caller keys the hash join (`identity_join_key`).
        let left_schema = left_plan.schema();
        let right_schema = right_plan.schema();
        let left_ctx = self.translation_context_for_plan(left_logical);
        let right_ctx = self.translation_context_for_plan(right_logical);
        let equi_pairs: Vec<(Expr, Expr)> = equi_pairs
            .iter()
            .map(|(l, r)| {
                identity_join_key(l, r, &left_ctx, &right_ctx)
                    .unwrap_or_else(|| (l.clone(), r.clone()))
            })
            .collect();
        let compiled: Vec<EquiPair> = {
            let session = self.session_ctx.read();
            let state = session.state();
            let left_compiler = self.expr_compiler(&state, Some(&left_ctx));
            let right_compiler = self.expr_compiler(&state, Some(&right_ctx));
            let mut compiled = Vec::with_capacity(equi_pairs.len());
            for (l_expr, r_expr) in &equi_pairs {
                let l_phys = left_compiler.compile(l_expr, &left_schema)?;
                let r_phys = right_compiler.compile(r_expr, &right_schema)?;
                let (Some(l_col), Some(r_col)) = (
                    l_phys.downcast_ref::<Column>(),
                    r_phys.downcast_ref::<Column>(),
                ) else {
                    return Ok(crate::query::diagnostics::Rewrite::Declined(
                        crate::query::diagnostics::Decline::new("property_lookup.computed_key"),
                    ));
                };
                if left_schema.field(l_col.index()).data_type()
                    != right_schema.field(r_col.index()).data_type()
                {
                    return Ok(crate::query::diagnostics::Rewrite::Declined(
                        crate::query::diagnostics::Decline::new("property_lookup.key_types"),
                    ));
                }
                compiled.push(EquiPair {
                    left_col_idx: l_col.index(),
                    right_col_idx: r_col.index(),
                });
            }
            compiled
        };

        // Candidate anchors: (pair index, probe side, probe plan, key, filtered).
        let mut candidates = Vec::new();
        for (i, (l_expr, r_expr)) in equi_pairs.iter().enumerate() {
            for (side, expr, plan) in [
                (ProbeSide::Left, l_expr, left_plan),
                (ProbeSide::Right, r_expr, right_plan),
            ] {
                let Expr::Property(base, prop) = expr else {
                    continue;
                };
                let Expr::Variable(var) = base.as_ref() else {
                    continue;
                };
                if uni_common::core::schema::is_reserved_property_name(prop) {
                    continue;
                }
                let join_kind = match (join_type, side) {
                    (JoinType::Inner, _) => VidJoinKind::Inner,
                    (JoinType::Left, ProbeSide::Right) => VidJoinKind::Left,
                    _ => continue,
                };
                // A LEFT probe is the optional side, wrapped by `wrap_optional`;
                // the operator null-pads unmatched build rows itself.
                let plan = if join_kind == VidJoinKind::Left {
                    Self::unwrap_optional_scan(plan)
                } else {
                    plan.clone()
                };
                let key_column = format!("{var}.{prop}");
                let Some(scan) = probe_scan(&plan, &key_column) else {
                    continue;
                };
                let (label, scan_var, schemaless) = scan.scan_target();
                if schemaless || scan_var != var {
                    continue;
                }
                let indexed = self
                    .schema
                    .scalar_index_for_property(label, prop)
                    .is_some_and(|cfg| {
                        matches!(
                            cfg.index_type,
                            uni_common::core::schema::ScalarIndexType::Hash
                                | uni_common::core::schema::ScalarIndexType::BTree
                        )
                    });
                if !indexed {
                    continue;
                }
                let probe_idx = compiled[i].probe_col(side);
                let probe_schema = plan.schema();
                let field = probe_schema.field(probe_idx);
                if field.name() != &key_column {
                    continue;
                }
                let Some(key_type) = LookupKeyType::of(field.data_type()) else {
                    continue;
                };
                // A pushed index filter or a residual `FilterExec` in the
                // chain marks the anchored side; a read-set wrapper does not.
                let mut filtered = scan.has_extra_lance_filter();
                let mut node = plan.clone();
                while !filtered && node.downcast_ref::<GraphScanExec>().is_none() {
                    filtered = node.downcast_ref::<FilterExec>().is_some();
                    let Some(child) = node.children().first().map(|c| Arc::clone(c)) else {
                        break;
                    };
                    node = child;
                }
                candidates.push((
                    i,
                    side,
                    plan,
                    join_kind,
                    ProbeKey::new(var, prop, key_type),
                    filtered,
                ));
            }
        }
        // Unfiltered probe first; among equals the right side, the hash join's
        // probe side.
        candidates
            .sort_by_key(|(_, side, _, _, _, filtered)| (*filtered, *side == ProbeSide::Left));
        let Some((anchor_idx, probe_side, probe_plan, join_kind, probe_key, _)) =
            candidates.into_iter().next()
        else {
            return Ok(crate::query::diagnostics::Rewrite::Declined(
                crate::query::diagnostics::Decline::new("property_lookup.no_probe_scan"),
            ));
        };

        let mut pairs = compiled;
        pairs.swap(0, anchor_idx);
        let (left, right) = match probe_side {
            ProbeSide::Left => (probe_plan, right_plan.clone()),
            ProbeSide::Right => (left_plan.clone(), probe_plan),
        };
        Ok(crate::query::diagnostics::Rewrite::Applied(Arc::new(
            PropertyLookupJoinExec::try_new(left, right, probe_side, pairs, join_kind, probe_key)?,
        )))
    }

    /// Peels the `wrap_optional` wrapper off a probe plan, if that is exactly what
    /// it is.
    ///
    /// `wrap_optional` turns an OPTIONAL MATCH scan into
    /// `NestedLoopJoinExec(PlaceholderRowExec, inner, Left)` so an empty scan still
    /// yields one all-NULL row. `VidJoinKind::Left` null-pads unmatched build rows
    /// itself, so for that operator the wrapper is redundant — and because the
    /// placeholder's schema is empty, removing it is schema-neutral.
    ///
    /// Deliberately **one level, exact match, no recursion.** It never strips
    /// the SSI `ReadSetRecordingExec` wrapper — the vid-lookup rewrite looks
    /// through that one while keeping it, so read-set capture still happens.
    /// Anything that is not precisely `NLJ(PlaceholderRowExec, _, Left)` with no
    /// filter is returned untouched.
    fn unwrap_optional_scan(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let Some(nlj) = plan.downcast_ref::<NestedLoopJoinExec>() else {
            return plan.clone();
        };
        if *nlj.join_type() != JoinType::Left || nlj.filter().is_some() {
            return plan.clone();
        }
        let children = nlj.children();
        let [left, right] = children.as_slice() else {
            return plan.clone();
        };
        if left.downcast_ref::<PlaceholderRowExec>().is_none() || !left.schema().fields().is_empty()
        {
            return plan.clone();
        }
        (*right).clone()
    }

    /// Plan a projection, passing alias map through to Sort nodes in the input chain.
    fn plan_project_with_aliases(
        &self,
        input: &LogicalPlan,
        projections: &[(Expr, Option<String>)],
        all_properties: &HashMap<String, HashSet<String>>,
        alias_map: &HashMap<String, Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Route through plan_internal_with_aliases to propagate aliases to Sort
        let input_plan = self.plan_internal_with_aliases(input, all_properties, alias_map)?;
        self.plan_project_from_input(input_plan, projections, Some(input))
    }

    /// Wrap `input_plan` so every relationship an unresolved `startNode` /
    /// `endNode` call names has its endpoints materialised as node values.
    ///
    /// A call only reaches here when `resolve_traversal_endpoints` could not
    /// rewrite it to a variable — either a projection dropped the endpoints
    /// (`WITH e AS rel`) or the relationship never came from a traversal
    /// (`relationships(path)`). In both cases the relationship value still
    /// carries `_src` / `_dst`; what it lacks is the endpoint's properties.
    ///
    /// Relationships whose column is not in the input schema are skipped —
    /// nothing can be read for them here, and the existing error is a better
    /// report than a column of nulls.
    fn hydrate_endpoints_for(
        &self,
        input_plan: Arc<dyn ExecutionPlan>,
        projections: &[(Expr, Option<String>)],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use crate::query::df_graph::endpoint_hydrate::EndpointHydrateExec;

        let mut rels: Vec<String> = Vec::new();
        for (expr, _) in projections {
            collect_endpoint_relationships(expr, &mut rels);
        }
        if rels.is_empty() {
            return Ok(input_plan);
        }

        let mut plan = input_plan;
        for rel in rels {
            let schema = plan.schema();
            if schema.index_of(&rel).is_err()
                || schema
                    .index_of(&crate::query::df_graph::endpoint_hydrate::endpoint_column(
                        &rel, true,
                    ))
                    .is_ok()
            {
                continue;
            }
            plan = Arc::new(EndpointHydrateExec::new(plan, rel, self.graph_ctx.clone()));
        }
        Ok(plan)
    }

    /// Build projection expressions from an already-planned input.
    /// Carries `var`'s flattened columns (`{var}._vid`, `{var}._labels`,
    /// `{var}.{prop}`) through a projection, named for the binding they now
    /// belong to: `{name}.*`.
    ///
    /// They used to keep the source's name, so after `WITH b AS a` there was no
    /// `a.id` (a filter on it failed to plan) and, in a swap `WITH b AS a, a AS
    /// b`, the `a.*` columns still held the old `a`'s values — a filter on
    /// `a.id` read the wrong node and returned wrong rows.
    fn carry_entity_columns(
        schema: &SchemaRef,
        var: &str,
        name: &str,
        exprs: &mut Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)>,
    ) {
        let prefix = format!("{var}.");
        for (idx, field) in schema.fields().iter().enumerate() {
            let Some(suffix) = field.name().strip_prefix(&prefix) else {
                continue;
            };
            let out = format!("{name}.{suffix}");
            if exprs.iter().any(|(_, n)| *n == out) {
                continue;
            }
            exprs.push((
                Arc::new(datafusion::physical_expr::expressions::Column::new(
                    field.name(),
                    idx,
                )),
                out,
            ));
        }
    }

    fn plan_project_from_input(
        &self,
        input_plan: Arc<dyn ExecutionPlan>,
        projections: &[(Expr, Option<String>)],
        context_plan: Option<&LogicalPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // `startNode(r)` normally never reaches the UDF — the planner rewrites
        // it to the traversal's endpoint variable. Once a projection stops
        // carrying those variables, or the relationship never came from a
        // traversal at all, the call survives and the UDF has only the
        // relationship to work with. Materialise its endpoints first.
        let input_plan = self.hydrate_endpoints_for(input_plan, projections)?;
        let schema = input_plan.schema();

        let session = self.session_ctx.read();
        let state = session.state();

        // Build translation context with variable kinds if we have a logical plan
        let mut ctx = context_plan.map(|p| self.translation_context_for_plan(p));
        if let Some(ctx) = ctx.as_mut() {
            ctx.available_columns =
                Some(schema.fields().iter().map(|f| f.name().clone()).collect());
            for name in schema.fields().iter().map(|f| f.name()) {
                if name.starts_with(ENDPOINT_COLUMN_PREFIX) {
                    ctx.node_variable_hints.push(name.clone());
                }
            }
        }
        let ctx = ctx;

        let mut exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> = Vec::new();

        for (expr, alias) in projections {
            // Handle whole-node/relationship projection: RETURN n
            // The scan layer materializes the variable as either:
            //   - A Struct column (registered labels via add_structural_projection)
            //   - A LargeBinary/CypherValue column aliased as the variable (schemaless via add_alias_projection)
            // Project that column directly, plus _vid/_labels helpers for post-processing.
            if let Expr::Variable(var_name) = expr {
                if schema.column_with_name(var_name).is_some() {
                    let (col_idx, _) = schema.column_with_name(var_name).unwrap();
                    let col_expr: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
                        datafusion::physical_expr::expressions::Column::new(var_name, col_idx),
                    );
                    let name = alias.clone().unwrap_or_else(|| var_name.clone());
                    exprs.push((col_expr, name.clone()));
                    Self::carry_entity_columns(&schema, var_name, &name, &mut exprs);
                    continue;
                }

                // No materialized column — build a struct from expanded dot-columns
                // This handles traversal targets that have b._vid, b.name, etc. but no b column
                let prefix = format!("{}.", var_name);
                let expanded_fields: Vec<(usize, String)> = schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| f.name().starts_with(&prefix))
                    .map(|(i, f)| (i, f.name().clone()))
                    .collect();

                if !expanded_fields.is_empty() {
                    use datafusion::functions::expr_fn::named_struct;
                    use datafusion::logical_expr::lit;

                    // Build named_struct args: pairs of (field_name_literal, column_ref)
                    let mut struct_args = Vec::new();
                    for (_, field_name) in &expanded_fields {
                        let prop_name = &field_name[prefix.len()..];
                        struct_args.push(lit(prop_name.to_string()));
                        struct_args.push(Self::entity_property_column(&schema, field_name));
                    }

                    let struct_expr = match ["_vid", "_eid"].iter().find(|id| {
                        expanded_fields
                            .iter()
                            .any(|(_, f)| f.strip_prefix(prefix.as_str()) == Some(**id))
                    }) {
                        Some(id) => Self::absent_entity_is_null(
                            named_struct(struct_args),
                            &format!("{prefix}{id}"),
                        ),
                        None => named_struct(struct_args),
                    };
                    let df_schema =
                        datafusion::common::DFSchema::try_from(schema.as_ref().clone())?;
                    // `state`, from the guard taken above: locking the session
                    // again here would deadlock behind a queued writer.
                    let resolved_expr = Self::resolve_udfs(&struct_expr, &state)?;

                    use datafusion::physical_planner::PhysicalPlanner;
                    let phys_planner =
                        datafusion::physical_planner::DefaultPhysicalPlanner::default();
                    let physical_struct_expr =
                        phys_planner.create_physical_expr(&resolved_expr, &df_schema, &state)?;

                    let name = alias.clone().unwrap_or_else(|| var_name.clone());
                    exprs.push((physical_struct_expr, name.clone()));
                    Self::carry_entity_columns(&schema, var_name, &name, &mut exprs);
                    continue;
                }
                // Fall through to normal expression compilation if no matching columns at all
            }

            // Handle RETURN * (wildcard) — expand to all input columns
            if matches!(expr, Expr::Wildcard) {
                for (col_idx, field) in schema.fields().iter().enumerate() {
                    let col_expr: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
                        datafusion::physical_expr::expressions::Column::new(field.name(), col_idx),
                    );
                    exprs.push((col_expr, field.name().clone()));
                }
                continue;
            }

            let compiler = self.expr_compiler(&state, ctx.as_ref());
            let mut physical_expr = compiler.compile(expr, &schema)?;

            // Stamp the `uni_raw_bytes` marker on a computed raw-bytes scalar output
            // (e.g. `coalesce(b.missing, b.data)`, `CASE ... THEN b.data ...`). Plain
            // column passthroughs already preserve their marker via `Column::return_field`,
            // and raw-bytes list literals are marked at compile time (in the expr compiler).
            if crate::query::df_graph::raw_bytes_marker::is_raw_scalar(expr, &schema)
                && !matches!(expr, Expr::Variable(_) | Expr::Property(_, _))
            {
                physical_expr = Arc::new(
                    crate::query::df_graph::raw_bytes_marker::RawBytesMarkerExpr::scalar(
                        physical_expr,
                    ),
                );
            }

            let name = alias.clone().unwrap_or_else(|| expr.column_name());
            exprs.push((physical_expr, name));
        }

        Ok(Arc::new(ProjectionExec::try_new(exprs, input_plan)?))
    }

    /// Plan a compact Locy YIELD projection — emits ONLY the listed expressions,
    /// without carrying through helper/property columns.
    ///
    /// A bare name is an exact column of the input (the Locy planner reads a
    /// node through its `._vid` column, a relationship through its `._eid`).
    /// Other expressions are compiled normally, then CAST to target type if needed.
    ///
    /// Raw `Bytes` are encoded here, so a `LargeBinary` column of a rule body
    /// always holds encoded values. A marker could not say it: the clauses of
    /// one rule can fill a column with a declared `Bytes` property and with a
    /// stored Cypher value, and the facts have the one schema the rule
    /// declares.
    fn plan_locy_project(
        &self,
        input: &LogicalPlan,
        projections: &[(Expr, Option<String>)],
        target_types: &[DataType],
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_expr::expressions::Column;

        let input_plan = self.plan_internal(input, all_properties)?;
        let schema = input_plan.schema();

        let session = self.session_ctx.read();
        let state = session.state();

        let ctx = self.translation_context_for_plan(input);

        let mut exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> = Vec::new();

        for (i, (expr, alias)) in projections.iter().enumerate() {
            let target_type = target_types.get(i);

            // A bare name is a column of the input, looked up exactly. The Locy
            // planner resolves every name through the clause's binding plan
            // before it gets here — a node to its `._vid`, a relationship to
            // its `._eid`, a referenced column to its prefixed name — so a
            // fallback that guessed (`_eid`, then `_vid`, then the bare name)
            // could only capture an unrelated column (issue #300).
            if let Expr::Variable(var_name) = expr
                && let Some((col_idx, field)) = schema.column_with_name(var_name)
            {
                let col_expr: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
                    Arc::new(Column::new(var_name, col_idx));
                // A column declared as a Cypher value (a generator output,
                // say) is encoded, so the rule's facts carry the declared
                // type.
                let col_expr = if uni_common::arrow_value::is_raw_bytes(field) {
                    encode_raw_bytes(col_expr)
                } else if target_type == Some(&DataType::LargeBinary)
                    && field.data_type() != &DataType::LargeBinary
                {
                    crate::query::df_graph::expr_compiler::to_cypher_value_expr(col_expr)
                } else {
                    col_expr
                };
                let name = alias.clone().unwrap_or_else(|| var_name.clone());
                exprs.push((col_expr, name));
                continue;
            }

            // A recursive rule's referenced-fact discriminator (#159): a hash of
            // the referenced row's columns, read by name from the derived scan.
            if let Expr::FunctionCall { name, args, .. } = expr
                && name == crate::query::df_graph::locy_row_hash::ROW_HASH_FN
            {
                let children = args
                    .iter()
                    .map(|arg| {
                        // A string literal tags the identity (the shape of a
                        // Locy row event's expression).
                        if let Expr::Literal(uni_cypher::ast::CypherLiteral::String(tag)) = arg {
                            return Ok(Arc::new(
                                datafusion::physical_expr::expressions::Literal::new(
                                    datafusion::common::ScalarValue::Utf8(Some(tag.clone())),
                                ),
                            )
                                as Arc<dyn datafusion::physical_expr::PhysicalExpr>);
                        }
                        let Expr::Variable(col) = arg else {
                            return Err(anyhow!("{name} takes column names"));
                        };
                        let (idx, _) = schema
                            .column_with_name(col)
                            .ok_or_else(|| anyhow!("{name}: no column {col}"))?;
                        Ok(Arc::new(Column::new(col, idx))
                            as Arc<dyn datafusion::physical_expr::PhysicalExpr>)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let hash = crate::query::df_graph::locy_row_hash::RowHashExpr::new(children);
                exprs.push((
                    Arc::new(hash),
                    alias.clone().unwrap_or_else(|| name.clone()),
                ));
                continue;
            }

            // Generic expression compilation (property access, literals, etc.)
            let compiler = self.expr_compiler(&state, Some(&ctx));
            let physical_expr = compile_with_encoded_bytes(&compiler, expr, &schema)?;

            // CAST if the compiled expression's output type doesn't match target.
            // Skip coercion when actual is a string type but target is numeric
            // (or vice versa) — this means `infer_expr_type` guessed wrong
            // (e.g. defaulting Property to Float64 for a string column).
            let physical_expr = if let Some(target_dt) = target_type {
                let actual_dt = physical_expr
                    .data_type(schema.as_ref())
                    .unwrap_or(DataType::LargeUtf8);
                let is_string = |dt: &DataType| matches!(dt, DataType::Utf8 | DataType::LargeUtf8);
                let is_numeric = |dt: &DataType| {
                    matches!(dt, DataType::Int64 | DataType::Float64 | DataType::UInt64)
                };
                let cross_domain = (is_string(&actual_dt) && is_numeric(target_dt))
                    || (is_numeric(&actual_dt) && is_string(target_dt));
                // A cast that would turn the computed value into something
                // else, rather than widen it: any value to its text, a
                // boolean to or from a number. The declared type is wrong,
                // and casting stored `true` as the string "true", which a
                // consumer's `flag = true` silently never matched (issue
                // #314). Refused, naming the column.
                let rewrites = actual_dt != DataType::Null
                    && actual_dt != *target_dt
                    && ((is_string(target_dt) && !is_string(&actual_dt))
                        || ((*target_dt == DataType::Boolean) != (actual_dt == DataType::Boolean)
                            && *target_dt != DataType::LargeBinary));
                if rewrites {
                    return Err(anyhow!(
                        "Locy column '{}' is declared {target_dt} but its expression `{}` \
                         computes {actual_dt}",
                        alias.as_deref().unwrap_or("?"),
                        expr.to_string_repr()
                    ));
                }
                if actual_dt != *target_dt && *target_dt == DataType::LargeBinary {
                    // A dynamically typed column: encode the value, whatever
                    // its type, instead of an Arrow cast that cannot carry a
                    // list or a map.
                    crate::query::df_graph::expr_compiler::to_cypher_value_expr(physical_expr)
                } else if actual_dt != *target_dt && !cross_domain {
                    coerce_physical_expr(physical_expr, &actual_dt, target_dt, schema.as_ref())
                } else {
                    physical_expr
                }
            } else {
                physical_expr
            };

            let name = alias.clone().unwrap_or_else(|| expr.column_name());
            exprs.push((physical_expr, name));
        }

        Ok(Arc::new(ProjectionExec::try_new(exprs, input_plan)?))
    }

    /// Plan a Locy generator condition as a [`LocyGenerateExec`].
    ///
    /// The generator is resolved here, so an unregistered name fails the plan
    /// rather than a row. Each argument is compiled like a projection and
    /// brought to the type the generator's signature declares; each output is
    /// typed as declared.
    ///
    /// [`LocyGenerateExec`]: super::df_graph::locy_generate::LocyGenerateExec
    fn plan_locy_generate(
        &self,
        input: &LogicalPlan,
        name: &str,
        args: &[Expr],
        outputs: &[String],
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let entry = crate::resolve_plugin_in_scope(Some(&self.plugin_registry), |r| {
            uni_plugin::QName::candidate_splits(name).find_map(|q| r.locy_generator(&q))
        })
        .ok_or_else(|| anyhow!("generator '{name}' is not registered"))?;
        let signature = entry.generator.signature();
        let callee =
            uni_plugin::convert::Callee::new(uni_plugin::convert::CalleeKind::Generator, name);
        uni_plugin::call::check_type_count(&callee, &signature.args, args.len())?;
        if signature.outputs.len() != outputs.len() {
            return Err(anyhow!(
                "generator '{name}' binds {} output(s), but the call names {}",
                signature.outputs.len(),
                outputs.len()
            ));
        }

        let input_plan = self.plan_internal(input, all_properties)?;
        let schema = input_plan.schema();
        let session = self.session_ctx.read();
        let state = session.state();
        let ctx = self.translation_context_for_plan(input);
        let compiler = self.expr_compiler(&state, Some(&ctx));
        let physical_args = args
            .iter()
            .enumerate()
            .map(|(arg_index, arg)| {
                // The count was checked, so every argument has a declaration.
                let declared = uni_plugin::convert::declared_arg_type(&signature.args, arg_index)
                    .unwrap_or(&uni_plugin::traits::scalar::ArgType::CypherValue);
                let expr = match declared {
                    uni_plugin::traits::scalar::ArgType::CypherValue => {
                        compile_with_encoded_bytes(&compiler, arg, &schema)?
                    }
                    _ => compiler.compile(arg, &schema)?,
                };
                let actual = expr.data_type(schema.as_ref())?;
                Ok(match declared {
                    uni_plugin::traits::scalar::ArgType::CypherValue
                        if actual != DataType::LargeBinary =>
                    {
                        crate::query::df_graph::expr_compiler::to_cypher_value_expr(expr)
                    }
                    // Converted when the batch arrives, under the
                    // plugin-boundary contract (`LocyGenerateExec`); a type
                    // that never converts is refused here.
                    uni_plugin::traits::scalar::ArgType::Primitive(dt)
                        if uni_plugin::convert::conversion(dt, &actual)
                            == uni_plugin::convert::Conversion::Refused =>
                    {
                        return Err(anyhow::Error::new(uni_plugin::convert::refusal(
                            uni_plugin::convert::inconvertible_arg_message(
                                &callee,
                                uni_plugin::convert::Slot::Arg(arg_index),
                                dt,
                                &actual,
                            ),
                        )));
                    }
                    _ => expr,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let output_fields = outputs
            .iter()
            .zip(&signature.outputs)
            .map(|(output, declared)| {
                let dt = match declared {
                    uni_plugin::traits::scalar::ArgType::Primitive(dt) => {
                        uni_plugin::convert::engine_type(dt)
                    }
                    uni_plugin::traits::scalar::ArgType::CypherValue => DataType::LargeBinary,
                    other => {
                        return Err(anyhow!(
                            "generator '{name}' output '{output}' has unsupported type {other:?}"
                        ));
                    }
                };
                Ok(arrow_schema::Field::new(output, dt, true))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(
            super::df_graph::locy_generate::LocyGenerateExec::new(
                input_plan,
                name.to_string(),
                Arc::clone(&entry.generator),
                physical_args,
                output_fields,
            ),
        ))
    }

    /// Plan an aggregation.
    fn plan_aggregate(
        &self,
        input: &LogicalPlan,
        group_by: &[Expr],
        aggregates: &[Expr],
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_plan = self.plan_internal(input, all_properties)?;
        let schema = input_plan.schema();

        let session = self.session_ctx.read();
        let state = session.state();

        // Build translation context with variable kinds from the input plan
        let ctx = self.translation_context_for_plan(input);

        // Translate group by expressions
        use crate::query::df_graph::expr_compiler::CypherPhysicalExprCompiler;
        let mut groups = EquivalenceGroups::default();
        for expr in group_by {
            let name = expr.column_name();
            let expr = crate::query::df_graph::raw_bytes_marker::encoded_input(expr, &schema);
            let expr = expr.as_ref();

            // Entity variables (Node/Edge) from traversals may not have a direct
            // column — only expanded property columns like "other._vid",
            // "other.name", etc. Skip them here; the property expansion loop
            // below adds those columns to the group-by instead.
            if let Expr::Variable(var_name) = expr
                && schema.column_with_name(var_name).is_none()
            {
                let prefix = format!("{}.", var_name);
                let has_expanded = schema
                    .fields()
                    .iter()
                    .any(|f| f.name().starts_with(&prefix));
                if has_expanded {
                    continue;
                }
            }

            let physical_expr = if CypherPhysicalExprCompiler::contains_custom_expr(expr) {
                // Custom expressions (quantifiers, list comprehensions, reduce, etc.)
                // cannot be translated via cypher_expr_to_df; compile them directly.
                let compiler = self.expr_compiler(&state, Some(&ctx));
                compiler.compile(expr, &schema)?
            } else {
                let df_schema_ref =
                    datafusion::common::DFSchema::try_from(schema.as_ref().clone())?;
                let df_expr = cypher_expr_to_df(expr, Some(&ctx))?;
                let df_expr = Self::resolve_udfs(&df_expr, &state)?;
                let df_expr = crate::query::df_expr::apply_type_coercion(&df_expr, &df_schema_ref)?;
                let df_expr = Self::resolve_udfs(&df_expr, &state)?;

                // Convert logical expression to physical
                create_physical_expr(&df_expr, &df_schema_ref, state.execution_props())?
            };
            groups.push(physical_expr, name, &schema)?;
        }

        // For entity variables (Node/Edge) in group_by, also carry their
        // property columns, so that they survive the aggregation for downstream
        // property access (e.g. RETURN a.name after WITH a, min(...) AS m). An
        // entity is its id: the other columns are read from the group's first
        // row. As keys they split an entity whose rows were read with different
        // properties, or before and after an update.
        for expr in group_by {
            if let Expr::Variable(var_name) = expr
                && matches!(
                    ctx.variable_kinds.get(var_name),
                    Some(VariableKind::Node) | Some(VariableKind::Edge)
                )
            {
                let prefix = format!("{}.", var_name);
                let walked = format!("{prefix}{COL_FWD}");
                let ids = [format!("{prefix}_vid"), format!("{prefix}_eid")];
                let has_id = ids.iter().any(|id| schema.index_of(id).is_ok());
                for (idx, field) in schema.fields().iter().enumerate() {
                    // Which way the row walked an undirected relationship is
                    // not the relationship's: `MATCH ()-[r]-() WITH r,
                    // count(*)` made two groups of each.
                    if field.name().starts_with(&prefix) && *field.name() != walked {
                        let prop_col: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
                            datafusion::physical_expr::expressions::Column::new(field.name(), idx),
                        );
                        let name = field.name().clone();
                        if has_id && !ids.contains(&name) {
                            groups.push_dependent(prop_col, name, &schema)?;
                        } else {
                            groups.push(prop_col, name, &schema)?;
                        }
                    }
                }
            }
        }

        let physical_group_by = PhysicalGroupBy::new_single(std::mem::take(&mut groups.keys));

        // Pre-compute pattern comprehensions in aggregate arguments
        let (input_plan, schema, rewritten_aggregates) =
            self.precompute_custom_aggregate_args(input_plan, &schema, aggregates, &state, &ctx)?;

        // Translate aggregates and their associated filter expressions
        // (e.g. collect() uses a filter to exclude null values per Cypher spec)
        let (mut aggr_exprs, mut filter_exprs): (Vec<_>, Vec<_>) = self
            .translate_aggregates(&rewritten_aggregates, &schema, &state, &ctx)?
            .into_iter()
            .unzip();
        let num_aggregates = aggr_exprs.len();
        // First-seen values go after the user's aggregates; the projection
        // below puts each in its column's place.
        filter_exprs.resize(num_aggregates + groups.first_seen.len(), None);
        aggr_exprs.append(&mut groups.first_seen);

        // Counted after the entity columns were added, not by `group_by`.
        let num_group_by = physical_group_by.expr().len();
        let agg_exec = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            physical_group_by,
            aggr_exprs,
            filter_exprs,
            input_plan,
            schema,
        )?);

        // DataFusion's AggregateExec auto-generates column names from physical
        // expressions (e.g. `count(Int32(1))`), but the logical plan's projection
        // expects `Expr::column_name`. Add a renaming projection to bridge this.
        let agg_schema = agg_exec.schema();
        let mut proj_exprs = groups.outputs(&agg_schema, num_group_by + num_aggregates);
        for (aggregate, i) in aggregates.iter().zip(num_group_by..) {
            let field = agg_schema.field(i);
            let mut col_expr: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
                datafusion::physical_expr::expressions::Column::new(field.name(), i),
            );
            if is_sum_aggregate(aggregate) {
                col_expr = sum_of_nothing_is_zero(col_expr, field.data_type())?;
            }
            proj_exprs.push((col_expr, aggregate.column_name()));
        }

        Ok(Arc::new(ProjectionExec::try_new(proj_exprs, agg_exec)?))
    }

    /// Translate Cypher aggregate expressions to DataFusion.
    fn translate_aggregates(
        &self,
        aggregates: &[Expr],
        schema: &SchemaRef,
        state: &SessionState,
        ctx: &TranslationContext,
    ) -> Result<Vec<PhysicalAggregate>> {
        use datafusion::functions_aggregate::expr_fn::{
            avg, count, max, min, stddev, stddev_pop, sum, var_pop, var_sample,
        };

        let mut result: Vec<PhysicalAggregate> = Vec::new();

        for agg_expr in aggregates {
            let Expr::FunctionCall {
                name,
                args,
                distinct,
                ..
            } = agg_expr
            else {
                return Err(anyhow!("Expected aggregate function, got: {:?}", agg_expr));
            };

            let name_lower = name.to_lowercase();
            let args: Vec<Expr> = args
                .iter()
                .map(|arg| {
                    crate::query::df_graph::raw_bytes_marker::encoded_input(arg, schema)
                        .into_owned()
                })
                .collect();

            // Helper to get required first argument
            let get_arg = || -> Result<DfExpr> {
                if args.is_empty() {
                    return Err(anyhow!("{}() requires an argument", name_lower));
                }
                cypher_expr_to_df(&args[0], Some(ctx))
            };

            let df_agg = match name_lower.as_str() {
                "count" if args.is_empty() => count(datafusion::logical_expr::lit(1)),
                "count" => {
                    // count(*) counts every row (including the all-null padding row
                    // an unmatched OPTIONAL MATCH produces), so it maps to
                    // count(lit(1)). count(variable), by contrast, is count over an
                    // expression and must EXCLUDE nulls per Cypher semantics — so it
                    // counts the entity's identity column (_vid/_eid), which is
                    // non-null for matched rows and null for the OPTIONAL pad, letting
                    // DataFusion's COUNT drop those rows. count(lit(1)) here would
                    // over-count by one per unmatched group. The later `.distinct()`
                    // pass turns this into COUNT(DISTINCT identity) when requested;
                    // dedup by identity (not the full materialized struct) also avoids
                    // reading every property column (issue #134 family). Scalar-bound
                    // variables (not Node/Edge) count their own column, which likewise
                    // excludes nulls.
                    if matches!(args.first(), Some(uni_cypher::ast::Expr::Wildcard)) {
                        count(datafusion::logical_expr::lit(1))
                    } else if let Some(uni_cypher::ast::Expr::Variable(var)) = args.first() {
                        let id_col = match ctx.variable_kinds.get(var) {
                            Some(VariableKind::Node) => Some("_vid"),
                            Some(VariableKind::Edge) => Some("_eid"),
                            _ => None,
                        };
                        match id_col {
                            Some(suffix) => count(DfExpr::Column(
                                datafusion::common::Column::from_name(format!("{var}.{suffix}")),
                            )),
                            None => count(get_arg()?),
                        }
                    } else {
                        count(get_arg()?)
                    }
                }
                // DataFusion's own `sum` only for a float column, its own
                // `avg` for any numeric one; anything else (an integer, an
                // encoded value, a string, a duration, any expression) folds
                // by Cypher's rules, which take numbers or durations and
                // reject the rest. A string column used to be cast to Int64,
                // so `sum` over '12' answered 12. An integer column went to
                // DataFusion's `sum`, which wraps: `i64::MAX + 1` summed to
                // `i64::MIN`. Cypher's stays an exact integer and
                // continues as a float past the 64-bit range.
                "sum" => {
                    let arg = get_arg()?;
                    match Self::numeric_column_type(&arg, schema) {
                        Some(true) => sum(DfExpr::Cast(datafusion::logical_expr::Cast::new(
                            Box::new(arg),
                            datafusion::arrow::datatypes::DataType::Float64,
                        ))),
                        Some(false) => Arc::new(crate::query::df_udfs::create_cypher_sum_udaf())
                            .call(vec![Self::widen_narrow_integer(arg, schema)]),
                        None => Arc::new(crate::query::df_udfs::create_cypher_sum_udaf())
                            .call(vec![arg]),
                    }
                }
                "avg" => {
                    let arg = get_arg()?;
                    match Self::numeric_column_type(&arg, schema) {
                        Some(_) => avg(DfExpr::Cast(datafusion::logical_expr::Cast::new(
                            Box::new(arg),
                            datafusion::arrow::datatypes::DataType::Float64,
                        ))),
                        None => Arc::new(crate::query::df_udfs::create_cypher_avg_udaf())
                            .call(vec![arg]),
                    }
                }
                // Numerically-stable standard-deviation / variance aggregates
                // (`stDev`/`stDevP` spelling; openCypher `stdev`/`stdevp`).
                // DataFusion's implementations use Welford's online algorithm,
                // so they avoid the catastrophic cancellation of the
                // `sqrt(avg(x*x) - avg(x)^2)` identity for large means. Inputs
                // are coerced to Float64 the same way `avg` is, so a raw
                // schemaless (LargeBinary) numeric property works directly.
                "stdev" | "stddev" => {
                    let arg = get_arg()?;
                    stddev(Self::coerce_numeric_for_stat(arg, schema))
                }
                "stdevp" | "stddevp" => {
                    let arg = get_arg()?;
                    stddev_pop(Self::coerce_numeric_for_stat(arg, schema))
                }
                "variance" => {
                    let arg = get_arg()?;
                    var_sample(Self::coerce_numeric_for_stat(arg, schema))
                }
                "variancep" => {
                    let arg = get_arg()?;
                    var_pop(Self::coerce_numeric_for_stat(arg, schema))
                }
                "min" => {
                    let arg = get_arg()?;
                    if Self::extreme_needs_values(&arg, schema) {
                        let udaf = Arc::new(crate::query::df_udfs::create_cypher_min_udaf());
                        udaf.call(vec![arg])
                    } else {
                        min(arg)
                    }
                }
                "max" => {
                    let arg = get_arg()?;
                    if Self::extreme_needs_values(&arg, schema) {
                        let udaf = Arc::new(crate::query::df_udfs::create_cypher_max_udaf());
                        udaf.call(vec![arg])
                    } else {
                        max(arg)
                    }
                }
                "percentiledisc" => {
                    if args.len() != 2 {
                        return Err(anyhow!("percentileDisc() requires exactly 2 arguments"));
                    }
                    let expr_arg = cypher_expr_to_df(&args[0], Some(ctx))?;
                    let pct_arg = cypher_expr_to_df(&args[1], Some(ctx))?;
                    // The input goes in uncast: the aggregate reads exact
                    // numbers and rejects anything else itself.
                    let udaf =
                        Arc::new(crate::query::df_udfs::create_cypher_percentile_disc_udaf());
                    udaf.call(vec![expr_arg, pct_arg])
                }
                "percentilecont" => {
                    if args.len() != 2 {
                        return Err(anyhow!("percentileCont() requires exactly 2 arguments"));
                    }
                    let expr_arg = cypher_expr_to_df(&args[0], Some(ctx))?;
                    let pct_arg = cypher_expr_to_df(&args[1], Some(ctx))?;
                    // The input goes in uncast: the aggregate reads exact
                    // numbers and rejects anything else itself.
                    let udaf =
                        Arc::new(crate::query::df_udfs::create_cypher_percentile_cont_udaf());
                    udaf.call(vec![expr_arg, pct_arg])
                }
                "collect" => {
                    // Use custom Cypher collect UDAF that filters nulls and returns
                    // empty list (not null) when all inputs are null.
                    //
                    // The query's interning scope goes with it: a large enough
                    // list then travels as a handle, so the operators above copy
                    // 9 bytes per row instead of the whole list.
                    let arg = get_arg()?;
                    crate::query::df_udfs::create_cypher_collect_expr(
                        arg,
                        *distinct,
                        Some(Arc::clone(self.graph_ctx.handle_scope())),
                    )
                }
                "btic_min" => {
                    let arg = get_arg()?;
                    let udaf = Arc::new(crate::query::df_udfs::create_btic_min_udaf());
                    udaf.call(vec![arg])
                }
                "btic_max" => {
                    let arg = get_arg()?;
                    let udaf = Arc::new(crate::query::df_udfs::create_btic_max_udaf());
                    udaf.call(vec![arg])
                }
                "btic_span_agg" => {
                    let arg = get_arg()?;
                    let udaf = Arc::new(crate::query::df_udfs::create_btic_span_agg_udaf());
                    udaf.call(vec![arg])
                }
                "btic_count_at" => {
                    if args.len() != 2 {
                        return Err(anyhow!("btic_count_at() requires exactly 2 arguments"));
                    }
                    let btic_arg = cypher_expr_to_df(&args[0], Some(ctx))?;
                    let point_arg = cypher_expr_to_df(&args[1], Some(ctx))?;
                    let udaf = Arc::new(crate::query::df_udfs::create_btic_count_at_udaf());
                    udaf.call(vec![btic_arg, point_arg])
                }
                _ => {
                    // Fall through to plugin-registry lookup. User
                    // aggregates registered via
                    // `PluginRegistrar::aggregate_fn` (M9
                    // `uni.plugin.declareAggregate` is the primary
                    // user) dispatch through the
                    // `PluginAggregateUdaf` adapter.
                    // Resolve the dotted name against the registry trying every
                    // namespace/local split (first-dot → last-dot), so plugin
                    // ids that themselves contain dots (e.g. `ai.example`)
                    // resolve as well as single-segment ids. See
                    // `QName::candidate_splits`.
                    // Resolved as every plugin surface is
                    // (`resolve_plugin_in_scope`): the session-local registry
                    // first — session-scoped aggregates (e.g. registered via
                    // `session.finalize_plugin`) live only there — then the
                    // instance registry. The matched registry is threaded into
                    // `PluginAggregateUdaf` because its accumulator re-fetches
                    // the plugin fn from that registry at execution time (not
                    // from the task-local scope).
                    let resolved = crate::query::df_udfs_plugin::find_plugin_aggregate(
                        Some(&self.plugin_registry),
                        name,
                    );
                    if let Some((qname, entry, registry)) = resolved {
                        let arg_exprs: Vec<DfExpr> = args
                            .iter()
                            .map(|a| cypher_expr_to_df(a, Some(ctx)))
                            .collect::<Result<Vec<_>>>()?;
                        let adapter = crate::query::df_udaf_plugin::PluginAggregateUdaf::new(
                            qname,
                            registry,
                            entry.signature.clone(),
                        );
                        // A zero-argument aggregate gets a row marker, so its
                        // accumulator sees each batch's row count.
                        let arg_exprs = adapter
                            .call_args(arg_exprs)
                            .map_err(|e| crate::typed_error::anyhow_with(e.to_string(), e))?;
                        let udaf = Arc::new(datafusion::logical_expr::AggregateUDF::from(adapter));
                        udaf.call(arg_exprs)
                    } else {
                        return Err(anyhow!("Unsupported aggregate function: {}", name));
                    }
                }
            };

            // Apply DISTINCT (collect handles its own). DataFusion leaves
            // DISTINCT to the aggregate's accumulator: its own count / sum /
            // avg / min / max honour the flag, any other aggregate (Cypher's
            // `sum` over a dynamically typed column, percentiles, plugin
            // aggregates) would silently fold every row, so it is wrapped to
            // fold the distinct argument tuples instead.
            let df_agg = match df_agg {
                _ if !*distinct || name_lower == "collect" => df_agg,
                DfExpr::AggregateFunction(agg)
                    if !matches!(agg.func.name(), "count" | "sum" | "avg" | "min" | "max") =>
                {
                    let wrapped = crate::query::df_udfs::distinct_udaf(agg.func.as_ref().clone());
                    DfExpr::AggregateFunction(datafusion::logical_expr::expr::AggregateFunction {
                        func: Arc::new(wrapped),
                        params: agg.params,
                    })
                }
                df_agg => {
                    use datafusion::prelude::ExprFunctionExt;
                    df_agg
                        .distinct()
                        .build()
                        .map_err(|e| crate::typed_error::anyhow_with(format!("{}", e), e))?
                }
            };

            // Resolve UDFs and apply type coercion inside aggregate arguments
            let df_schema = datafusion::common::DFSchema::try_from(schema.as_ref().clone())?;
            let df_agg = Self::resolve_udfs(&df_agg, state)?;
            let df_agg = crate::query::df_expr::apply_type_coercion(&df_agg, &df_schema)?;
            let df_agg = Self::resolve_udfs(&df_agg, state)?;

            // Convert to physical aggregate
            let agg_and_filter = self.create_physical_aggregate(&df_agg, schema, state)?;
            result.push(agg_and_filter);
        }

        Ok(result)
    }

    /// Pre-compute pattern comprehensions in aggregate arguments.
    ///
    /// Scans aggregate expressions for pattern comprehensions, compiles them as
    /// physical expressions, adds them as projected columns, and rewrites the
    /// aggregate expressions to reference the pre-computed columns.
    fn precompute_custom_aggregate_args(
        &self,
        input_plan: Arc<dyn ExecutionPlan>,
        schema: &SchemaRef,
        aggregates: &[Expr],
        state: &SessionState,
        ctx: &TranslationContext,
    ) -> Result<(Arc<dyn ExecutionPlan>, SchemaRef, Vec<Expr>)> {
        use crate::query::df_graph::expr_compiler::CypherPhysicalExprCompiler;

        let mut needs_projection = false;
        let mut proj_exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> =
            Vec::new();
        let mut rewritten_aggregates = Vec::new();
        let mut col_counter = 0;

        // First pass: copy all existing columns
        for (i, field) in schema.fields().iter().enumerate() {
            let col_expr: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
                datafusion::physical_expr::expressions::Column::new(field.name(), i),
            );
            proj_exprs.push((col_expr, field.name().clone()));
        }

        // Second pass: scan aggregates for custom expressions in arguments
        for agg_expr in aggregates {
            let Expr::FunctionCall {
                name,
                args,
                distinct,
                window_spec,
            } = agg_expr
            else {
                rewritten_aggregates.push(agg_expr.clone());
                continue;
            };

            let mut rewritten_args = Vec::new();
            let mut agg_needs_rewrite = false;

            for arg in args {
                if CypherPhysicalExprCompiler::contains_custom_expr(arg) {
                    // Compile the custom expression
                    let compiler = self.expr_compiler(state, Some(ctx));
                    let physical_expr = compiler.compile(arg, schema)?;

                    // Add it as a projected column
                    let col_name = format!("__pc_{}", col_counter);
                    col_counter += 1;
                    proj_exprs.push((physical_expr, col_name.clone()));

                    // Rewrite aggregate to reference the column
                    rewritten_args.push(Expr::Variable(col_name));
                    agg_needs_rewrite = true;
                    needs_projection = true;
                } else {
                    rewritten_args.push(arg.clone());
                }
            }

            if agg_needs_rewrite {
                rewritten_aggregates.push(Expr::FunctionCall {
                    name: name.clone(),
                    args: rewritten_args,
                    distinct: *distinct,
                    window_spec: window_spec.clone(),
                });
            } else {
                rewritten_aggregates.push(agg_expr.clone());
            }
        }

        if needs_projection {
            let projection_exec = Arc::new(
                datafusion::physical_plan::projection::ProjectionExec::try_new(
                    proj_exprs, input_plan,
                )?,
            );
            let new_schema = projection_exec.schema();
            Ok((projection_exec, new_schema, rewritten_aggregates))
        } else {
            Ok((input_plan, schema.clone(), aggregates.to_vec()))
        }
    }

    /// Plan a sort operation.
    ///
    /// The `alias_map` provides a mapping from alias names to underlying expressions.
    /// This is needed because ORDER BY expressions may reference aliases defined in
    /// a parent Project node (e.g., `ORDER BY friend_count` where `friend_count`
    /// is an alias for `COUNT(r)`).
    fn plan_sort(
        &self,
        input: &LogicalPlan,
        order_by: &[SortItem],
        all_properties: &HashMap<String, HashSet<String>>,
        alias_map: &HashMap<String, Expr>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_plan = self.plan_internal(input, all_properties)?;
        let schema = input_plan.schema();

        let session = self.session_ctx.read();

        // Build translation context with variable kinds from the input plan
        let ctx = self.translation_context_for_plan(input);

        // Build DFSchema once for type coercion and physical expression conversion
        let df_schema = datafusion::common::DFSchema::try_from(schema.as_ref().clone())?;

        // Translate sort expressions to DataFusion's SortExpr (a.k.a. Sort struct)
        // SortItem has `ascending: bool`, so use it directly
        // Default nulls_first to false for ASC, true for DESC
        use crate::query::df_graph::expr_compiler::CypherPhysicalExprCompiler;

        let mut df_sort_exprs = Vec::new();
        let mut custom_physical_overrides: Vec<(
            usize,
            Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        )> = Vec::new();
        for item in order_by {
            let mut sort_expr = item.expr.clone();

            // If the sort expression is a variable that matches an alias,
            // replace it with the underlying expression
            if let Expr::Variable(ref name) = sort_expr {
                // Check if this name exists in the input schema
                let col_name = name.as_str();
                let exists_in_schema = schema.fields().iter().any(|f| f.name() == col_name);

                if !exists_in_schema && let Some(aliased_expr) = alias_map.get(col_name) {
                    sort_expr = aliased_expr.clone();
                }
            }

            let asc = item.ascending;
            let nulls_first = !asc; // Standard SQL behavior: nulls last for ASC, first for DESC

            // Custom expressions (similar_to, comprehensions, etc.) cannot be
            // translated via cypher_expr_to_df. Compile with the custom compiler
            // and save as an override for the physical sort expression.
            if CypherPhysicalExprCompiler::contains_custom_expr(&sort_expr) {
                let sort_state = session.state();
                let compiler = self.expr_compiler(&sort_state, Some(&ctx));
                let inner_physical = compiler.compile(&sort_expr, &schema)?;

                // Use a dummy column reference for the logical sort expression
                // (we'll replace the physical expression below).
                let first_col = schema
                    .fields()
                    .first()
                    .map(|f| f.name().clone())
                    .unwrap_or_else(|| "_dummy_".to_string());
                let dummy_expr = DfExpr::Column(datafusion::common::Column::from_name(&first_col));
                let sort_key_udf = crate::query::df_udfs::create_cypher_sort_key_udf();
                let sort_key_expr = sort_key_udf.call(vec![dummy_expr]);
                custom_physical_overrides.push((df_sort_exprs.len(), inner_physical));
                df_sort_exprs.push(DfSortExpr::new(sort_key_expr, asc, nulls_first));
                continue;
            }

            let df_expr = cypher_expr_to_df(&sort_expr, Some(&ctx))?;
            let df_expr = Self::resolve_udfs(&df_expr, &session.state())?;
            let df_expr = crate::query::df_expr::apply_type_coercion(&df_expr, &df_schema)?;
            // Resolve UDFs again: apply_type_coercion may create new dummy UDF
            // placeholders (e.g. _cv_to_bool, _cypher_add) that need resolution.
            let df_expr = Self::resolve_udfs(&df_expr, &session.state())?;

            // Single order-preserving sort key: _cypher_sort_key(expr) -> LargeBinary
            // The UDF handles all Cypher ordering semantics (cross-type ranks,
            // within-type comparisons, temporal normalization, NaN/null placement)
            // so memcmp of the resulting bytes gives correct Cypher ORDER BY.
            let sort_key_udf = crate::query::df_udfs::create_cypher_sort_key_udf();
            let sort_key_expr = sort_key_udf.call(vec![df_expr]);
            df_sort_exprs.push(DfSortExpr::new(sort_key_expr, asc, nulls_first));
        }

        let mut physical_sort_exprs = create_physical_sort_exprs(
            &df_sort_exprs,
            &df_schema,
            session.state().execution_props(),
        )?;

        // Replace the inner expression for custom sort expressions.
        // The _cypher_sort_key UDF wrapper is already in place; we just need
        // to swap the dummy column reference with the actual custom physical expr.
        for (idx, custom_inner) in custom_physical_overrides {
            if idx < physical_sort_exprs.len() {
                let phys = &physical_sort_exprs[idx];
                // The physical sort expression wraps _cypher_sort_key(dummy_col).
                // We need to replace the inner arg with our custom expression.
                // ScalarFunctionExpr wraps the UDF; rebuild it with the correct child.
                let sort_key_udf = Arc::new(crate::query::df_udfs::create_cypher_sort_key_udf());
                let config_options = Arc::new(datafusion::config::ConfigOptions::default());
                let udf_name = sort_key_udf.name().to_string();
                let new_sort_key = datafusion::physical_expr::ScalarFunctionExpr::new(
                    &udf_name,
                    sort_key_udf,
                    vec![custom_inner],
                    Arc::new(arrow_schema::Field::new(
                        "_cypher_sort_key",
                        DataType::LargeBinary,
                        true,
                    )),
                    config_options,
                );
                physical_sort_exprs[idx] = datafusion::physical_expr::PhysicalSortExpr {
                    expr: Arc::new(new_sort_key),
                    options: phys.options,
                };
            }
        }

        // Convert Vec<PhysicalSortExpr> to LexOrdering
        // LexOrdering::new returns None for empty vector, so handle that case
        let lex_ordering = datafusion::physical_expr::LexOrdering::new(physical_sort_exprs)
            .ok_or_else(|| anyhow!("ORDER BY must have at least one sort expression"))?;

        Ok(Arc::new(SortExec::new(lex_ordering, input_plan)))
    }

    /// Resolve a `Limit`'s counts for this execution.
    ///
    /// A count is a [`CountExpr::Param`] in a statement planned before its
    /// parameters existed (`prepare`), and wherever it calls `rand()`. Such a
    /// plan also left any KNN below the limit unsized, so it is sized here, by
    /// the planner's own rule, now that the counts are known.
    ///
    /// [`CountExpr::Param`]: crate::query::planner::CountExpr::Param
    fn resolve_limit_counts<'p>(
        &self,
        input: &'p LogicalPlan,
        skip: Option<&crate::query::planner::CountExpr>,
        fetch: Option<&crate::query::planner::CountExpr>,
    ) -> Result<(
        std::borrow::Cow<'p, LogicalPlan>,
        Option<usize>,
        Option<usize>,
    )> {
        use crate::query::planner::{QueryPlanner, resolve_count};
        let deferred = skip.is_some_and(|c| c.as_const().is_none())
            || fetch.is_some_and(|c| c.as_const().is_none());
        let skip = resolve_count(skip, "SKIP", &self.params)?;
        let fetch = resolve_count(fetch, "LIMIT", &self.params)?;
        let input = if deferred {
            std::borrow::Cow::Owned(QueryPlanner::size_knn_from_limit(
                input.clone(),
                skip,
                fetch,
            ))
        } else {
            std::borrow::Cow::Borrowed(input)
        };
        Ok((input, skip, fetch))
    }

    fn plan_limit(
        &self,
        input: &LogicalPlan,
        skip: Option<&crate::query::planner::CountExpr>,
        fetch: Option<&crate::query::planner::CountExpr>,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (input, skip, fetch) = self.resolve_limit_counts(input, skip, fetch)?;
        let input_plan = self.plan_internal(&input, all_properties)?;
        Ok(Self::limit_exec(input_plan, skip, fetch))
    }

    /// The limit operator for resolved counts.
    ///
    /// The fetch is pushed into the sort or scan beneath it afterwards, by
    /// [`crate::query::df_graph::fetch_pushdown`], over the finished plan: a
    /// push done here, while planning the limit, missed `SKIP` (#361) and the
    /// alias-propagating copy of this function.
    ///
    /// `TopK` cannot spill, which was measured as the standing risk of the
    /// push when it landed (#213): a large `k` over a large input — 400 000
    /// rows out of 3M at 512 MB — passed and at the same speed, and LDBC IC2
    /// and IC9 completed with the fetch set at a 1 GiB budget and at 256 MB.
    fn limit_exec(
        input_plan: Arc<dyn ExecutionPlan>,
        skip: Option<usize>,
        fetch: Option<usize>,
    ) -> Arc<dyn ExecutionPlan> {
        use datafusion::physical_plan::limit::GlobalLimitExec;
        match (skip.filter(|&s| s > 0), fetch) {
            // `LocalLimitExec` does not take an offset.
            (Some(offset), fetch) => Arc::new(GlobalLimitExec::new(input_plan, offset, fetch)),
            (None, Some(limit)) => Arc::new(LocalLimitExec::new(input_plan, limit)),
            (None, None) => input_plan,
        }
    }

    /// Project `plan` down to `cols`, in that order.
    ///
    /// Returns the plan untouched when any name is missing from its schema —
    /// a naming mismatch is a separate defect, and silently dropping a column
    /// here would turn it into a wrong answer. The caller's schema check then
    /// reports it.
    fn narrow_to_columns(
        plan: Arc<dyn ExecutionPlan>,
        cols: &[String],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = plan.schema();
        let mut exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> =
            Vec::with_capacity(cols.len());
        for name in cols {
            let Ok(idx) = schema.index_of(name) else {
                return Ok(plan);
            };
            exprs.push((
                Arc::new(datafusion::physical_plan::expressions::Column::new(
                    name, idx,
                )),
                name.clone(),
            ));
        }
        if exprs.len() == schema.fields().len()
            && exprs
                .iter()
                .enumerate()
                .all(|(i, (_, name))| schema.field(i).name() == name)
        {
            // Already exactly these columns in this order.
            return Ok(plan);
        }
        Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?))
    }

    /// Encode a column as CypherValue `LargeBinary`.
    ///
    /// The same conversion `coerce_branch_to` applies for `CASE`; reused here
    /// so the two paths agree on what a mixed pair of entities becomes.
    fn encode_column_as_cypher_value(
        expr: Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        name: &str,
    ) -> Arc<dyn datafusion::physical_expr::PhysicalExpr> {
        let udf = Arc::new(crate::query::df_udfs::create_cypher_scalar_to_cv_udf());
        Arc::new(datafusion::physical_expr::ScalarFunctionExpr::new(
            "_cypher_scalar_to_cv",
            udf,
            vec![expr],
            Arc::new(arrow_schema::Field::new(name, DataType::LargeBinary, true)),
            Arc::new(datafusion::config::ConfigOptions::default()),
        ))
    }

    /// Reconcile per-position type differences between two union branches.
    ///
    /// Two branches can return the same *Cypher* type as different *Arrow*
    /// types. `MATCH (p:P) RETURN p UNION ALL MATCH (q:Q) RETURN q` is valid
    /// openCypher, but `P` and `Q` have different properties, so their node
    /// structs differ by construction and no amount of consistency work
    /// between the scan and traversal paths can make them identical.
    ///
    /// `find_common_result_type` already answers this for `CASE`: entities
    /// coerce to the CypherValue `LargeBinary` encoding, which represents any
    /// entity. This applies the same rule to union branches, so both clauses
    /// agree on what a mixed pair becomes rather than one working and the
    /// other reporting a planner bug.
    ///
    /// The same holds for any other pair of differing types. Cypher columns
    /// are dynamically typed, so `RETURN 1 AS x UNION RETURN 'a' AS x` is
    /// valid; and a property column is typed only by its own label's
    /// declaration, so `s.v` on a schemaless label (the stored value,
    /// `LargeBinary`) meets `f.v` declared `FLOAT` on another. An integer
    /// against a float is included: no Arrow type holds both exactly.
    fn coerce_union_entity_columns(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
    ) -> Result<(Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>)> {
        let (ls, rs) = (left.schema(), right.schema());
        if ls.fields().len() != rs.fields().len() {
            return Ok((left, right));
        }
        // Every differing pair becomes CypherValue, which represents any
        // Cypher value exactly; `Float64` would round integers above 2^53.
        let coercible = |l: &DataType, r: &DataType| l != r;
        let positions: Vec<usize> = (0..ls.fields().len())
            .filter(|&i| coercible(ls.field(i).data_type(), rs.field(i).data_type()))
            .collect();
        if positions.is_empty() {
            return Ok((left, right));
        }
        let project = |plan: Arc<dyn ExecutionPlan>| -> Result<Arc<dyn ExecutionPlan>> {
            let schema = plan.schema();
            let exprs = schema
                .fields()
                .iter()
                .enumerate()
                .map(|(i, f)| {
                    let col: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
                        datafusion::physical_plan::expressions::Column::new(f.name(), i),
                    );
                    let expr = if positions.contains(&i)
                        && !matches!(f.data_type(), DataType::LargeBinary)
                    {
                        Self::encode_column_as_cypher_value(col, f.name())
                    } else {
                        col
                    };
                    (expr, f.name().clone())
                })
                .collect::<Vec<_>>();
            Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?) as Arc<dyn ExecutionPlan>)
        };
        Ok((project(left)?, project(right)?))
    }

    /// Plans one side of a union.
    ///
    /// A bare scan is there only as one label of `(n:A|B)`. Where a plugin serves
    /// one of those, the others are read from the main table, so the plugin's
    /// nodes get the columns of that scan. The clauses of a `UNION` end with a
    /// projection.
    fn plan_union_branch(
        &self,
        branch: &LogicalPlan,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let LogicalPlan::Scan {
            label_id,
            variable,
            filter,
            optional,
            ..
        } = branch
        else {
            return self.plan_internal(branch, all_properties);
        };
        if !uni_common::core::schema::is_virtual_label_id(*label_id) {
            return self.plan_internal(branch, all_properties);
        }
        self.warn_of_names_in_other_case(branch);
        let entry = self
            .plugin_registry
            .virtual_label_by_id(*label_id)
            .ok_or_else(|| {
                anyhow!(
                    "Virtual label id {label_id:#x} has no registered CatalogTable; \
                     the originating CatalogProvider may have been deregistered \
                     after the plan was cached"
                )
            })?;
        let (properties, need_full) = Self::resolve_schemaless_properties(variable, all_properties);
        let scan = crate::query::df_graph::catalog_scan::CatalogVertexScanExec::try_new_untyped(
            entry.table,
            *label_id,
            entry.name.as_str(),
            variable.as_str(),
            &properties,
        )?;
        self.finalize_schemaless_scan(
            Arc::new(scan),
            variable,
            filter.as_ref(),
            *optional,
            &properties,
            need_full,
        )
    }

    /// Plan a union operation.
    fn plan_union(
        &self,
        left: &LogicalPlan,
        right: &LogicalPlan,
        all: bool,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let left_plan = self.plan_union_branch(left, all_properties)?;
        let right_plan = self.plan_union_branch(right, all_properties)?;

        // Narrow each branch to the columns the query actually projects.
        //
        // A branch's physical schema carries the internal helper columns its
        // operators emitted (`y._vid`, `z.overflow_json`) beside the projected
        // one, and which helpers appear depends on how the branch reached its
        // rows. A scan of `:P` produces six columns where a traversal to the
        // same label produces four, so two branches returning the same node
        // could not be unioned at all (#191).
        //
        // Narrowing here rather than teaching the union to reconcile widths
        // also stops the helpers escaping above the union, which is the leak
        // that let a result's columns be named `b._labels` (#190).
        let projected = projection_columns(left).or_else(|| projection_columns(right));
        let (left_plan, right_plan) = match &projected {
            Some(cols) => (
                Self::narrow_to_columns(left_plan, cols)?,
                Self::narrow_to_columns(right_plan, cols)?,
            ),
            // No projection to narrow to. Leave both branches alone; the
            // width/type check below still guards DataFusion's panicking
            // `union_schema`.
            None => (left_plan, right_plan),
        };

        // Two branches can return the same Cypher type as different Arrow
        // types — most obviously two different labels, whose node structs
        // differ by their property columns. Reconcile those the way `CASE`
        // already does, before the schema check below rejects the pair.
        let (left_plan, right_plan) = Self::coerce_union_entity_columns(left_plan, right_plan)?;

        // Guard against schema mismatches reaching DataFusion's
        // `union_schema`, which panics with `index out of bounds` rather
        // than returning `Err` when branch widths or per-position types
        // differ (issue rustic-ai/uni-db#62). With the planner-level
        // fallback in place for label disjunction this should be
        // unreachable, but a typed error here protects any future
        // logical-Union path against the same process-aborting panic.
        //
        // We only compare field count and per-position **type**; the
        // user-facing Cypher `UNION` clause routinely produces branches
        // whose per-position field *names* differ (e.g. `MATCH (a:A)
        // RETURN a AS a UNION MATCH (b:B) RETURN b AS a` — both branches
        // alias their pattern variable to `a`, but internal namespaced
        // columns like `a._vid` vs `b._vid` differ). DataFusion handles
        // that case fine by adopting left names; only width/type
        // mismatches are the panic source.
        let left_schema = left_plan.schema();
        let right_schema = right_plan.schema();
        if left_schema.fields().len() != right_schema.fields().len()
            || left_schema
                .fields()
                .iter()
                .zip(right_schema.fields().iter())
                .any(|(l, r)| l.data_type() != r.data_type())
        {
            let fmt = |s: &Schema| {
                s.fields()
                    .iter()
                    .map(|f| format!("{}: {:?}", f.name(), f.data_type()))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            return Err(anyhow!(
                "Plan: cannot UNION branches with mismatched schemas — \
                 left=[{}], right=[{}]. This is a planner bug; please file \
                 an issue.",
                fmt(left_schema.as_ref()),
                fmt(right_schema.as_ref()),
            ));
        }

        let union_plan = UnionExec::try_new(vec![left_plan, right_plan])?;

        // UNION (without ALL) requires deduplication
        if !all {
            use crate::query::df_graph::deep_stack_exec::DeepStackExec;
            use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;

            // First, coalesce all partitions into one to ensure global deduplication
            let coalesced = Arc::new(CoalescePartitionsExec::new(DeepStackExec::if_needed(
                union_plan,
                &self.graph_ctx,
            )));

            // Group by all columns to deduplicate
            plan_equivalence_distinct(coalesced, &projected.unwrap_or_default())
        } else {
            // UNION ALL - just return the union
            Ok(union_plan)
        }
    }

    /// Plan all window functions (aggregate and manual) using DataFusion's WindowAggExec.
    ///
    /// Translates Cypher window expressions to DataFusion's window function execution plan.
    /// Supports both aggregate window functions (SUM, AVG, etc.) via AggregateUDF and
    /// manual window functions (ROW_NUMBER, RANK, LAG, etc.) via WindowUDF.
    fn plan_window_functions(
        &self,
        input: Arc<dyn ExecutionPlan>,
        window_exprs: &[Expr],
        context_plan: Option<&LogicalPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::functions_aggregate::average::avg_udaf;
        use datafusion::functions_aggregate::count::count_udaf;
        use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
        use datafusion::functions_aggregate::sum::sum_udaf;
        use datafusion::functions_window::lead_lag::{lag_udwf, lead_udwf};
        use datafusion::functions_window::nth_value::{
            first_value_udwf, last_value_udwf, nth_value_udwf,
        };
        use datafusion::functions_window::ntile::ntile_udwf;
        use datafusion::functions_window::rank::{dense_rank_udwf, rank_udwf};
        use datafusion::functions_window::row_number::row_number_udwf;
        use datafusion::logical_expr::{WindowFrame, WindowFunctionDefinition};
        use datafusion::physical_expr::LexOrdering;
        use datafusion::physical_plan::sorts::sort::SortExec;
        use datafusion::physical_plan::windows::{WindowAggExec, create_window_expr};

        let input_schema = input.schema();
        let session = self.session_ctx.read();
        let state = session.state();

        // Build translation context with variable kinds if we have a logical plan
        let tx_ctx = context_plan.map(|p| self.translation_context_for_plan(p));
        // Every expression of a window is compiled as one of a `RETURN` is.
        let compiler = self.expr_compiler(&state, tx_ctx.as_ref());
        let compile = |expr: &Expr| {
            let expr = crate::query::df_graph::raw_bytes_marker::encoded_input(expr, &input_schema);
            compiler.compile(&expr, &input_schema)
        };
        // Each window with its OWN required input ordering. Two windows with
        // conflicting ORDER BY (e.g. one ASC, one DESC) cannot share a single
        // SortExec — evaluating the second over the first's ordering silently
        // produces wrong ranks. So we sort per window (see the chaining below).
        let mut window_specs: Vec<(
            std::sync::Arc<dyn datafusion::physical_expr::window::WindowExpr>,
            Vec<datafusion::physical_expr::PhysicalSortExpr>,
        )> = Vec::new();
        // Output names of the `sum` windows, whose NULL becomes 0 below.
        let mut sum_columns: HashSet<String> = HashSet::new();
        // Those of the windows that number rows, whose `UInt64` becomes `Int64`.
        let mut number_columns: HashSet<String> = HashSet::new();

        for expr in window_exprs {
            let Expr::FunctionCall {
                name,
                args,
                distinct,
                window_spec: Some(window_spec),
            } = expr
            else {
                return Err(anyhow!("Expected window function call with OVER clause"));
            };

            let name_lower = name.to_lowercase();

            // Resolve the window function definition: either AggregateUDF or WindowUDF
            let (mut window_fn_def, is_aggregate) = match name_lower.as_str() {
                // Aggregate window functions → AggregateUDF
                "count" => (WindowFunctionDefinition::AggregateUDF(count_udaf()), true),
                "sum" => (WindowFunctionDefinition::AggregateUDF(sum_udaf()), true),
                "avg" => (WindowFunctionDefinition::AggregateUDF(avg_udaf()), true),
                "min" => (WindowFunctionDefinition::AggregateUDF(min_udaf()), true),
                "max" => (WindowFunctionDefinition::AggregateUDF(max_udaf()), true),
                // Manual window functions → WindowUDF
                "row_number" => (
                    WindowFunctionDefinition::WindowUDF(row_number_udwf()),
                    false,
                ),
                "rank" => (WindowFunctionDefinition::WindowUDF(rank_udwf()), false),
                "dense_rank" => (
                    WindowFunctionDefinition::WindowUDF(dense_rank_udwf()),
                    false,
                ),
                "lag" => (WindowFunctionDefinition::WindowUDF(lag_udwf()), false),
                "lead" => (WindowFunctionDefinition::WindowUDF(lead_udwf()), false),
                "ntile" => {
                    // Validate NTILE bucket count: must be positive
                    if let Some(Expr::Literal(CypherLiteral::Integer(n))) = args.first()
                        && *n <= 0
                    {
                        return Err(anyhow!("NTILE bucket count must be positive, got: {}", n));
                    }
                    (WindowFunctionDefinition::WindowUDF(ntile_udwf()), false)
                }
                "first_value" => (
                    WindowFunctionDefinition::WindowUDF(first_value_udwf()),
                    false,
                ),
                "last_value" => (
                    WindowFunctionDefinition::WindowUDF(last_value_udwf()),
                    false,
                ),
                "nth_value" => (WindowFunctionDefinition::WindowUDF(nth_value_udwf()), false),
                other => {
                    // Fall through to a registered plugin window function.
                    // Resolve the (possibly dotted) name against the registry via
                    // every namespace/local split, mirroring the aggregate path —
                    // the session-local registry first, then the instance one.
                    let resolved =
                        crate::resolve_plugin_in_scope(Some(&self.plugin_registry), |r| {
                            uni_plugin::QName::candidate_splits(other)
                                .find_map(|q| r.window(&q).map(|e| (q, e)))
                        });
                    match resolved {
                        Some((qname, entry)) => {
                            let udwf = datafusion::logical_expr::WindowUDF::from(
                                crate::query::df_udwf_plugin::PluginWindowUdwf::new(
                                    qname.to_string(),
                                    &entry,
                                ),
                            );
                            (WindowFunctionDefinition::WindowUDF(Arc::new(udwf)), false)
                        }
                        None => return Err(anyhow!("Unsupported window function: {}", other)),
                    }
                }
            };

            let row_args: &[Expr] = if matches!(args.as_slice(), [Expr::Wildcard]) {
                &[]
            } else {
                args.as_slice()
            };
            let compiled_args = row_args.iter().map(compile).collect::<Result<Vec<_>>>()?;

            // `sum` over anything but a float column, and `avg` over anything
            // but a numeric one, fold by Cypher's rules, as the grouped
            // aggregates do: DataFusion's cast below summed the strings '12'
            // and '3' to 15, failed on durations and on every schemaless
            // (encoded) property, and wrapped an integer sum on overflow.
            let cypher_sum = match (name_lower.as_str(), compiled_args.as_slice()) {
                ("sum" | "avg", [arg]) => {
                    let arg_type = arg.data_type(&input_schema)?;
                    let native =
                        arg_type.is_floating() || (name_lower == "avg" && arg_type.is_integer());
                    !native
                }
                _ => false,
            };
            // A non-built-in aggregate ignores DataFusion's DISTINCT flag.
            let mut window_distinct = *distinct;
            if cypher_sum {
                let udaf = if name_lower == "sum" {
                    crate::query::df_udfs::create_cypher_sum_udaf()
                } else {
                    crate::query::df_udfs::create_cypher_avg_udaf()
                };
                let udaf = if window_distinct {
                    window_distinct = false;
                    crate::query::df_udfs::distinct_udaf(udaf)
                } else {
                    udaf
                };
                window_fn_def = WindowFunctionDefinition::AggregateUDF(Arc::new(udaf));
            }

            let mut physical_args = if compiled_args.is_empty() && is_aggregate {
                // `count(*)` counts rows.
                vec![datafusion::physical_expr::expressions::lit(1_i64)]
            } else {
                compiled_args
                    .into_iter()
                    .map(|arg| match name_lower.as_str() {
                        // Only a float SUM and a numeric AVG reach DataFusion's
                        // own, and both take Float64. (An integer SUM is Cypher's,
                        // above: DataFusion's wraps on overflow.)
                        "sum" | "avg" if !cypher_sum => {
                            Ok(datafusion::physical_expr::expressions::cast(
                                arg,
                                &input_schema,
                                datafusion::arrow::datatypes::DataType::Float64,
                            )?)
                        }
                        // `count` reads no value, only which are equal, so
                        // it counts keys, as the grouped `count` does.
                        "count" if window_distinct => float_equivalence_key(arg, &input_schema),
                        _ => Ok(arg),
                    })
                    .collect::<Result<Vec<_>>>()?
            };

            if matches!(name_lower.as_str(), "lag" | "lead") {
                keep_type_of_default(&mut physical_args, &input_schema)?;
            }

            // Over a column of any value, `min` and `max` order the values, where
            // DataFusion's own order their encodings.
            if let ("min" | "max", [arg]) = (name_lower.as_str(), physical_args.as_slice())
                && !orders_natively(&arg.data_type(&input_schema)?)
            {
                let udaf = if name_lower == "min" {
                    crate::query::df_udfs::create_cypher_min_udaf()
                } else {
                    crate::query::df_udfs::create_cypher_max_udaf()
                };
                // The extreme of the distinct values is that of all of them.
                window_distinct = false;
                window_fn_def = WindowFunctionDefinition::AggregateUDF(Arc::new(udaf));
            }

            // Translate PARTITION BY expressions to physical expressions
            let partition_by_physical: Vec<Arc<dyn datafusion::physical_expr::PhysicalExpr>> =
                window_spec
                    .partition_by
                    .iter()
                    // Partitions are groups, so they are keyed as groups
                    // are: a partition compares encoded bytes, in which
                    // equal values may differ.
                    .map(|e| float_equivalence_key(compile(e)?, &input_schema))
                    .collect::<Result<Vec<_>>>()?;

            // Translate ORDER BY expressions to physical sort expressions
            let mut order_by_physical: Vec<datafusion::physical_expr::PhysicalSortExpr> =
                window_spec
                    .order_by
                    .iter()
                    .map(|sort_item| {
                        Ok(datafusion::physical_expr::PhysicalSortExpr {
                            // Peers are the rows whose keys are the same.
                            expr: window_order_key(compile(&sort_item.expr)?, &input_schema)?,
                            options: datafusion::arrow::compute::SortOptions {
                                descending: !sort_item.ascending,
                                nulls_first: !sort_item.ascending, // SQL standard: nulls last for ASC
                            },
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;

            // DataFusion requires partition columns to have an ordering.
            // If ORDER BY is empty but PARTITION BY is not, add partition columns to ordering.
            if order_by_physical.is_empty() && !partition_by_physical.is_empty() {
                for partition_expr in &partition_by_physical {
                    order_by_physical.push(datafusion::physical_expr::PhysicalSortExpr {
                        expr: Arc::clone(partition_expr),
                        options: datafusion::arrow::compute::SortOptions {
                            descending: false,
                            nulls_first: false,
                        },
                    });
                }
            }

            // Create window frame based on function type:
            // - Aggregate functions: cumulative when ORDER BY present, full partition when absent
            // - Manual window functions: always full partition (frame is irrelevant for ranking,
            //   and value functions like last_value/first_value expect full-partition semantics)
            let window_frame = if is_aggregate {
                if window_spec.order_by.is_empty() {
                    // No ORDER BY: aggregate over entire partition
                    use datafusion::logical_expr::{WindowFrameBound, WindowFrameUnits};
                    Arc::new(WindowFrame::new_bounds(
                        WindowFrameUnits::Rows,
                        WindowFrameBound::Preceding(datafusion::common::ScalarValue::UInt64(None)),
                        WindowFrameBound::Following(datafusion::common::ScalarValue::UInt64(None)),
                    ))
                } else {
                    // With ORDER BY: cumulative from partition start to current row
                    Arc::new(WindowFrame::new(Some(false)))
                }
            } else {
                // Manual window functions: ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
                use datafusion::logical_expr::{WindowFrameBound, WindowFrameUnits};
                Arc::new(WindowFrame::new_bounds(
                    WindowFrameUnits::Rows,
                    WindowFrameBound::Preceding(datafusion::common::ScalarValue::UInt64(None)),
                    WindowFrameBound::Following(datafusion::common::ScalarValue::UInt64(None)),
                ))
            };

            // Get the output name
            let alias = expr.column_name();

            // Create the window expression using DataFusion's create_window_expr
            let window_expr = create_window_expr(
                &window_fn_def,
                alias,
                &physical_args,
                &partition_by_physical,
                &order_by_physical,
                window_frame,
                input_schema.clone(),
                false, // ignore_nulls
                window_distinct,
                None, // filter
            )?;

            // This window's required input ordering: PARTITION BY columns first
            // (as ascending sorts), then its ORDER BY. Captured per window so each
            // gets its own SortExec below.
            let mut required_ordering: Vec<datafusion::physical_expr::PhysicalSortExpr> =
                Vec::new();
            for p in &partition_by_physical {
                required_ordering.push(datafusion::physical_expr::PhysicalSortExpr {
                    expr: Arc::clone(p),
                    options: datafusion::arrow::compute::SortOptions {
                        descending: false,
                        nulls_first: false,
                    },
                });
            }
            for ob in &order_by_physical {
                if !required_ordering
                    .iter()
                    .any(|s| s.expr.to_string() == ob.expr.to_string())
                {
                    required_ordering.push(ob.clone());
                }
            }

            match name_lower.as_str() {
                "sum" => {
                    sum_columns.insert(window_expr.name().to_string());
                }
                "row_number" | "rank" | "dense_rank" | "ntile" => {
                    number_columns.insert(window_expr.name().to_string());
                }
                _ => {}
            }
            window_specs.push((window_expr, required_ordering));
        }

        // Chain one SortExec + WindowAggExec per window, so each window is
        // evaluated over ITS OWN required ordering. A prior version concatenated
        // every window's PARTITION/ORDER BY into a single SortExec, which cannot
        // satisfy two windows with conflicting ORDER BY — the second was silently
        // computed over the first's ordering. (Grouping windows that share an
        // ordering would be a perf optimization; correctness needs only per-window
        // sorting, and each WindowAggExec preserves the columns the next sorts on.)
        let mut plan = input;
        for (window_expr, ordering) in window_specs {
            let sorted_input = if ordering.is_empty() {
                plan
            } else {
                let lex_ordering = LexOrdering::new(ordering)
                    .ok_or_else(|| anyhow!("Failed to create LexOrdering for window function"))?;
                Arc::new(SortExec::new(lex_ordering, plan)) as Arc<dyn ExecutionPlan>
            };
            plan = Arc::new(WindowAggExec::try_new(
                vec![window_expr],
                sorted_input,
                false, // can_repartition - keep data on current partitions
            )?);
        }

        // A `sum` window over a frame with no non-null value is 0, as the grouped
        // `sum` is (see `sum_of_nothing_is_zero`), not SQL's NULL. And Cypher has
        // one integer type: beside a `UInt64`, the engine's type of ids, `-1` was
        // cast to it and failed.
        if sum_columns.is_empty() && number_columns.is_empty() {
            return Ok(plan);
        }
        let schema = plan.schema();
        let mut proj_exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> =
            Vec::with_capacity(schema.fields().len());
        for (i, field) in schema.fields().iter().enumerate() {
            let mut column: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
                datafusion::physical_expr::expressions::Column::new(field.name(), i),
            );
            if sum_columns.contains(field.name()) {
                column = sum_of_nothing_is_zero(column, field.data_type())?;
            } else if number_columns.contains(field.name()) {
                column =
                    datafusion::physical_expr::expressions::cast(column, &schema, DataType::Int64)?;
            }
            proj_exprs.push((column, field.name().clone()));
        }
        Ok(Arc::new(ProjectionExec::try_new(proj_exprs, plan)?))
    }

    /// Plan an empty input that produces exactly one row.
    ///
    /// In Cypher, `RETURN 1` (without MATCH) expects a single row to project from.
    /// This matches the fallback executor behavior which returns `vec![HashMap::new()]`.
    fn plan_empty(&self) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(Schema::empty());
        // Use PlaceholderRowExec to produce exactly one row (like SQL's "SELECT 1").
        // EmptyExec produces 0 rows, which breaks `RETURN 1 AS num`.
        Ok(Arc::new(PlaceholderRowExec::new(schema)))
    }

    /// Plan the imports of a correlated subquery body ([`LogicalPlan::OuterRow`]).
    ///
    /// A node or relationship import carries every column the outer row holds
    /// for it — `{name}`, and `{name}.<anything>` (`_vid`, `_labels`, `_eid`,
    /// `_type`, properties, `_all_props`) — so the body sees the entity in
    /// the same columns the enclosing query does. A parameter import is the
    /// same-named parameter, as a one-row projection over an empty input.
    fn plan_outer_row(
        &self,
        variables: &[crate::query::planner::ImportedVariable],
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // With the outer row supplied, an import that row carries no value
        // for is one an earlier projection pruned because nothing reads it —
        // `CALL { … }` imports every variable in scope. Planning its parameter
        // anyway failed with `Unresolved parameter`; a body that does read it
        // still fails, naming the column.
        let parameters: Vec<(Expr, Option<String>)> = variables
            .iter()
            .filter(|v| v.kind == ImportKind::Parameter)
            .filter(|v| self.outer_row.is_none() || self.params.contains_key(&v.name))
            .map(|v| (Expr::Parameter(v.name.clone()), Some(v.name.clone())))
            .collect();
        let entities: Vec<&str> = variables
            .iter()
            .filter(|v| v.kind != ImportKind::Parameter)
            .map(|v| v.name.as_str())
            .collect();
        let parameter_plan = || {
            self.plan_project_with_aliases(
                &LogicalPlan::Empty,
                &parameters,
                all_properties,
                &HashMap::new(),
            )
        };
        if entities.is_empty() {
            return if parameters.is_empty() {
                self.plan_empty()
            } else {
                parameter_plan()
            };
        }
        // `bind_outer_row` sets an entity kind only for a caller that supplies
        // the row, so its absence is a planner bug, not a user error.
        let row = self.outer_row.as_ref().ok_or_else(|| {
            anyhow!(
                "internal error: subquery imports {entities:?} were bound to the outer row, \
                 but no outer row was supplied"
            )
        })?;
        let schema = row.schema();
        let indices: Vec<usize> = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| {
                let name = f.name();
                entities.iter().any(|e| {
                    name == e
                        || name
                            .strip_prefix(e)
                            .is_some_and(|rest| rest.starts_with('.'))
                })
            })
            .map(|(i, _)| i)
            .collect();
        let columns = with_written_properties(row.project(&indices)?, &entities, all_properties)?;
        let entity_plan = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
            &[vec![columns.clone()]],
            columns.schema(),
            None,
        )?;
        if parameters.is_empty() {
            return Ok(entity_plan);
        }
        Ok(Arc::new(
            datafusion::physical_plan::joins::CrossJoinExec::new(entity_plan, parameter_plan()?),
        ))
    }

    /// Plan a zero-length path binding.
    /// Converts a single node pattern `p = (a)` into a Path with one node and zero edges.
    fn plan_bind_zero_length_path(
        &self,
        input: &LogicalPlan,
        node_variable: &str,
        path_variable: &str,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_plan = self.plan_internal(input, all_properties)?;
        Ok(Arc::new(BindZeroLengthPathExec::new(
            input_plan,
            node_variable.to_string(),
            path_variable.to_string(),
            self.graph_ctx.clone(),
        )))
    }

    /// Plan a fixed-length path binding.
    /// Synthesizes a path struct from existing node and edge columns.
    fn plan_bind_path(
        &self,
        input: &LogicalPlan,
        node_variables: &[String],
        edge_variables: &[String],
        edge_type_names: &[Vec<String>],
        path_variable: &str,
        all_properties: &HashMap<String, HashSet<String>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_plan = self.plan_internal(input, all_properties)?;
        Ok(Arc::new(BindFixedPathExec::new(
            input_plan,
            node_variables.to_vec(),
            edge_variables.to_vec(),
            edge_type_names.to_vec(),
            path_variable.to_string(),
            self.graph_ctx.clone(),
        )))
    }

    /// Extract simple property equality conditions from a Cypher expression tree.
    ///
    /// Handles patterns generated by `properties_to_expr`:
    /// - `variable.prop = literal` → `(prop, value)`
    /// - `cond1 AND cond2` → recursive extraction
    ///
    /// Returns `Vec<(property_name, expected_value)>` for use in L0 edge property
    /// checking during VLP BFS.
    ///
    /// Only a value [`is_walk_constant_map_value`] accepts — a literal or a
    /// parameter — becomes a condition; any other conjunct is skipped. For a
    /// relationship map that is not a pruning hint but the whole filter, so the
    /// logical planner hands this extractor walk-constant entries only and
    /// applies the rest as a residual `all(...)` over the step list. A
    /// `{w: a.x}` that reached here used to be skipped with nothing after it,
    /// and the walk admitted every edge.
    ///
    /// [`is_walk_constant_map_value`]: crate::query::planner::is_walk_constant_map_value
    fn extract_edge_property_conditions(&self, expr: &Expr) -> Vec<(String, uni_common::Value)> {
        // A map value is a literal or a query parameter. A parameter used to be
        // skipped, which emptied the conditions and made `{w: $p}` match every
        // edge, as if the map were not there.
        let constant = |e: &Expr| match e {
            Expr::Literal(lit) => Some(lit.to_value()),
            Expr::Parameter(name) => Some(
                self.params
                    .get(name)
                    .cloned()
                    .unwrap_or(uni_common::Value::Null),
            ),
            _ => {
                // The logical planner leaves a walk-constant value to this
                // extractor and nothing else; one it cannot convert would be
                // dropped silently.
                debug_assert!(
                    !crate::query::planner::is_walk_constant_map_value(e),
                    "walk-constant map value the extractor cannot convert: {e:?}"
                );
                None
            }
        };
        match expr {
            Expr::BinaryOp {
                left,
                op: uni_cypher::ast::BinaryOp::Eq,
                right,
            } => {
                // Pattern: variable.prop = constant
                if let Expr::Property(inner, prop_name) = left.as_ref()
                    && matches!(inner.as_ref(), Expr::Variable(_))
                    && let Some(value) = constant(right)
                {
                    return vec![(prop_name.clone(), value)];
                }
                // Reverse: constant = variable.prop
                if let Some(value) = constant(left)
                    && let Expr::Property(inner, prop_name) = right.as_ref()
                    && matches!(inner.as_ref(), Expr::Variable(_))
                {
                    return vec![(prop_name.clone(), value)];
                }
                vec![]
            }
            Expr::BinaryOp {
                left,
                op: uni_cypher::ast::BinaryOp::And,
                right,
            } => {
                let mut result = self.extract_edge_property_conditions(left);
                result.extend(self.extract_edge_property_conditions(right));
                result
            }
            _ => vec![],
        }
    }

    /// Create a physical filter expression from a DataFusion logical expression.
    ///
    /// Applies type coercion to resolve mismatches like Int32 vs Int64
    /// before creating the physical expression.
    fn create_physical_filter_expr(
        &self,
        expr: &DfExpr,
        schema: &SchemaRef,
        session: &SessionContext,
    ) -> Result<Arc<dyn datafusion::physical_expr::PhysicalExpr>> {
        let df_schema = datafusion::common::DFSchema::try_from(schema.as_ref().clone())?;
        let state = session.state();

        // Replace DummyUdf placeholders with registered UDFs
        let resolved_expr = Self::resolve_udfs(expr, &state)?;

        // Apply type coercion to resolve Int32/Int64, Float32/Float64 mismatches
        let coerced_expr = crate::query::df_expr::apply_type_coercion(&resolved_expr, &df_schema)?;

        // Re-resolve UDFs after coercion (coercion may introduce new dummy UDF calls)
        let coerced_expr = Self::resolve_udfs(&coerced_expr, &state)?;

        // Use SessionState's create_physical_expr to properly resolve UDFs
        use datafusion::physical_planner::PhysicalPlanner;
        let planner = datafusion::physical_planner::DefaultPhysicalPlanner::default();
        let physical = planner.create_physical_expr(&coerced_expr, &df_schema, &state)?;

        Ok(physical)
    }

    /// `expr` with the functions of the statement's session: see
    /// [`resolve_placeholders`](crate::query::df_expr::resolve_placeholders).
    fn resolve_udfs(expr: &DfExpr, state: &datafusion::execution::SessionState) -> Result<DfExpr> {
        crate::query::df_expr::resolve_placeholders(expr.clone(), state.scalar_functions())
    }

    /// Add a structural projection on top of an execution plan to create a Struct column
    /// for a Node or Edge variable.
    /// `entity` when `id_column` is non-null, and NULL otherwise.
    ///
    /// `named_struct` is never NULL, even when every field is: an entity an
    /// OPTIONAL MATCH did not bind became a struct of NULLs, which `labels()`
    /// rejected, `keys()` read as `[]` (or, for a relationship, as its
    /// declared property names), and a list or map holding it collapsed to
    /// NULL as a whole.
    fn absent_entity_is_null(entity: DfExpr, id_column: &str) -> DfExpr {
        let id = DfExpr::Column(datafusion::common::Column::from_name(id_column));
        datafusion::logical_expr::when(id.is_not_null(), entity.clone())
            .end()
            .unwrap_or(entity)
    }

    /// The column `name` of `schema` as a field of an entity struct.
    ///
    /// `named_struct` keeps its arguments' types and drops their metadata, so
    /// the raw-bytes marker of a declared `Bytes` property would be lost: read
    /// back through the entity, bytes that spell a tagged value came out as
    /// that value. Such a column goes in tagged instead.
    fn entity_property_column(schema: &SchemaRef, name: &str) -> DfExpr {
        use uni_store::runtime::columnar_scan::BlobEncoding;

        // `from_name` does not parse the dot (`b._vid` is not table `b`).
        let column = DfExpr::Column(datafusion::common::Column::from_name(name));
        match schema.field_with_name(name) {
            Ok(field) if BlobEncoding::of_field(field) == BlobEncoding::Raw => {
                crate::query::df_expr::scalar_to_large_binary_expr(column)
            }
            _ => column,
        }
    }

    fn add_structural_projection(
        &self,
        input: Arc<dyn ExecutionPlan>,
        variable: &str,
        properties: &[String],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::functions::expr_fn::named_struct;
        use datafusion::logical_expr::lit;
        use datafusion::physical_plan::projection::ProjectionExec;

        let input_schema = input.schema();
        let mut proj_exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> =
            Vec::new();

        // 1. Keep all existing columns
        for (i, field) in input_schema.fields().iter().enumerate() {
            let col_expr = Arc::new(datafusion::physical_expr::expressions::Column::new(
                field.name(),
                i,
            ));
            proj_exprs.push((col_expr, field.name().clone()));
        }

        // 2. Add the named_struct AS variable
        let mut struct_args = Vec::with_capacity(properties.len() * 2 + 4);

        // Add _vid field for identity access
        struct_args.push(lit("_vid"));
        struct_args.push(DfExpr::Column(datafusion::common::Column::from_name(
            format!("{}._vid", variable),
        )));

        // Add _labels field for labels() function support
        struct_args.push(lit("_labels"));
        struct_args.push(DfExpr::Column(datafusion::common::Column::from_name(
            format!("{}._labels", variable),
        )));

        for prop in properties {
            struct_args.push(lit(prop.clone()));
            struct_args.push(Self::entity_property_column(
                &input_schema,
                &format!("{variable}.{prop}"),
            ));
        }

        // If no properties, still create an empty struct to represent the entity
        let struct_expr =
            Self::absent_entity_is_null(named_struct(struct_args), &format!("{}._vid", variable));

        let df_schema = datafusion::common::DFSchema::try_from(input_schema.as_ref().clone())?;
        let session = self.session_ctx.read();
        let state = session.state();

        // Resolve DummyUdf placeholders
        let resolved_expr = Self::resolve_udfs(&struct_expr, &state)?;

        use datafusion::physical_planner::PhysicalPlanner;
        let planner = datafusion::physical_planner::DefaultPhysicalPlanner::default();
        let physical_struct_expr =
            planner.create_physical_expr(&resolved_expr, &df_schema, &state)?;

        proj_exprs.push((physical_struct_expr, variable.to_string()));

        Ok(Arc::new(ProjectionExec::try_new(proj_exprs, input)?))
    }

    /// Add a structural projection for an edge variable (builds a Struct with _eid, _type, _src, _dst + properties).
    fn add_edge_structural_projection(
        &self,
        input: Arc<dyn ExecutionPlan>,
        variable: &str,
        properties: &[String],
        source_variable: &str,
        target_variable: &str,
        direction: &AstDirection,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::functions::expr_fn::named_struct;
        use datafusion::logical_expr::lit;
        use datafusion::physical_plan::projection::ProjectionExec;

        let input_schema = input.schema();
        let mut proj_exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> =
            Vec::new();

        // 1. Keep all existing columns
        for (i, field) in input_schema.fields().iter().enumerate() {
            let col_expr = Arc::new(datafusion::physical_expr::expressions::Column::new(
                field.name(),
                i,
            ));
            proj_exprs.push((col_expr, field.name().clone()));
        }

        // 2. Build named_struct with system fields + properties
        let mut struct_args = Vec::with_capacity(properties.len() * 2 + 10);

        // Add _eid field for identity access
        struct_args.push(lit("_eid"));
        struct_args.push(DfExpr::Column(datafusion::common::Column::from_name(
            format!("{}._eid", variable),
        )));

        struct_args.push(lit("_type"));
        struct_args.push(DfExpr::Column(datafusion::common::Column::from_name(
            format!("{}._type", variable),
        )));

        // Add _src and _dst from source/target variable VIDs so the result
        // normalizer can detect this as an edge.
        // Use {var}._vid when available, falling back to bare {var} column
        // (e.g., in EXISTS subqueries where the source is a parameter VID).
        let resolve_vid_col = |var: &str| -> String {
            let vid_col = format!("{}._vid", var);
            if input_schema.column_with_name(&vid_col).is_some() {
                vid_col
            } else {
                var.to_string()
            }
        };
        // The traversal's source is the end this row *walked from*, which is not
        // the arrow's tail. `Traverse` encodes the arrow as (source, direction):
        // `endpoints_for_direction` reads `Incoming` as start = target, end =
        // source. Taking traversal order directly therefore reports an
        // `Incoming` hop reversed — `MATCH (b)<-[r]-(a) RETURN r` gives
        // `r.src = b`.
        //
        // Newly load-bearing: `reversed_for_bound_anchor` rewrites a pattern
        // written from its unbound end into the opposite direction, so an
        // `Outgoing` pattern can now reach this as `Incoming`. Before that
        // rewrite the same query planned the slow way and got this right.
        let (source_variable, target_variable) = match direction {
            AstDirection::Incoming => (target_variable, source_variable),
            AstDirection::Outgoing | AstDirection::Both => (source_variable, target_variable),
        };
        let src_col_name = resolve_vid_col(source_variable);
        let dst_col_name = resolve_vid_col(target_variable);
        // The column of a variable that is null in every row (`WITH null AS a`)
        // has the type `Null`. As one branch of the `CASE` below it made a
        // field of another type than the struct declares, which panicked.
        let vid_column = |name: String| {
            let untyped = input_schema
                .column_with_name(&name)
                .is_some_and(|(_, field)| *field.data_type() == DataType::Null);
            let column = DfExpr::Column(datafusion::common::Column::from_name(name));
            if untyped {
                datafusion::logical_expr::cast(column, DataType::UInt64)
            } else {
                column
            }
        };
        let src_col = vid_column(src_col_name);
        let dst_col = vid_column(dst_col_name);

        // For an undirected hop the traversal's source is whichever end this row
        // matched from, so using it directly reports the edge reversed on every
        // row that walked it backwards — the same relationship coming back as
        // `b->a`. `_fwd` says whether this row walked it forwards; when the
        // traversal published it, put the endpoints back the way they are
        // stored.
        let fwd_col = format!("{}.{}", variable, crate::query::planner::COL_FWD);
        let (src_expr, dst_expr) = if input_schema.column_with_name(&fwd_col).is_some() {
            let fwd = DfExpr::Column(datafusion::common::Column::from_name(fwd_col));
            (
                datafusion::logical_expr::when(fwd.clone(), src_col.clone())
                    .otherwise(dst_col.clone())?,
                datafusion::logical_expr::when(fwd, dst_col).otherwise(src_col)?,
            )
        } else if matches!(direction, AstDirection::Both) {
            // Falling through to traversal order here is a silent wrong answer,
            // not a missing optimization: an undirected row that walked the edge
            // backwards reports it reversed, and the same relationship comes back
            // as `a->b` from one row and `b->a` from another. Whether `_fwd` is
            // present is decided by `wants_orientation_column` at the two request
            // sites; if this is reached, those and this disagree.
            //
            // This mirrors the traversal's own contract, which hard-errors when
            // asked for `_fwd` it did not track rather than emitting a null that
            // would take a `CASE`'s ELSE. Absence must not be mistaken for
            // `false`. #193 was exactly this fallback running unnoticed, on the
            // one of the two paths that had no test.
            return Err(anyhow!(
                "relationship `{variable}` is undirected and builds a struct, but the                  traversal did not publish `{}`; its endpoints cannot be put back in                  stored orientation. This is a planner/executor mismatch, not a                  property that happens to be absent.",
                crate::query::planner::COL_FWD
            ));
        } else {
            (src_col, dst_col)
        };

        struct_args.push(lit("_src"));
        struct_args.push(src_expr);

        struct_args.push(lit("_dst"));
        struct_args.push(dst_expr);

        // Include _all_props if present (for keys()/properties() on schemaless edges)
        let all_props_col = format!("{}._all_props", variable);
        if input_schema.column_with_name(&all_props_col).is_some() {
            struct_args.push(lit("_all_props"));
            struct_args.push(DfExpr::Column(datafusion::common::Column::from_name(
                all_props_col,
            )));
        }

        for prop in properties {
            struct_args.push(lit(prop.clone()));
            struct_args.push(Self::entity_property_column(
                &input_schema,
                &format!("{variable}.{prop}"),
            ));
        }

        let struct_expr =
            Self::absent_entity_is_null(named_struct(struct_args), &format!("{}._eid", variable));

        let df_schema = datafusion::common::DFSchema::try_from(input_schema.as_ref().clone())?;
        let session = self.session_ctx.read();
        let state = session.state();

        let resolved_expr = Self::resolve_udfs(&struct_expr, &state)?;

        use datafusion::physical_planner::PhysicalPlanner;
        let planner = datafusion::physical_planner::DefaultPhysicalPlanner::default();
        let physical_struct_expr =
            planner.create_physical_expr(&resolved_expr, &df_schema, &state)?;

        proj_exprs.push((physical_struct_expr, variable.to_string()));

        Ok(Arc::new(ProjectionExec::try_new(proj_exprs, input)?))
    }

    /// Create a physical aggregate expression.
    fn create_physical_aggregate(
        &self,
        expr: &DfExpr,
        schema: &SchemaRef,
        state: &SessionState,
    ) -> Result<PhysicalAggregate> {
        use datafusion::physical_expr::aggregate::LoweredAggregateBuilder;

        // Build a DFSchema from the Arrow schema for the function call
        let df_schema = datafusion::common::DFSchema::try_from(schema.as_ref().clone())?;

        // `create_aggregate_expr_and_maybe_filter` was deprecated in DataFusion
        // 54 in favour of this builder. The name/human-display derivation below
        // reproduces that helper's body exactly: the builder's own defaults pick
        // a different output name, and the aggregate's name becomes a result
        // *column* name, so taking the defaults would silently rename columns in
        // user-visible query output.
        let (name, human_display) = match expr {
            DfExpr::Alias(alias) => (Some(alias.name.clone()), expr.human_display().to_string()),
            DfExpr::AggregateFunction(_) => (
                Some(expr.schema_name().to_string()),
                expr.human_display().to_string(),
            ),
            _ => (None, String::default()),
        };

        let mut builder = LoweredAggregateBuilder::new(
            expr,
            &df_schema,
            schema.as_ref(),
            state.execution_props(),
        )
        .with_human_display(human_display);
        if let Some(name) = name {
            builder = builder.with_name(name);
        }

        let lowered = builder.build()?;
        Ok((lowered.aggregate, lowered.filter))
    }

    /// Resolve the source VID column for traversal, adding a struct field extraction
    /// projection if the source variable is a struct column (e.g., after WITH aggregation).
    ///
    /// Returns the (possibly modified) input plan and the column name to use as the source VID.
    fn resolve_source_vid_col(
        input_plan: Arc<dyn ExecutionPlan>,
        source_variable: &str,
    ) -> Result<(Arc<dyn ExecutionPlan>, String)> {
        let source_vid_col = format!("{}._vid", source_variable);
        if input_plan
            .schema()
            .column_with_name(&source_vid_col)
            .is_some()
        {
            return Ok((input_plan, source_vid_col));
        }
        // Check if the variable is a struct column (entity after WITH aggregation).
        // If so, add a projection to extract _vid from the struct.
        if let Ok(field) = input_plan.schema().field_with_name(source_variable)
            && matches!(
                field.data_type(),
                datafusion::arrow::datatypes::DataType::Struct(_)
            )
        {
            let enriched = Self::extract_struct_identity_columns(input_plan, source_variable)?;
            return Ok((enriched, format!("{}._vid", source_variable)));
        }
        // A column of numbers holds a value of the user's: only an id column
        // the engine made (`UInt64`) stands for the nodes themselves.
        if let Ok(field) = input_plan.schema().field_with_name(source_variable)
            && field.data_type().is_numeric()
            && *field.data_type() != datafusion::arrow::datatypes::DataType::UInt64
        {
            return Err(anyhow!(
                "SyntaxError: VariableTypeConflict - Variable '{source_variable}' holds a \
                 number, cannot use as Node"
            ));
        }
        Ok((input_plan, source_variable.to_string()))
    }

    /// Add a projection that extracts `{variable}._vid` and `{variable}._labels` from
    /// a struct column named `{variable}`. This is needed when an entity variable
    /// has been passed through a WITH + aggregation and exists as a struct rather
    /// than flat columns.
    fn extract_struct_identity_columns(
        input: Arc<dyn ExecutionPlan>,
        variable: &str,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::common::ScalarValue;
        use datafusion::physical_plan::projection::ProjectionExec;

        let schema = input.schema();
        let mut proj_exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> =
            Vec::new();

        // Keep all existing columns
        for (i, field) in schema.fields().iter().enumerate() {
            let col_expr = Arc::new(datafusion::physical_expr::expressions::Column::new(
                field.name(),
                i,
            ));
            proj_exprs.push((col_expr, field.name().clone()));
        }

        // Find the struct column and extract identity fields using get_field UDF
        if let Some((struct_idx, struct_field)) = schema
            .fields()
            .iter()
            .enumerate()
            .find(|(_, f)| f.name() == variable)
            && let datafusion::arrow::datatypes::DataType::Struct(fields) = struct_field.data_type()
        {
            let struct_col: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
                datafusion::physical_expr::expressions::Column::new(variable, struct_idx),
            );
            let get_field_udf: Arc<datafusion::logical_expr::ScalarUDF> =
                Arc::new(datafusion::logical_expr::ScalarUDF::from(
                    datafusion::functions::core::getfield::GetFieldFunc::new(),
                ));

            // Extract _vid field
            if fields.iter().any(|f| f.name() == "_vid") {
                let field_name: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
                    Arc::new(datafusion::physical_expr::expressions::Literal::new(
                        ScalarValue::Utf8(Some("_vid".to_string())),
                    ));
                let vid_expr = Arc::new(datafusion::physical_expr::ScalarFunctionExpr::try_new(
                    get_field_udf.clone(),
                    vec![struct_col.clone(), field_name],
                    schema.as_ref(),
                    Arc::new(datafusion::common::config::ConfigOptions::default()),
                )?);
                proj_exprs.push((vid_expr, format!("{}._vid", variable)));
            }

            // Extract _labels field
            if fields.iter().any(|f| f.name() == "_labels") {
                let field_name: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
                    Arc::new(datafusion::physical_expr::expressions::Literal::new(
                        ScalarValue::Utf8(Some("_labels".to_string())),
                    ));
                let labels_expr = Arc::new(datafusion::physical_expr::ScalarFunctionExpr::try_new(
                    get_field_udf,
                    vec![struct_col, field_name],
                    schema.as_ref(),
                    Arc::new(datafusion::common::config::ConfigOptions::default()),
                )?);
                proj_exprs.push((labels_expr, format!("{}._labels", variable)));
            }
        }

        Ok(Arc::new(ProjectionExec::try_new(proj_exprs, input)?))
    }

    /// Add a projection that extracts ALL fields from a struct column named `{variable}`
    /// as flat `{variable}.{field_name}` columns. Used when a variable that passed through
    /// WITH + aggregation (and became a struct) is referenced by property access downstream.
    fn extract_all_struct_fields(
        input: Arc<dyn ExecutionPlan>,
        variable: &str,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::common::ScalarValue;
        use datafusion::physical_plan::projection::ProjectionExec;

        let schema = input.schema();
        let mut proj_exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> =
            Vec::new();

        // Keep all existing columns
        for (i, field) in schema.fields().iter().enumerate() {
            let col_expr = Arc::new(datafusion::physical_expr::expressions::Column::new(
                field.name(),
                i,
            ));
            proj_exprs.push((col_expr, field.name().clone()));
        }

        // Find the struct column and extract ALL fields
        if let Some((struct_idx, struct_field)) = schema
            .fields()
            .iter()
            .enumerate()
            .find(|(_, f)| f.name() == variable)
            && let datafusion::arrow::datatypes::DataType::Struct(fields) = struct_field.data_type()
        {
            let struct_col: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
                datafusion::physical_expr::expressions::Column::new(variable, struct_idx),
            );
            let get_field_udf: Arc<datafusion::logical_expr::ScalarUDF> =
                Arc::new(datafusion::logical_expr::ScalarUDF::from(
                    datafusion::functions::core::getfield::GetFieldFunc::new(),
                ));

            for field in fields.iter() {
                let flat_name = format!("{}.{}", variable, field.name());
                // Skip if already exists as a flat column
                if schema.column_with_name(&flat_name).is_some() {
                    continue;
                }
                let field_lit: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
                    Arc::new(datafusion::physical_expr::expressions::Literal::new(
                        ScalarValue::Utf8(Some(field.name().to_string())),
                    ));
                let extract_expr =
                    Arc::new(datafusion::physical_expr::ScalarFunctionExpr::try_new(
                        get_field_udf.clone(),
                        vec![struct_col.clone(), field_lit],
                        schema.as_ref(),
                        Arc::new(datafusion::common::config::ConfigOptions::default()),
                    )?);
                proj_exprs.push((extract_expr, flat_name));
            }
        }

        Ok(Arc::new(ProjectionExec::try_new(proj_exprs, input)?))
    }

    /// Check if a DataFusion expression refers to a LargeBinary column in the schema.
    /// For a column of a numeric Arrow type, whether it is a float; `None`
    /// for any other column or expression.
    fn numeric_column_type(expr: &DfExpr, schema: &SchemaRef) -> Option<bool> {
        use datafusion::arrow::datatypes::DataType as D;
        let DfExpr::Column(col) = expr else {
            return None;
        };
        match schema.field_with_name(&col.name).ok()?.data_type() {
            D::Float16 | D::Float32 | D::Float64 => Some(true),
            D::Int8
            | D::Int16
            | D::Int32
            | D::Int64
            | D::UInt8
            | D::UInt16
            | D::UInt32
            | D::UInt64 => Some(false),
            _ => None,
        }
    }

    /// An integer column narrower than 64 bits, cast to `Int64`, so the Cypher
    /// sum reads it on its typed path. `Int64` and `UInt64` are left as they
    /// are: no cast holds an unsigned value above `i64::MAX`, and the sum
    /// reads one as a float rather than wrapping it.
    fn widen_narrow_integer(expr: DfExpr, schema: &SchemaRef) -> DfExpr {
        use datafusion::arrow::datatypes::DataType as D;
        let DfExpr::Column(col) = &expr else {
            return expr;
        };
        match schema.field_with_name(&col.name).map(|f| f.data_type()) {
            Ok(D::Int8 | D::Int16 | D::Int32 | D::UInt8 | D::UInt16 | D::UInt32) => DfExpr::Cast(
                datafusion::logical_expr::Cast::new(Box::new(expr), D::Int64),
            ),
            _ => expr,
        }
    }

    /// Whether `min` / `max` over `arg` must order the values themselves, as
    /// a column of any value, a list or a zoned instant is ordered.
    ///
    /// An expression that is not a column is assumed to: a schemaless property
    /// may be any value.
    fn extreme_needs_values(arg: &DfExpr, schema: &SchemaRef) -> bool {
        match arg {
            DfExpr::Column(col) => schema
                .field_with_name(&col.name)
                .map_or(true, |field| !orders_natively(field.data_type())),
            _ => true,
        }
    }

    /// Coerce an aggregate argument to `Float64` for numeric statistical
    /// aggregates (stDev, variance). A numeric column is cast
    /// directly; anything else (a schemaless property's `LargeBinary`
    /// CypherValue, a string or duration column) reads through
    /// `_cypher_number`, so a value that is not a number is an error, as in
    /// `sum` and `avg`.
    fn coerce_numeric_for_stat(arg: DfExpr, schema: &SchemaRef) -> DfExpr {
        if Self::numeric_column_type(&arg, schema).is_none() {
            // A Cypher value, or a column that is not numeric (a string, a
            // duration): read as a number, an error if it is not one. A raw
            // cast summarised a string column `'12'` as 12.
            crate::query::df_udfs::cypher_number_expr(arg)
        } else {
            use datafusion::logical_expr::Cast;
            DfExpr::Cast(Cast::new(
                Box::new(arg),
                datafusion::arrow::datatypes::DataType::Float64,
            ))
        }
    }
}

// ---------------------------------------------------------------------------
// Locy operator helpers
// ---------------------------------------------------------------------------

/// Resolve column names to indices in a schema.
/// Strip structural projection columns from a physical plan.
///
/// Graph scans add `named_struct` columns for node/edge variables (e.g., column `a`
/// of type `Struct{_vid, _labels, _all_props}`). When CrossJoined with a derived scan
/// Coerce a physical expression from `actual_dt` to `target_dt`.
///
/// Arrow's CastExpr cannot handle LargeBinary→Float64 because LargeBinary holds
/// serialized CypherValue bytes. For these cases, use the `_cypher_number` UDF,
/// which decodes the number or fails. For standard numeric coercions (Int64→Float64 etc.)
/// we use Arrow's built-in CastExpr.
fn coerce_physical_expr(
    expr: Arc<dyn datafusion::physical_expr::PhysicalExpr>,
    actual_dt: &DataType,
    target_dt: &DataType,
    schema: &arrow_schema::Schema,
) -> Arc<dyn datafusion::physical_expr::PhysicalExpr> {
    use datafusion::physical_expr::expressions::CastExpr;

    // A value that is not a number is an error, not NULL: a Cypher value or a
    // non-numeric column brought to a number reads through `_cypher_number`.
    // `_cypher_to_float64` turned a string or a duration into NULL here, so a
    // FOLD `SUM` over them summed to 0.
    match (actual_dt, target_dt) {
        (DataType::LargeBinary, DataType::Float64) => wrap_cypher_number(expr, schema),
        // Read the integer exactly (a float truncates). Reading a Float64
        // first rounded every integer above 2^53.
        (DataType::LargeBinary, DataType::Int64) => {
            let udf = Arc::new(super::df_udfs::cypher_integer_udf());
            let config = Arc::new(datafusion::common::config::ConfigOptions::default());
            Arc::new(
                datafusion::physical_expr::ScalarFunctionExpr::try_new(
                    udf,
                    vec![expr],
                    schema,
                    config,
                )
                .expect("CypherIntegerUdf accepts Any(1) signature"),
            )
        }
        (actual, DataType::Float64) if !actual.is_numeric() && actual != &DataType::Null => {
            wrap_cypher_number(expr, schema)
        }
        // Standard Arrow casts (Int64→Float64, Float64→Int64, etc.)
        _ => Arc::new(CastExpr::new(expr, target_dt.clone(), None)),
    }
}

/// Wrap a physical expression with the `_cypher_number` UDF.
fn wrap_cypher_number(
    expr: Arc<dyn datafusion::physical_expr::PhysicalExpr>,
    schema: &arrow_schema::Schema,
) -> Arc<dyn datafusion::physical_expr::PhysicalExpr> {
    let udf = Arc::new(super::df_udfs::cypher_number_udf());
    let config = Arc::new(datafusion::common::config::ConfigOptions::default());
    Arc::new(
        datafusion::physical_expr::ScalarFunctionExpr::try_new(udf, vec![expr], schema, config)
            .expect("CypherNumberUdf accepts Any(1) signature"),
    )
}

/// Strip structural projection columns from a physical plan that conflict with
/// derived scan column names.
///
/// Graph scans add `named_struct` columns for node/edge variables (e.g., column `a`
/// of type `Struct{_vid, _labels, _all_props}`). When CrossJoined with a derived scan
/// that also has a column `a` (UInt64 VID), the duplicate name causes ambiguous
/// column resolution. This function removes ONLY those Struct-typed columns whose
/// names collide with derived scan columns, preserving non-conflicting struct columns
/// (like edge structs) that are needed for typed property access.
fn strip_conflicting_structural_columns(
    input: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    derived_col_names: &HashSet<&str>,
) -> anyhow::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
    use datafusion::physical_plan::projection::ProjectionExec;

    let schema = input.schema();
    let proj_exprs: Vec<(Arc<dyn datafusion::physical_expr::PhysicalExpr>, String)> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| {
            // Remove Struct columns whose names conflict with derived scan columns.
            !(matches!(f.data_type(), arrow_schema::DataType::Struct(_))
                && derived_col_names.contains(f.name().as_str()))
        })
        .map(|(i, f)| {
            let col: Arc<dyn datafusion::physical_expr::PhysicalExpr> = Arc::new(
                datafusion::physical_expr::expressions::Column::new(f.name(), i),
            );
            (col, f.name().clone())
        })
        .collect();

    if proj_exprs.len() == schema.fields().len() {
        // No conflicting structural columns
        return Ok(input);
    }

    Ok(Arc::new(ProjectionExec::try_new(proj_exprs, input)?))
}

fn resolve_column_indices(
    schema: &arrow_schema::SchemaRef,
    column_names: &[String],
) -> anyhow::Result<Vec<usize>> {
    column_names
        .iter()
        .map(|name| {
            schema
                .index_of(name)
                .map_err(|_| anyhow::anyhow!("Column '{}' not found in schema", name))
        })
        .collect()
}

/// Resolve BEST BY criteria from `(Expr, ascending)` pairs to `SortCriterion` values.
///
/// Each is a column of `schema` by its exact name; the Locy planner projects a
/// criterion that is not one of the YIELD columns.
fn resolve_best_by_criteria(
    schema: &arrow_schema::SchemaRef,
    criteria: &[(Expr, bool)],
) -> anyhow::Result<Vec<super::df_graph::locy_best_by::SortCriterion>> {
    criteria
        .iter()
        .map(|(expr, ascending)| {
            let Expr::Variable(column) = expr else {
                return Err(anyhow::anyhow!(
                    "a BEST BY criterion is no column of its input"
                ));
            };
            let col_index = schema
                .index_of(column)
                .map_err(|_| anyhow::anyhow!("BEST BY column '{column}' not found"))?;
            Ok(super::df_graph::locy_best_by::SortCriterion {
                col_index,
                column: column.clone(),
                ascending: *ascending,
                nulls_first: false, // NULLS LAST is Locy default
            })
        })
        .collect()
}

/// Resolve fold bindings from `(output_name, aggregate_expr)` to `FoldBinding` values.
///
/// Normalizes grammar aliases to canonical names and resolves each aggregate
/// against `plugin_registry` so the runtime engine receives a pre-bound
/// [`uni_plugin::traits::locy::LocyAggregate`] trait object.
fn resolve_fold_bindings(
    schema: &arrow_schema::SchemaRef,
    fold_bindings: &[(String, Expr)],
    plugin_registry: &uni_plugin::PluginRegistry,
) -> anyhow::Result<Vec<super::df_graph::locy_fold::FoldBinding>> {
    use super::df_graph::locy_fold::resolve_locy_aggregate;
    fold_bindings
        .iter()
        .map(|(output_name, expr)| {
            // Parse aggregate expression: FunctionCall { name, args }
            match expr {
                Expr::FunctionCall {
                    name,
                    args,
                    distinct,
                    ..
                } => {
                    let upper = name.to_uppercase();
                    let is_count = matches!(upper.as_str(), "COUNT" | "MCOUNT");

                    // `COUNT(*)` is the zero-argument count too.
                    let counts_rows =
                        args.is_empty() || matches!(args.as_slice(), [Expr::Wildcard]);
                    let canonical: smol_str::SmolStr = if is_count && counts_rows {
                        smol_str::SmolStr::new_static("COUNTALL")
                    } else {
                        match upper.as_str() {
                            "SUM" => smol_str::SmolStr::new_static("SUM"),
                            // Its own aggregate: numbers only, where `SUM`
                            // also adds durations. As `SUM` it read every
                            // Cypher value as a float to refuse a duration.
                            "MSUM" => smol_str::SmolStr::new_static("MSUM"),
                            "COUNT" | "MCOUNT" => smol_str::SmolStr::new_static("COUNT"),
                            "MAX" | "MMAX" => smol_str::SmolStr::new_static("MAX"),
                            "MIN" | "MMIN" => smol_str::SmolStr::new_static("MIN"),
                            "AVG" => smol_str::SmolStr::new_static("AVG"),
                            "COLLECT" => smol_str::SmolStr::new_static("COLLECT"),
                            "MNOR" => smol_str::SmolStr::new_static("MNOR"),
                            "MPROD" => smol_str::SmolStr::new_static("MPROD"),
                            // Plugin-namespaced custom aggregate (dotted
                            // name, e.g. `myplugin.MYAGG`): pass through raw
                            // so `resolve_locy_aggregate` resolves it by
                            // namespace. Bare unknown names remain errors.
                            _ if name.contains('.') => smol_str::SmolStr::new(name.as_str()),
                            other => {
                                return Err(anyhow::anyhow!(
                                    "Unsupported FOLD aggregate function: {}",
                                    other
                                ));
                            }
                        }
                    };

                    let entry = resolve_locy_aggregate(plugin_registry, canonical.as_str())
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "Locy aggregate '{canonical}' is not registered in the plugin registry"
                            )
                        })?;
                    let aggregate = Arc::clone(&entry.aggregate);

                    // COUNTALL has no input column.
                    if canonical.as_str() == "COUNTALL" {
                        return Ok(super::df_graph::locy_fold::FoldBinding {
                            output_name: output_name.clone(),
                            name: canonical,
                            aggregate,
                            input_col_index: 0,
                            input_col_name: None,
                            distinct: false,
                        });
                    }

                    // The LocyProject aliases the aggregate input expression to the
                    // fold output name, so look up the output name in the schema.
                    let input_col_index = schema
                        .index_of(output_name)
                        .or_else(|_| {
                            // Fallback: try the raw argument column name
                            let col_name = match args.first() {
                                Some(Expr::Variable(name)) => Some(name.clone()),
                                Some(Expr::Property(base, prop)) => {
                                    if let Expr::Variable(var) = base.as_ref() {
                                        Some(format!("{}.{}", var, prop))
                                    } else {
                                        None
                                    }
                                }
                                _ => None,
                            };
                            col_name
                                .and_then(|n| schema.index_of(&n).ok())
                                .ok_or_else(|| {
                                    arrow_schema::ArrowError::SchemaError(format!(
                                        "FOLD column '{}' not found",
                                        output_name
                                    ))
                                })
                        })
                        .map_err(|_| anyhow::anyhow!("FOLD column '{}' not found", output_name))?;
                    Ok(super::df_graph::locy_fold::FoldBinding {
                        output_name: output_name.clone(),
                        name: canonical,
                        aggregate,
                        input_col_index,
                        input_col_name: Some(output_name.clone()),
                        distinct: *distinct,
                    })
                }
                _ => Err(anyhow::anyhow!(
                    "FOLD binding must be an aggregate function call"
                )),
            }
        })
        .collect()
}

/// Resolve WITH-passthrough markers, narrowing forwarded entity variables.
///
/// Computes the narrowable (Node/Edge) variables from the plan and delegates to
/// [`reconcile_passthrough_properties`]. See issue #134 family.
fn apply_passthrough_reconciliation(
    plan: &LogicalPlan,
    properties: &mut HashMap<String, HashSet<String>>,
) {
    let narrowable: HashSet<String> = variable_kinds_anywhere(plan)
        .into_iter()
        .filter(|(_, k)| matches!(k, VariableKind::Node | VariableKind::Edge))
        .map(|(v, _)| v)
        .collect();
    reconcile_passthrough_properties(plan, properties, &narrowable);
}

/// The kind of every variable bound anywhere in `plan`, names a projection
/// drops included; the outermost binding of a name wins.
///
/// For the passes that keep one entry per name for the whole statement (property
/// requirements). [`collect_variable_kinds`] answers for one point of the plan:
/// the names visible above it.
pub(crate) fn variable_kinds_anywhere(plan: &LogicalPlan) -> HashMap<String, VariableKind> {
    let mut kinds = HashMap::new();
    collect_variable_kinds(plan, &mut kinds);
    let mut pending = vec![plan];
    while let Some(plan) = pending.pop() {
        // Each projection is walked to its end. A statement out of time gets
        // the names found so far, and planning refuses it at its first node.
        if uni_common::statement_limits::check().is_err() {
            break;
        }
        match plan {
            LogicalPlan::Project { input, .. } => {
                let mut below = HashMap::new();
                collect_variable_kinds(input, &mut below);
                for (name, kind) in below {
                    kinds.entry(name).or_insert(kind);
                }
                pending.push(input);
            }
            // The body is planned on its own, with a map of its own.
            LogicalPlan::SubqueryCall { input, .. } => pending.push(input),
            other => pending.extend(other.children()),
        }
    }
    kinds
}

/// Recursively collect variable kinds (node, edge, path) from a LogicalPlan.
///
/// This information is used by the expression translator to resolve bare variable
/// references to their identity columns (e.g., `n` → `n._vid` for nodes).
/// Prefix of the columns `EndpointHydrateExec` appends.
pub(crate) const ENDPOINT_COLUMN_PREFIX: &str = "_endpoint.";

/// The outer requirements on the nodes a node-yielding procedure sub-plan
/// binds, or `None` when `subquery` is not such a call.
///
/// Looks through the wrappers a `CALL … YIELD … WHERE` adds. Every node yield
/// is listed, with no requirement when the query reads nothing from it, so the
/// sub-plan is still planned (and typed) as a node.
fn node_yield_subplan_properties(
    subquery: &LogicalPlan,
    all_properties: &HashMap<String, HashSet<String>>,
) -> Option<HashMap<String, HashSet<String>>> {
    use crate::query::df_graph::procedure_call::{
        is_node_yield_procedure_static, map_yield_to_canonical,
    };
    match subquery {
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Distinct { input } => node_yield_subplan_properties(input, all_properties),
        LogicalPlan::ProcedureCall {
            procedure_name,
            yield_items,
            ..
        } if is_node_yield_procedure_static(procedure_name) => Some(
            yield_items
                .iter()
                .filter(|(name, _)| map_yield_to_canonical(name) == "node")
                .map(|(name, alias)| {
                    let var = alias.as_ref().unwrap_or(name);
                    (
                        var.clone(),
                        all_properties.get(var).cloned().unwrap_or_default(),
                    )
                })
                .collect(),
        ),
        _ => None,
    }
}

/// Collect the relationship variables named by `startNode(x)` / `endNode(x)`.
///
/// Only a bare variable argument is collected. `startNode(<expr>)` has no column
/// to read endpoints from, so there is nothing to hydrate and the call keeps
/// whatever behaviour it had.
fn collect_endpoint_relationships(expr: &Expr, out: &mut Vec<String>) {
    if let Expr::FunctionCall { name, args, .. } = expr {
        let upper = name.to_uppercase();
        if (upper == "STARTNODE" || upper == "ENDNODE")
            && let Some(Expr::Variable(rel)) = args.first()
            && !out.contains(rel)
        {
            out.push(rel.clone());
        }
    }
    // `[r IN rels | startNode(r).id]` names `r`, which is a loop variable and
    // never a column. What has to be hydrated is the *list* it iterates, so the
    // per-element endpoints can be carried into the comprehension's inner batch
    // alongside the element itself.
    if let Expr::ListComprehension {
        variable,
        list,
        where_clause,
        map_expr,
    } = expr
        && let Some(list_var) = crate::query::df_graph::endpoint_hydrate::endpoint_list_column(list)
    {
        let mut inner = Vec::new();
        collect_endpoint_relationships(map_expr, &mut inner);
        if let Some(w) = where_clause {
            collect_endpoint_relationships(w, &mut inner);
        }
        if inner.contains(variable) && !out.iter().any(|o| o == list_var) {
            out.push(list_var.to_string());
        }
    }
    expr.for_each_child(&mut |child| collect_endpoint_relationships(child, out));
}

/// Rewrite an entity-to-entity equi-join key pair to their identity columns.
///
/// Returns `None` when the pair is anything else — a property, a literal, a
/// non-entity variable, or two entities of different kinds — leaving the
/// caller's original expressions untouched. Node/node joins on `_vid` and
/// edge/edge on `_eid`, mirroring `compile_binary_op_dispatch`, which does the
/// same rewrite for a comparison it can see whole.
///
/// The kinds come from each side's own context because that is all an equi-join
/// has: the pair is split before compilation, so the left compiler never learns
/// what the right side is.
fn identity_join_key(
    left: &Expr,
    right: &Expr,
    left_ctx: &TranslationContext,
    right_ctx: &TranslationContext,
) -> Option<(Expr, Expr)> {
    let (Expr::Variable(lv), Expr::Variable(rv)) = (left, right) else {
        return None;
    };
    let id_prop = match (
        left_ctx.variable_kinds.get(lv)?,
        right_ctx.variable_kinds.get(rv)?,
    ) {
        (VariableKind::Node, VariableKind::Node) => "_vid",
        (VariableKind::Edge, VariableKind::Edge) => "_eid",
        _ => return None,
    };
    Some((
        Expr::Property(Box::new(left.clone()), id_prop.to_string()),
        Expr::Property(Box::new(right.clone()), id_prop.to_string()),
    ))
}

pub(crate) fn collect_variable_kinds(
    plan: &LogicalPlan,
    kinds: &mut HashMap<String, VariableKind>,
) {
    match plan {
        // Phase 5b followup: recurse into the wrapped node so the
        // wrapped operator's variable still gets collected.
        LogicalPlan::FusedIndexScanWrapped { inner, .. }
        | LogicalPlan::MultiplicityInsensitive { input: inner }
        | LogicalPlan::DropColumns { input: inner, .. } => {
            collect_variable_kinds(inner, kinds);
        }
        // An unbound import is a single parameter value, as an aliased
        // projection of anything but a variable is (see `Project` below).
        LogicalPlan::OuterRow { variables } => {
            for v in variables {
                let kind = match v.kind {
                    ImportKind::Node => VariableKind::Node,
                    ImportKind::Edge => VariableKind::Edge,
                    ImportKind::Parameter => VariableKind::Opaque,
                };
                kinds.insert(v.name.clone(), kind);
            }
        }
        LogicalPlan::Scan { variable, .. }
        | LogicalPlan::FusedIndexScan { variable, .. }
        | LogicalPlan::ExtIdLookup { variable, .. }
        | LogicalPlan::ScanAll { variable, .. }
        | LogicalPlan::ScanMainByLabels { variable, .. }
        | LogicalPlan::VectorKnn { variable, .. } => {
            kinds.insert(variable.clone(), VariableKind::Node);
        }
        LogicalPlan::Traverse {
            input,
            source_variable,
            target_variable,
            step_variable,
            path_variable,
            is_variable_length,
            ..
        }
        | LogicalPlan::TraverseMainByType {
            input,
            source_variable,
            target_variable,
            step_variable,
            path_variable,
            is_variable_length,
            ..
        } => {
            collect_variable_kinds(input, kinds);
            // The target's columns are produced *here*, so the traversal is
            // authoritative for it. The source is only consumed — whatever bound
            // it below stays authoritative, or this would overwrite an `UNWIND`
            // rebinding with a `Node` whose columns do not exist.
            kinds
                .entry(source_variable.clone())
                .or_insert(VariableKind::Node);
            kinds.insert(target_variable.clone(), VariableKind::Node);
            if let Some(sv) = step_variable {
                kinds.insert(sv.clone(), VariableKind::edge_for(*is_variable_length));
            }
            if let Some(pv) = path_variable {
                kinds.insert(pv.clone(), VariableKind::Path);
            }
            // A quantified pattern's inner variables are group variables: list
            // columns, resolved as bare columns rather than `_vid` / `_eid`.
            if let LogicalPlan::Traverse {
                qpp_steps: Some(steps),
                qpp_inner_source,
                ..
            } = plan
            {
                let step_names: Vec<(Option<String>, Option<String>)> = steps
                    .iter()
                    .map(|s| (s.edge_variable.clone(), s.target_variable.clone()))
                    .collect();
                for b in crate::query::df_graph::nfa::qpp_group_bindings(
                    qpp_inner_source.as_deref(),
                    &step_names,
                ) {
                    kinds.insert(
                        b.name,
                        match b.kind {
                            crate::query::df_graph::nfa::QppGroupKind::Node => {
                                VariableKind::NodeList
                            }
                            crate::query::df_graph::nfa::QppGroupKind::Edge => {
                                VariableKind::EdgeList
                            }
                        },
                    );
                }
            }
        }
        LogicalPlan::ShortestPath {
            input,
            source_variable,
            target_variable,
            path_variable,
            step_variable,
            ..
        }
        | LogicalPlan::AllShortestPaths {
            input,
            source_variable,
            target_variable,
            path_variable,
            step_variable,
            ..
        } => {
            collect_variable_kinds(input, kinds);
            kinds.insert(source_variable.clone(), VariableKind::Node);
            kinds.insert(target_variable.clone(), VariableKind::Node);
            kinds.insert(path_variable.clone(), VariableKind::Path);
            if let Some(sv) = step_variable {
                // Always a list: the pattern is variable-length by construction.
                kinds.insert(sv.clone(), VariableKind::EdgeList);
            }
        }
        LogicalPlan::QuantifiedPattern {
            input,
            pattern_plan,
            path_variable,
            start_variable,
            binding_variable,
            ..
        } => {
            collect_variable_kinds(input, kinds);
            collect_variable_kinds(pattern_plan, kinds);
            kinds.insert(start_variable.clone(), VariableKind::Node);
            kinds.insert(binding_variable.clone(), VariableKind::Node);
            if let Some(pv) = path_variable {
                kinds.insert(pv.clone(), VariableKind::Path);
            }
        }
        LogicalPlan::BindZeroLengthPath {
            input,
            node_variable,
            path_variable,
        } => {
            collect_variable_kinds(input, kinds);
            kinds.insert(node_variable.clone(), VariableKind::Node);
            kinds.insert(path_variable.clone(), VariableKind::Path);
        }
        LogicalPlan::BindPath {
            input,
            node_variables,
            edge_variables,
            path_variable,
            ..
        } => {
            collect_variable_kinds(input, kinds);
            for nv in node_variables {
                kinds.insert(nv.clone(), VariableKind::Node);
            }
            for ev in edge_variables {
                kinds.insert(ev.clone(), VariableKind::Edge);
            }
            kinds.insert(path_variable.clone(), VariableKind::Path);
        }
        // Wrapper nodes: recurse into input(s)
        // A projection rebinds its aliases, as UNWIND does (below): after
        // `WITH b AS a`, `a` is whatever `b` was, and after `WITH r.w AS a` it is
        // a plain value — not the node a scan bound to `a` further down. Read
        // from the input's own bindings, so a swap (`WITH b AS a, a AS b`) reads
        // each source before either is overwritten, and a name it drops is not
        // taken for the entity it was when a later clause binds it again.
        LogicalPlan::Project { input, projections } => {
            let mut below = HashMap::new();
            collect_variable_kinds(input, &mut below);
            for (expr, alias) in projections {
                match (expr, alias) {
                    (Expr::Variable(src), alias) => {
                        if let Some(kind) = below.get(src) {
                            kinds.insert(alias.as_ref().unwrap_or(src).clone(), *kind);
                        }
                    }
                    (_, Some(alias)) => {
                        kinds.insert(alias.clone(), VariableKind::Opaque);
                    }
                    (_, None) => {}
                }
            }
            // A projection of single columns (`n.g AS "n.g"`, below a window)
            // passes on that property of `n` though not `n` itself. Above a
            // grouping it names the column `n.g`, not the property.
            for (expr, alias) in projections {
                let entity = match expr {
                    Expr::Property(base, _) => match base.as_ref() {
                        Expr::Variable(entity) => entity.as_str(),
                        _ => continue,
                    },
                    Expr::Variable(column) if !below.contains_key(column) => {
                        let is_entity = |name: &str| below.contains_key(name);
                        match crate::query::df_expr::split_column(column, is_entity) {
                            Some((entity, _)) => entity,
                            None => continue,
                        }
                    }
                    _ => continue,
                };
                if alias.as_ref().is_none_or(|a| *a == expr.column_name())
                    && let Some(kind) = below.get(entity)
                    && !projections
                        .iter()
                        .any(|(_, a)| a.as_deref() == Some(entity))
                {
                    kinds.entry(entity.to_owned()).or_insert(*kind);
                }
            }
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Create { input, .. }
        | LogicalPlan::CreateBatch { input, .. }
        | LogicalPlan::Merge { input, .. }
        | LogicalPlan::Set { input, .. }
        | LogicalPlan::Remove { input, .. }
        | LogicalPlan::Delete { input, .. }
        | LogicalPlan::Foreach { input, .. }
        | LogicalPlan::SubqueryCall { input, .. } => {
            collect_variable_kinds(input, kinds);
        }
        // The appended columns are scalars: a flag, a count or a list.
        LogicalPlan::SubqueryJoin { input, spec } => {
            collect_variable_kinds(input, kinds);
            for out in &spec.outputs {
                kinds.insert(out.column.clone(), VariableKind::Opaque);
            }
        }
        // UNWIND *rebinds* its variable; it is not a pass-through for that name.
        // The element it binds is a single CypherValue column, with none of the
        // `{var}._vid` / `{var}.{prop}` columns a scan produces — so when the
        // alias shadows a scan variable below (`... collect(friend) AS friends
        // UNWIND friends AS friend`), leaving the scan's `Node` kind in place made
        // every consumer above reach for columns that are not in the schema.
        //
        // Rebinding is correctly scoped: `translation_context_for_plan` is built
        // from each operator's own input, so expressions *below* the UNWIND still
        // see the scan binding.
        LogicalPlan::Unwind {
            input, variable, ..
        } => {
            collect_variable_kinds(input, kinds);
            kinds.insert(variable.clone(), VariableKind::Opaque);
        }
        LogicalPlan::Union { left, right, .. } | LogicalPlan::CrossJoin { left, right, .. } => {
            collect_variable_kinds(left, kinds);
            collect_variable_kinds(right, kinds);
        }
        LogicalPlan::Apply {
            input, subquery, ..
        } => {
            collect_variable_kinds(input, kinds);
            collect_variable_kinds(subquery, kinds);
        }
        LogicalPlan::RecursiveCTE {
            initial, recursive, ..
        } => {
            collect_variable_kinds(initial, kinds);
            collect_variable_kinds(recursive, kinds);
        }
        LogicalPlan::Explain { plan } => {
            collect_variable_kinds(plan, kinds);
        }
        LogicalPlan::ProcedureCall {
            procedure_name,
            yield_items,
            ..
        } => {
            use crate::query::df_graph::procedure_call::{
                is_node_yield_procedure_static, map_yield_to_canonical,
            };
            for (name, alias) in yield_items {
                let var = alias.as_ref().unwrap_or(name);
                if is_node_yield_procedure_static(procedure_name.as_str()) {
                    let canonical = map_yield_to_canonical(name);
                    if canonical == "node" {
                        kinds.insert(var.clone(), VariableKind::Node);
                    }
                    // Scalar yields (distance, score, vid) don't need VariableKind
                }
                // For schema procedures, yields are all scalars — no entry needed
            }
        }
        // Locy operators — no variable kinds to collect
        LogicalPlan::LocyProgram { .. }
        | LogicalPlan::LocyFold { .. }
        | LogicalPlan::LocyBestBy { .. }
        | LogicalPlan::LocyPriority { .. }
        | LogicalPlan::LocyDerivedScan { .. }
        | LogicalPlan::LocyProject { .. }
        | LogicalPlan::LocyModelInvoke { .. }
        | LogicalPlan::LocyGenerate { .. } => {}
        // Leaf nodes with no variables or not applicable
        LogicalPlan::Empty
        | LogicalPlan::CreateVectorIndex { .. }
        | LogicalPlan::CreateSparseIndex { .. }
        | LogicalPlan::CreateInvertedIndex { .. }
        | LogicalPlan::CreateFullTextIndex { .. }
        | LogicalPlan::CreateScalarIndex { .. }
        | LogicalPlan::CreateJsonFtsIndex { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::ShowIndexes { .. }
        | LogicalPlan::Backup { .. }
        | LogicalPlan::ShowDatabase
        | LogicalPlan::ShowConfig
        | LogicalPlan::ShowStatistics
        | LogicalPlan::Vacuum
        | LogicalPlan::Checkpoint
        | LogicalPlan::CopyTo { .. }
        | LogicalPlan::CopyFrom { .. }
        | LogicalPlan::CreateLabel(_)
        | LogicalPlan::CreateEdgeType(_)
        | LogicalPlan::AlterLabel(_)
        | LogicalPlan::AlterEdgeType(_)
        | LogicalPlan::DropLabel(_)
        | LogicalPlan::DropEdgeType(_)
        | LogicalPlan::CreateConstraint(_)
        | LogicalPlan::DropConstraint(_)
        | LogicalPlan::ShowConstraints(_) => {}
    }
}

/// Collect node variable names from CREATE/MERGE patterns for startNode/endNode UDFs.
///
/// These hints are used alongside `variable_kinds` to identify node variables
/// in mutation contexts for startNode/endNode resolution.
fn collect_mutation_node_hints(plan: &LogicalPlan, hints: &mut Vec<String>) {
    match plan {
        LogicalPlan::Create { input, pattern } => {
            collect_node_names_from_pattern(pattern, hints);
            collect_mutation_node_hints(input, hints);
        }
        LogicalPlan::CreateBatch { input, patterns } => {
            for pattern in patterns {
                collect_node_names_from_pattern(pattern, hints);
            }
            collect_mutation_node_hints(input, hints);
        }
        LogicalPlan::Merge { input, pattern, .. } => {
            collect_node_names_from_pattern(pattern, hints);
            collect_mutation_node_hints(input, hints);
        }
        // For all other nodes, recurse into inputs
        LogicalPlan::Traverse { input, .. }
        | LogicalPlan::TraverseMainByType { input, .. }
        | LogicalPlan::MultiplicityInsensitive { input }
        | LogicalPlan::DropColumns { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Unwind { input, .. }
        | LogicalPlan::Set { input, .. }
        | LogicalPlan::Remove { input, .. }
        | LogicalPlan::Delete { input, .. }
        | LogicalPlan::Foreach { input, .. }
        | LogicalPlan::SubqueryCall { input, .. }
        | LogicalPlan::SubqueryJoin { input, .. }
        | LogicalPlan::ShortestPath { input, .. }
        | LogicalPlan::AllShortestPaths { input, .. }
        | LogicalPlan::QuantifiedPattern { input, .. }
        | LogicalPlan::BindZeroLengthPath { input, .. }
        | LogicalPlan::BindPath { input, .. } => {
            collect_mutation_node_hints(input, hints);
        }
        LogicalPlan::Union { left, right, .. } | LogicalPlan::CrossJoin { left, right, .. } => {
            collect_mutation_node_hints(left, hints);
            collect_mutation_node_hints(right, hints);
        }
        LogicalPlan::Apply {
            input, subquery, ..
        } => {
            collect_mutation_node_hints(input, hints);
            collect_mutation_node_hints(subquery, hints);
        }
        LogicalPlan::RecursiveCTE {
            initial, recursive, ..
        } => {
            collect_mutation_node_hints(initial, hints);
            collect_mutation_node_hints(recursive, hints);
        }
        LogicalPlan::Explain { plan } => {
            collect_mutation_node_hints(plan, hints);
        }
        // Leaf nodes hold no CREATE/MERGE pattern (those are wrapper nodes,
        // recursed above). Exhaustive — no `_ => {}` — so a new variant must be
        // classified here rather than silently skipped (the #131 bug class).
        LogicalPlan::Scan { .. }
        | LogicalPlan::ScanAll { .. }
        | LogicalPlan::ScanMainByLabels { .. }
        | LogicalPlan::ExtIdLookup { .. }
        | LogicalPlan::FusedIndexScan { .. }
        | LogicalPlan::FusedIndexScanWrapped { .. }
        | LogicalPlan::VectorKnn { .. }
        | LogicalPlan::ProcedureCall { .. }
        | LogicalPlan::LocyProgram { .. }
        | LogicalPlan::LocyFold { .. }
        | LogicalPlan::LocyBestBy { .. }
        | LogicalPlan::LocyPriority { .. }
        | LogicalPlan::LocyDerivedScan { .. }
        | LogicalPlan::LocyProject { .. }
        | LogicalPlan::LocyModelInvoke { .. }
        | LogicalPlan::LocyGenerate { .. }
        | LogicalPlan::Empty
        | LogicalPlan::OuterRow { .. }
        | LogicalPlan::CreateVectorIndex { .. }
        | LogicalPlan::CreateSparseIndex { .. }
        | LogicalPlan::CreateInvertedIndex { .. }
        | LogicalPlan::CreateFullTextIndex { .. }
        | LogicalPlan::CreateScalarIndex { .. }
        | LogicalPlan::CreateJsonFtsIndex { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::ShowIndexes { .. }
        | LogicalPlan::Backup { .. }
        | LogicalPlan::ShowDatabase
        | LogicalPlan::ShowConfig
        | LogicalPlan::ShowStatistics
        | LogicalPlan::Vacuum
        | LogicalPlan::Checkpoint
        | LogicalPlan::CopyTo { .. }
        | LogicalPlan::CopyFrom { .. }
        | LogicalPlan::CreateLabel(_)
        | LogicalPlan::CreateEdgeType(_)
        | LogicalPlan::AlterLabel(_)
        | LogicalPlan::AlterEdgeType(_)
        | LogicalPlan::DropLabel(_)
        | LogicalPlan::DropEdgeType(_)
        | LogicalPlan::CreateConstraint(_)
        | LogicalPlan::DropConstraint(_)
        | LogicalPlan::ShowConstraints(_) => {}
    }
}

/// Extract node variable names from a single Cypher pattern.
fn collect_node_names_from_pattern(pattern: &Pattern, hints: &mut Vec<String>) {
    for path in &pattern.paths {
        for element in &path.elements {
            match element {
                PatternElement::Node(n) => {
                    if let Some(ref v) = n.variable
                        && !hints.contains(v)
                    {
                        hints.push(v.clone());
                    }
                }
                PatternElement::Parenthesized { pattern, .. } => {
                    let sub = Pattern {
                        paths: vec![pattern.as_ref().clone()],
                    };
                    collect_node_names_from_pattern(&sub, hints);
                }
                _ => {}
            }
        }
    }
}

/// Collect edge (relationship) variable names from CREATE/MERGE patterns.
///
/// Used by `id()` to resolve edge identity as `_eid` instead of `_vid`.
fn collect_mutation_edge_hints(plan: &LogicalPlan, hints: &mut Vec<String>) {
    match plan {
        LogicalPlan::Create { input, pattern } | LogicalPlan::Merge { input, pattern, .. } => {
            collect_edge_names_from_pattern(pattern, hints);
            collect_mutation_edge_hints(input, hints);
        }
        LogicalPlan::CreateBatch { input, patterns } => {
            for pattern in patterns {
                collect_edge_names_from_pattern(pattern, hints);
            }
            collect_mutation_edge_hints(input, hints);
        }
        // For all other nodes, recurse into inputs
        LogicalPlan::Traverse { input, .. }
        | LogicalPlan::TraverseMainByType { input, .. }
        | LogicalPlan::MultiplicityInsensitive { input }
        | LogicalPlan::DropColumns { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Unwind { input, .. }
        | LogicalPlan::Set { input, .. }
        | LogicalPlan::Remove { input, .. }
        | LogicalPlan::Delete { input, .. }
        | LogicalPlan::Foreach { input, .. }
        | LogicalPlan::SubqueryCall { input, .. }
        | LogicalPlan::SubqueryJoin { input, .. }
        | LogicalPlan::ShortestPath { input, .. }
        | LogicalPlan::AllShortestPaths { input, .. }
        | LogicalPlan::QuantifiedPattern { input, .. }
        | LogicalPlan::BindZeroLengthPath { input, .. }
        | LogicalPlan::BindPath { input, .. } => {
            collect_mutation_edge_hints(input, hints);
        }
        LogicalPlan::Union { left, right, .. } | LogicalPlan::CrossJoin { left, right, .. } => {
            collect_mutation_edge_hints(left, hints);
            collect_mutation_edge_hints(right, hints);
        }
        LogicalPlan::Apply {
            input, subquery, ..
        } => {
            collect_mutation_edge_hints(input, hints);
            collect_mutation_edge_hints(subquery, hints);
        }
        LogicalPlan::RecursiveCTE {
            initial, recursive, ..
        } => {
            collect_mutation_edge_hints(initial, hints);
            collect_mutation_edge_hints(recursive, hints);
        }
        LogicalPlan::Explain { plan } => {
            collect_mutation_edge_hints(plan, hints);
        }
        // Leaf nodes hold no CREATE/MERGE pattern (those are wrapper nodes,
        // recursed above). Exhaustive — no `_ => {}` — so a new variant must be
        // classified here rather than silently skipped (the #131 bug class).
        LogicalPlan::Scan { .. }
        | LogicalPlan::ScanAll { .. }
        | LogicalPlan::ScanMainByLabels { .. }
        | LogicalPlan::ExtIdLookup { .. }
        | LogicalPlan::FusedIndexScan { .. }
        | LogicalPlan::FusedIndexScanWrapped { .. }
        | LogicalPlan::VectorKnn { .. }
        | LogicalPlan::ProcedureCall { .. }
        | LogicalPlan::LocyProgram { .. }
        | LogicalPlan::LocyFold { .. }
        | LogicalPlan::LocyBestBy { .. }
        | LogicalPlan::LocyPriority { .. }
        | LogicalPlan::LocyDerivedScan { .. }
        | LogicalPlan::LocyProject { .. }
        | LogicalPlan::LocyModelInvoke { .. }
        | LogicalPlan::LocyGenerate { .. }
        | LogicalPlan::Empty
        | LogicalPlan::OuterRow { .. }
        | LogicalPlan::CreateVectorIndex { .. }
        | LogicalPlan::CreateSparseIndex { .. }
        | LogicalPlan::CreateInvertedIndex { .. }
        | LogicalPlan::CreateFullTextIndex { .. }
        | LogicalPlan::CreateScalarIndex { .. }
        | LogicalPlan::CreateJsonFtsIndex { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::ShowIndexes { .. }
        | LogicalPlan::Backup { .. }
        | LogicalPlan::ShowDatabase
        | LogicalPlan::ShowConfig
        | LogicalPlan::ShowStatistics
        | LogicalPlan::Vacuum
        | LogicalPlan::Checkpoint
        | LogicalPlan::CopyTo { .. }
        | LogicalPlan::CopyFrom { .. }
        | LogicalPlan::CreateLabel(_)
        | LogicalPlan::CreateEdgeType(_)
        | LogicalPlan::AlterLabel(_)
        | LogicalPlan::AlterEdgeType(_)
        | LogicalPlan::DropLabel(_)
        | LogicalPlan::DropEdgeType(_)
        | LogicalPlan::CreateConstraint(_)
        | LogicalPlan::DropConstraint(_)
        | LogicalPlan::ShowConstraints(_) => {}
    }
}

/// Extract edge (relationship) variable names from a single Cypher pattern.
fn collect_edge_names_from_pattern(pattern: &Pattern, hints: &mut Vec<String>) {
    for path in &pattern.paths {
        for element in &path.elements {
            match element {
                PatternElement::Relationship(r) => {
                    if let Some(ref v) = r.variable
                        && !hints.contains(v)
                    {
                        hints.push(v.clone());
                    }
                }
                PatternElement::Parenthesized { pattern, .. } => {
                    let sub = Pattern {
                        paths: vec![pattern.as_ref().clone()],
                    };
                    collect_edge_names_from_pattern(&sub, hints);
                }
                _ => {}
            }
        }
    }
}

/// Convert AST Direction to adjacency cache Direction.
fn convert_direction(ast_dir: AstDirection) -> Direction {
    match ast_dir {
        AstDirection::Outgoing => Direction::Outgoing,
        AstDirection::Incoming => Direction::Incoming,
        AstDirection::Both => Direction::Both,
    }
}

/// Clean VLP target property list derived from planner property collection.
///
/// Removes the wildcard sentinel `"*"` (not a real property), and ensures
/// `_all_props` is loaded when wildcard/non-schema properties require it.
fn sanitize_vlp_target_properties(
    mut properties: Vec<String>,
    target_has_wildcard: bool,
    target_label_props: Option<&HashSet<String>>,
) -> Vec<String> {
    properties.retain(|p| p != "*");

    // A wildcard needs `_all_props` whether or not named properties survived
    // it. `resolve_properties` has already expanded `"*"` into the label's full
    // declared set, so requiring `properties.is_empty()` here meant a label
    // that declares anything never got `_all_props` -- and schemaless
    // properties, which live only in the overflow blob that `_all_props`
    // carries, were dropped from every whole-entity VLP result. `RETURN n`
    // over `(h)-[:R*1..2]->(n)` returned the declared columns and silently lost
    // the rest, where the same match at fixed length returned all of them.
    // This is the single-hop rule at the `target_has_wildcard` site in
    // `plan_traverse_main_by_type`, which never carried the extra condition.
    if target_has_wildcard && !properties.iter().any(|p| p == "_all_props") {
        properties.push("_all_props".to_string());
    }

    let has_non_schema_props = properties.iter().any(|p| {
        p != "_all_props"
            && p != "overflow_json"
            && !uni_common::core::schema::is_reserved_property_name(p)
            && !target_label_props.is_some_and(|props| props.contains(p))
    });
    if has_non_schema_props && !properties.iter().any(|p| p == "_all_props") {
        properties.push("_all_props".to_string());
    }

    properties
}

// ---------------------------------------------------------------------------
// Issue #53: helpers for the CrossJoin+Filter → HashJoinExec optimization.
// ---------------------------------------------------------------------------

/// Classification of a Filter predicate sitting above a CrossJoin, used to
/// decide whether (and how) to rewrite it as a HashJoin.
struct JoinPredicateClassification {
    /// Equi-join conditions: each `(left_expr, right_expr)` pair has
    /// `left_expr` referencing only LEFT-side variables and `right_expr`
    /// referencing only RIGHT-side variables.
    equi_pairs: Vec<(Expr, Expr)>,
    /// Conjuncts referencing ONLY left-side variables. Pushed into a Filter
    /// wrapped around the LEFT subtree before planning.
    left_only: Vec<Expr>,
    /// Conjuncts referencing ONLY right-side variables. Pushed into a Filter
    /// wrapped around the RIGHT subtree before planning.
    right_only: Vec<Expr>,
    /// Conjuncts referencing both sides but NOT in equi-join form. Applied as
    /// a post-join FilterExec.
    residual: Option<Expr>,
}

/// Walk a LogicalPlan subtree and collect all variable names produced by it
/// (Scans, Unwind targets, Traverse targets, etc.). Used to classify which
/// side of a CrossJoin a predicate's variables belong to, and to tell
/// upstream-bound variables apart from freshly-created ones in CREATE+SET fusion.
pub(crate) fn collect_plan_variables(plan: &LogicalPlan) -> HashSet<String> {
    let mut out = HashSet::new();
    collect_plan_variables_into(plan, &mut out);
    out
}

/// Insert a node variable plus its flat `{var}._vid` column.
///
/// Registering `{var}._vid` lets an equi-join key written in the baked
/// `var._vid` form (Locy IS-ref node keys) match this side exactly — and,
/// crucially, a side that only carries a bare *scalar* column of the same name
/// (e.g. a derived-relation KEY column) does NOT, so the classifier never
/// confuses a node `b._vid` with a derived scalar `b` (issue #131).
fn insert_node_var(variable: &str, out: &mut HashSet<String>) {
    out.insert(variable.to_string());
    out.insert(format!("{variable}._vid"));
}

/// Collect the output variable/column names a plan exposes.
///
/// Only names visible above the plan: a `Project` hides what it does not pass
/// on. `MATCH (c:C), (a:A) WITH a MATCH (c:X) WHERE c.x = c.y` read `c` as a
/// variable of both sides of its join while the dropped one was listed.
///
/// This MUST stay in lockstep with [`collect_variable_kinds`]: every variant
/// that binds a name there must bind it here, or an equi-join over that
/// operator silently degrades to a quadratic `CrossJoinExec` because
/// `classify_join_predicate` cannot see the column (the root cause of #131,
/// where `LocyDerivedScan` was the missing variant). The match is intentionally
/// exhaustive — do NOT add a `_ => {}` arm; a new `LogicalPlan` variant should
/// fail to compile here until it is classified as binding or non-binding.
fn collect_plan_variables_into(plan: &LogicalPlan, out: &mut HashSet<String>) {
    match plan {
        // Wrapped scan: recurse so the inner scan's variable is still collected.
        LogicalPlan::FusedIndexScanWrapped { inner, .. }
        | LogicalPlan::MultiplicityInsensitive { input: inner } => {
            collect_plan_variables_into(inner, out);
        }
        LogicalPlan::DropColumns { input, unread } => {
            out.extend(
                collect_plan_variables(input)
                    .into_iter()
                    .filter(|name| !unread.drops_variable(name)),
            );
        }
        // Leaf node scans — each binds one node variable (+ `_vid`).
        LogicalPlan::Scan { variable, .. }
        | LogicalPlan::FusedIndexScan { variable, .. }
        | LogicalPlan::ExtIdLookup { variable, .. }
        | LogicalPlan::ScanAll { variable, .. }
        | LogicalPlan::ScanMainByLabels { variable, .. }
        | LogicalPlan::VectorKnn { variable, .. } => {
            insert_node_var(variable, out);
        }
        LogicalPlan::Traverse {
            input,
            source_variable,
            target_variable,
            step_variable,
            path_variable,
            ..
        }
        | LogicalPlan::TraverseMainByType {
            input,
            source_variable,
            target_variable,
            step_variable,
            path_variable,
            ..
        } => {
            collect_plan_variables_into(input, out);
            insert_node_var(source_variable, out);
            insert_node_var(target_variable, out);
            if let Some(s) = step_variable {
                out.insert(s.clone());
            }
            if let Some(p) = path_variable {
                out.insert(p.clone());
            }
        }
        LogicalPlan::ShortestPath {
            input,
            source_variable,
            target_variable,
            path_variable,
            ..
        }
        | LogicalPlan::AllShortestPaths {
            input,
            source_variable,
            target_variable,
            path_variable,
            ..
        } => {
            collect_plan_variables_into(input, out);
            insert_node_var(source_variable, out);
            insert_node_var(target_variable, out);
            out.insert(path_variable.clone());
        }
        LogicalPlan::QuantifiedPattern {
            input,
            pattern_plan,
            path_variable,
            start_variable,
            binding_variable,
            ..
        } => {
            collect_plan_variables_into(input, out);
            collect_plan_variables_into(pattern_plan, out);
            insert_node_var(start_variable, out);
            insert_node_var(binding_variable, out);
            if let Some(p) = path_variable {
                out.insert(p.clone());
            }
        }
        LogicalPlan::BindZeroLengthPath {
            input,
            node_variable,
            path_variable,
        } => {
            collect_plan_variables_into(input, out);
            insert_node_var(node_variable, out);
            out.insert(path_variable.clone());
        }
        LogicalPlan::BindPath {
            input,
            node_variables,
            edge_variables,
            path_variable,
            ..
        } => {
            collect_plan_variables_into(input, out);
            for nv in node_variables {
                insert_node_var(nv, out);
            }
            for ev in edge_variables {
                out.insert(ev.clone());
            }
            out.insert(path_variable.clone());
        }
        LogicalPlan::Unwind {
            input, variable, ..
        } => {
            out.insert(variable.clone());
            collect_plan_variables_into(input, out);
        }
        LogicalPlan::OuterRow { variables } => {
            for v in variables {
                match v.kind {
                    ImportKind::Node => insert_node_var(&v.name, out),
                    ImportKind::Edge | ImportKind::Parameter => {
                        out.insert(v.name.clone());
                    }
                }
            }
        }
        // Wrapper nodes — pass their input's variables through.
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Create { input, .. }
        | LogicalPlan::CreateBatch { input, .. }
        | LogicalPlan::Merge { input, .. }
        | LogicalPlan::Set { input, .. }
        | LogicalPlan::Remove { input, .. }
        | LogicalPlan::Delete { input, .. }
        | LogicalPlan::Foreach { input, .. } => {
            collect_plan_variables_into(input, out);
        }
        LogicalPlan::Project { input, projections } => {
            let below = collect_plan_variables(input);
            for (expr, alias) in projections {
                let name = alias.clone().unwrap_or_else(|| expr.column_name());
                if matches!(expr, Expr::Variable(v) if below.contains(&format!("{v}._vid"))) {
                    insert_node_var(&name, out);
                } else {
                    out.insert(name);
                }
            }
        }
        // The body's own variables stay inside it; what it returns does not.
        LogicalPlan::SubqueryCall {
            input, subquery, ..
        } => {
            collect_plan_variables_into(input, out);
            out.extend(crate::query::planner::projection_columns(subquery).unwrap_or_default());
        }
        LogicalPlan::SubqueryJoin { input, spec } => {
            collect_plan_variables_into(input, out);
            for output in &spec.outputs {
                out.insert(output.column.clone());
            }
        }
        LogicalPlan::Union { left, right, .. } | LogicalPlan::CrossJoin { left, right } => {
            collect_plan_variables_into(left, out);
            collect_plan_variables_into(right, out);
        }
        LogicalPlan::Apply {
            input, subquery, ..
        } => {
            collect_plan_variables_into(input, out);
            collect_plan_variables_into(subquery, out);
        }
        LogicalPlan::RecursiveCTE {
            initial, recursive, ..
        } => {
            collect_plan_variables_into(initial, out);
            collect_plan_variables_into(recursive, out);
        }
        LogicalPlan::Explain { plan } => {
            collect_plan_variables_into(plan, out);
        }
        LogicalPlan::ProcedureCall {
            procedure_name,
            yield_items,
            ..
        } => {
            use crate::query::df_graph::procedure_call::{
                is_node_yield_procedure_static, map_yield_to_canonical,
            };
            for (name, alias) in yield_items {
                let var = alias.as_ref().unwrap_or(name);
                if is_node_yield_procedure_static(procedure_name.as_str())
                    && map_yield_to_canonical(name) == "node"
                {
                    insert_node_var(var, out);
                } else {
                    out.insert(var.clone());
                }
            }
        }
        // A Locy derived-relation scan (the right side of a positive IS-ref
        // CrossJoin) exposes its rule's yield columns by name (KEY/value
        // columns, e.g. `it`, `sup`, `b`). They must be visible here so that
        // `classify_join_predicate` recognizes the IS-ref equality conjuncts
        // (`it._vid = it`) as cross-side equi-pairs and lets
        // `try_plan_cross_join_as_hash_join` recover a HashJoinExec — without
        // this, the join stays a quadratic CrossJoinExec (issue #131).
        LogicalPlan::LocyDerivedScan { schema, .. } => {
            for f in schema.fields() {
                out.insert(f.name().clone());
            }
        }
        // Locy program/post-fixpoint operators expose no user-join-keyable
        // variables here (their bindings are evaluated row-wise inside the
        // fixpoint/SLG executor, never as a DataFusion CrossJoin). Mirrors the
        // `{}` arm in `collect_variable_kinds`.
        LogicalPlan::LocyProgram { .. }
        | LogicalPlan::LocyFold { .. }
        | LogicalPlan::LocyBestBy { .. }
        | LogicalPlan::LocyPriority { .. }
        | LogicalPlan::LocyProject { .. }
        | LogicalPlan::LocyModelInvoke { .. }
        | LogicalPlan::LocyGenerate { .. } => {}
        // Leaf nodes / DDL / admin statements bind no variables.
        LogicalPlan::Empty
        | LogicalPlan::CreateVectorIndex { .. }
        | LogicalPlan::CreateSparseIndex { .. }
        | LogicalPlan::CreateInvertedIndex { .. }
        | LogicalPlan::CreateFullTextIndex { .. }
        | LogicalPlan::CreateScalarIndex { .. }
        | LogicalPlan::CreateJsonFtsIndex { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::ShowIndexes { .. }
        | LogicalPlan::Backup { .. }
        | LogicalPlan::ShowDatabase
        | LogicalPlan::ShowConfig
        | LogicalPlan::ShowStatistics
        | LogicalPlan::Vacuum
        | LogicalPlan::Checkpoint
        | LogicalPlan::CopyTo { .. }
        | LogicalPlan::CopyFrom { .. }
        | LogicalPlan::CreateLabel(_)
        | LogicalPlan::CreateEdgeType(_)
        | LogicalPlan::AlterLabel(_)
        | LogicalPlan::AlterEdgeType(_)
        | LogicalPlan::DropLabel(_)
        | LogicalPlan::DropEdgeType(_)
        | LogicalPlan::CreateConstraint(_)
        | LogicalPlan::DropConstraint(_)
        | LogicalPlan::ShowConstraints(_) => {}
    }
}

/// The variables of either input of a join that `expr` may read.
///
/// `None` when it surely reads a variable that neither input is known to bind:
/// no side can evaluate it then, and it must stay above the join.
///
/// What a pattern predicate, a subquery or a pattern comprehension reads
/// counts. With the plain names of a conjunct alone, `NOT (m)-[:R]->()` read
/// nothing and was evaluated once per joined pair (#330), and
/// `b.k = 5 OR size([(a)-[:R]->(q) | q]) = 1` read `b` alone: it was pushed to
/// the side of `b`, where `a` was a new variable of the pattern.
fn join_reads(
    expr: &Expr,
    left: &HashSet<String>,
    right: &HashSet<String>,
) -> Option<HashSet<String>> {
    fn names_unknown(expr: &Expr, known: &dyn Fn(&str) -> bool) -> bool {
        // A pattern predicate binds nothing: each name in it is a read.
        if let Expr::Exists {
            query,
            from_pattern_predicate: true,
        } = expr
        {
            return pattern_predicate_variables(query)
                .is_none_or(|names| names.iter().any(|name| !known(name)));
        }
        match expr {
            Expr::UnaryOp { expr, .. } => names_unknown(expr, known),
            Expr::BinaryOp { left, right, .. } => {
                names_unknown(left, known) || names_unknown(right, known)
            }
            other => unbound_name(other, known).is_some(),
        }
    }
    let known = |name: &str| left.contains(name) || right.contains(name);
    if names_unknown(expr, &known) {
        return None;
    }
    let scope = left.union(right).map(String::as_str);
    let reads = reads_of(expr, scope).into_iter().map(str::to_string);
    Some(reads.collect())
}

/// Whether `conjunct` is `[NOT] EXISTS { … }` written as a subquery (not a
/// bare pattern predicate): the only conjunct `try_plan_exists_as_join` can
/// rewrite, so a filter without one is not a candidate.
fn is_exists_subquery_conjunct(conjunct: &Expr) -> bool {
    let inner = match conjunct {
        Expr::UnaryOp {
            op: uni_cypher::ast::UnaryOp::Not,
            expr,
        } => expr.as_ref(),
        other => other,
    };
    matches!(
        inner,
        Expr::Exists {
            from_pattern_predicate: false,
            ..
        }
    )
}

/// Whether `[NOT] EXISTS` may be planned as a join
/// (`HybridPhysicalPlanner::try_plan_exists_as_join`). On unless
/// `UNI_EXISTS_JOIN=0`, which keeps every subquery on the per-row path: a
/// switch for comparing the two, not a tuning knob.
fn exists_join_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("UNI_EXISTS_JOIN").map_or(true, |v| v != "0"))
}

/// A conjunct `[NOT] EXISTS { MATCH pattern WHERE p }` that can be a join.
struct ExistsJoinShape<'a> {
    /// The body's pattern: plain nodes binding new variables.
    pattern: &'a uni_cypher::ast::Pattern,
    /// The conjuncts of `p` reading body variables only.
    body_only: Vec<Expr>,
    /// The conjuncts of `p` reading both a body and an outer variable.
    condition: Vec<Expr>,
    /// Whether the conjunct is negated.
    anti: bool,
}

/// `conjunct` as an [`ExistsJoinShape`], `outer` being the variables in scope
/// around it; `None` when it is not one (see
/// `HybridPhysicalPlanner::try_plan_exists_as_join` for what is accepted).
fn exists_join_shape<'a>(
    conjunct: &'a Expr,
    outer: &HashSet<String>,
) -> Option<ExistsJoinShape<'a>> {
    use uni_cypher::ast::{Clause, Query, UnaryOp};
    fn holds_subquery(expr: &Expr) -> bool {
        if matches!(
            expr,
            Expr::Exists { .. }
                | Expr::CountSubquery(_)
                | Expr::CollectSubquery(_)
                | Expr::PatternComprehension { .. }
        ) {
            return true;
        }
        let mut found = false;
        expr.for_each_child(&mut |child| found = found || holds_subquery(child));
        found
    }
    let (exists, anti) = match conjunct {
        Expr::UnaryOp {
            op: UnaryOp::Not,
            expr,
        } => (expr.as_ref(), true),
        other => (other, false),
    };
    let Expr::Exists {
        query,
        from_pattern_predicate: false,
    } = exists
    else {
        return None;
    };
    let Query::Single(statement) = query.as_ref() else {
        return None;
    };
    let [Clause::Match(m)] = statement.clauses.as_slice() else {
        return None;
    };
    if m.optional {
        return None;
    }
    let predicate = m.where_clause.as_ref()?;
    let mut body: HashSet<String> = HashSet::new();
    for path in &m.pattern.paths {
        if path.variable.is_some() || path.shortest_path_mode.is_some() {
            return None;
        }
        let [PatternElement::Node(node)] = path.elements.as_slice() else {
            return None;
        };
        if node.properties.is_some() || node.where_clause.is_some() {
            return None;
        }
        let variable = node.variable.as_ref()?;
        if outer.contains(variable) || !body.insert(variable.clone()) {
            return None;
        }
    }
    let mut body_only = Vec::new();
    let mut condition = Vec::new();
    for conjunct in split_and_conjuncts(predicate) {
        let variables = join_reads(&conjunct, &body, outer)?;
        if variables.is_subset(&body) {
            if variables.is_empty() {
                return None;
            }
            body_only.push(conjunct);
        } else if variables.is_disjoint(&body) || holds_subquery(&conjunct) {
            return None;
        } else {
            condition.push(conjunct);
        }
    }
    if condition.is_empty() {
        return None;
    }
    Some(ExistsJoinShape {
        pattern: &m.pattern,
        body_only,
        condition,
        anti,
    })
}

/// The variables a pattern predicate's pattern names: its nodes, relationships
/// and paths. A pattern predicate binds nothing new, so each is a variable of
/// the enclosing scope.
///
/// `None` for anything but one plain `MATCH` of nodes and relationships with
/// no property map and no inline `WHERE`: those hold expressions, which could
/// read further variables.
fn pattern_predicate_variables(query: &uni_cypher::ast::Query) -> Option<HashSet<String>> {
    use uni_cypher::ast::{Clause, Query};
    let Query::Single(statement) = query else {
        return None;
    };
    let [Clause::Match(m)] = statement.clauses.as_slice() else {
        return None;
    };
    if m.where_clause.is_some() {
        return None;
    }
    let mut out = HashSet::new();
    for path in &m.pattern.paths {
        out.extend(path.variable.clone());
        for element in &path.elements {
            let (variable, properties, filter) = match element {
                PatternElement::Node(n) => (&n.variable, &n.properties, &n.where_clause),
                PatternElement::Relationship(r) => (&r.variable, &r.properties, &r.where_clause),
                PatternElement::Parenthesized { .. } => return None,
            };
            if properties.is_some() || filter.is_some() {
                return None;
            }
            out.extend(variable.clone());
        }
    }
    Some(out)
}

/// Split a predicate at top-level AND-conjuncts.
fn split_and_conjuncts(predicate: &Expr) -> Vec<Expr> {
    use uni_cypher::ast::BinaryOp;
    let mut out = Vec::new();
    fn walk(e: &Expr, out: &mut Vec<Expr>) {
        if let Expr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
        } = e
        {
            walk(left, out);
            walk(right, out);
        } else {
            out.push(e.clone());
        }
    }
    walk(predicate, &mut out);
    out
}

/// AND-combine multiple expressions into one (or None for empty input).
fn and_combine(exprs: Vec<Expr>) -> Option<Expr> {
    use uni_cypher::ast::BinaryOp;
    let mut iter = exprs.into_iter();
    let first = iter.next()?;
    Some(iter.fold(first, |acc, e| Expr::BinaryOp {
        left: Box::new(acc),
        op: BinaryOp::And,
        right: Box::new(e),
    }))
}

/// Classify each AND-conjunct of `predicate` according to which side(s) of a
/// CrossJoin its variables come from.
fn classify_join_predicate(
    predicate: &Expr,
    left_vars: &HashSet<String>,
    right_vars: &HashSet<String>,
) -> JoinPredicateClassification {
    use uni_cypher::ast::BinaryOp;

    let mut equi_pairs = Vec::new();
    let mut left_only = Vec::new();
    let mut right_only = Vec::new();
    let mut residual_parts: Vec<Expr> = Vec::new();

    for conjunct in split_and_conjuncts(predicate) {
        // `a.k < rand()` is drawn for each pair, not once for each row of a side.
        if crate::query::planner::is_unrepeatable(&conjunct) {
            residual_parts.push(conjunct);
            continue;
        }
        // Try equi-join: BinaryOp::Eq with one side referencing only left vars
        // and the other only right vars.
        if let Expr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
        } = &conjunct
        {
            let within = |reads: &Option<HashSet<String>>, side: &HashSet<String>| {
                reads
                    .as_ref()
                    .is_some_and(|names| !names.is_empty() && names.is_subset(side))
            };
            let lv = join_reads(left, left_vars, right_vars);
            let rv = join_reads(right, left_vars, right_vars);
            let l_in_left = within(&lv, left_vars);
            let r_in_right = within(&rv, right_vars);
            let l_in_right = within(&lv, right_vars);
            let r_in_left = within(&rv, left_vars);
            if l_in_left && r_in_right {
                equi_pairs.push(((**left).clone(), (**right).clone()));
                continue;
            }
            if l_in_right && r_in_left {
                equi_pairs.push(((**right).clone(), (**left).clone()));
                continue;
            }
        }

        // Not an equi-join — classify by which sides its variables belong to.
        // A conjunct whose variables cannot all be named stays above the join.
        let Some(vars) = join_reads(&conjunct, left_vars, right_vars) else {
            residual_parts.push(conjunct);
            continue;
        };
        // All of them, on that side alone: a side cannot evaluate a conjunct
        // that also reads a name neither side is known to bind.
        if !vars.is_empty() && vars.is_subset(left_vars) && vars.is_disjoint(right_vars) {
            left_only.push(conjunct);
        } else if !vars.is_empty() && vars.is_subset(right_vars) && vars.is_disjoint(left_vars) {
            right_only.push(conjunct);
        } else {
            // Both sides (mixed-non-equi), neither (constant) or unknown.
            residual_parts.push(conjunct);
        }
    }

    JoinPredicateClassification {
        equi_pairs,
        left_only,
        right_only,
        residual: and_combine(residual_parts),
    }
}

/// Maximum static UNWIND list size for IN-list scan pushdown. Beyond this,
/// the cost of injecting a giant `IN` filter outweighs the savings vs. the
/// HashJoin alone, so we skip the pushdown.
const MAX_UNWIND_IN_PUSHDOWN_VALUES: usize = 10_000;

/// Convert a `uni_common::Value` primitive into a `CypherLiteral` for use in
/// AST `Expr::List` items. Returns `None` for non-primitive Values (lists,
/// maps, nodes, etc.) — those don't make sense as `IN` list elements anyway.
/// One-shot `tracing::warn!` when a literal-list UNWIND that *looks* like
/// it should be pushable to a scan-side IN-list filter fails one of the
/// content gates (missing field, non-literal value at field, oversized
/// list). Surfaces the gap so diagnostic users and CI catch "I wrote an
/// inlined UNWIND for a test and got silent full-scan" patterns; in
/// production these would have pushed if rewritten as `UNWIND $param AS u`.
///
/// Deduped via a single `AtomicBool` to avoid log spam on long-running
/// processes; one warning per process across all reasons.
fn warn_unpushable_unwind_once(reason: &'static str) {
    use std::sync::atomic::{AtomicBool, Ordering};
    static WARNED: AtomicBool = AtomicBool::new(false);
    if WARNED.swap(true, Ordering::Relaxed) {
        return;
    }
    tracing::warn!(
        target: "uni_query::cross_join_in_pushdown",
        reason,
        "Inlined UNWIND of map literals failed pushdown — falling back \
         to FilterExec over a full scan. Rewrite as `UNWIND $param AS u` \
         with the param bound as a List<Map<...>> to guarantee pushdown."
    );
}

fn value_to_cypher_literal(v: &uni_common::Value) -> Option<CypherLiteral> {
    use uni_common::Value;
    match v {
        Value::Null => Some(CypherLiteral::Null),
        Value::Bool(b) => Some(CypherLiteral::Bool(*b)),
        Value::Int(n) => Some(CypherLiteral::Integer(*n)),
        Value::Float(f) => Some(CypherLiteral::Float(*f)),
        Value::String(s) => Some(CypherLiteral::String(s.clone())),
        _ => None,
    }
}

/// Walk a logical-plan subtree looking for `LogicalPlan::Unwind { variable, expr, .. }`
/// where `variable == target_var`, and return the bound list of values **if**
/// the UNWIND source is statically resolvable at plan time:
///
/// - `Expr::List(items)` where every item is an `Expr::Literal(_)` → use them directly.
/// - `Expr::Parameter(name)` where `params[name]` is `Value::List(...)` → convert
///   each primitive element into an `Expr::Literal`.
///
/// Returns `None` for any other source (sub-MATCH, correlated, runtime-only),
/// or when the list contains non-primitive values, or exceeds
/// `MAX_UNWIND_IN_PUSHDOWN_VALUES`.
/// Walk a chain of UNWIND/Filter/Project/CrossJoin nodes looking for the
/// `Unwind` binding `target_var`. When found, `extract` is invoked on that
/// UNWIND's source expression; the first `Some` result wins.
///
/// Both `extract_static_unwind_values` and `extract_static_unwind_field_values`
/// share this traversal — they differ only in what `extract` returns.
/// Touching the set of recognized plan nodes (e.g. adding `Distinct`) only
/// needs to happen here.
fn walk_static_unwind_chain<F, T>(
    plan: &LogicalPlan,
    target_var: &str,
    extract: &mut F,
) -> Option<T>
where
    F: FnMut(&Expr) -> Option<T>,
{
    match plan {
        LogicalPlan::Unwind {
            input,
            expr,
            variable,
        } if variable == target_var => extract(expr),
        // Single-input plan nodes: recurse into the input.
        LogicalPlan::Filter { input, .. } | LogicalPlan::Unwind { input, .. } => {
            walk_static_unwind_chain(input, target_var, extract)
        }
        // Only for a name the projection passes on: after `WITH x + 1 AS x` the
        // list below holds the values of another variable.
        LogicalPlan::Project { input, projections }
            if crate::query::planner::passes_on(projections, target_var) =>
        {
            walk_static_unwind_chain(input, target_var, extract)
        }
        // CrossJoin: search both subtrees. The UNWIND of `target_var` lives in
        // exactly one side; the other returns None.
        LogicalPlan::CrossJoin { left, right } => {
            walk_static_unwind_chain(left, target_var, extract)
                .or_else(|| walk_static_unwind_chain(right, target_var, extract))
        }
        _ => None,
    }
}

fn extract_static_unwind_values(
    plan: &LogicalPlan,
    target_var: &str,
    params: &uni_common::Params,
) -> Option<Vec<Expr>> {
    walk_static_unwind_chain(plan, target_var, &mut |expr| {
        materialize_unwind_source(expr, params)
    })
}

/// Variant of [`extract_static_unwind_values`] that projects a named `field`
/// out of each map element in the UNWIND source. See issue #55 (PR #4).
fn extract_static_unwind_field_values(
    plan: &LogicalPlan,
    target_var: &str,
    field: &str,
    params: &uni_common::Params,
) -> Option<Vec<Expr>> {
    walk_static_unwind_chain(plan, target_var, &mut |expr| {
        materialize_unwind_source_field(expr, params, field)
    })
}

/// Materialize a UNWIND source `Expr` into a vec of literal `Expr`s if possible.
fn materialize_unwind_source(expr: &Expr, params: &uni_common::Params) -> Option<Vec<Expr>> {
    match expr {
        Expr::List(items) => {
            if items.len() > MAX_UNWIND_IN_PUSHDOWN_VALUES {
                return None;
            }
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    Expr::Literal(_) => out.push(item.clone()),
                    _ => return None,
                }
            }
            Some(out)
        }
        Expr::Parameter(name) => match params.get(name)? {
            uni_common::Value::List(values) => {
                if values.len() > MAX_UNWIND_IN_PUSHDOWN_VALUES {
                    return None;
                }
                let mut out = Vec::with_capacity(values.len());
                for v in values {
                    out.push(Expr::Literal(value_to_cypher_literal(v)?));
                }
                Some(out)
            }
            _ => None,
        },
        _ => None,
    }
}

/// Materialize a UNWIND source `Expr` into a vec of literal `Expr`s, projecting
/// `field` out of each map element. Handles the common case where the UNWIND
/// source is a list of maps and we want to push down on a specific field —
/// e.g. `UNWIND $edges AS e ... WHERE id(a) = e.src` with `$edges` bound to
/// `List<Map<src, dst>>` returns the list of `src` values as literals.
///
/// Returns `None` if the source isn't a statically-resolvable list of maps
/// or any element lacks `field` or has a non-primitive value at `field`.
/// See issue #55 (PR #4).
fn materialize_unwind_source_field(
    expr: &Expr,
    params: &uni_common::Params,
    field: &str,
) -> Option<Vec<Expr>> {
    match expr {
        Expr::List(items) => {
            if items.len() > MAX_UNWIND_IN_PUSHDOWN_VALUES {
                warn_unpushable_unwind_once("UNWIND list exceeds MAX_UNWIND_IN_PUSHDOWN_VALUES");
                return None;
            }
            // Inlined map literals at plan time: each item must be an
            // `Expr::Map(entries)` whose entry at `field` is itself an
            // `Expr::Literal(_)`. Extract the literals directly — we
            // already have them as Expr, no Value↔Literal conversion
            // needed (unlike the Parameter branch below).
            //
            // Non-map items return None silently (they're a type
            // mismatch the planner will flag elsewhere). Maps with a
            // missing or non-literal value at `field` emit a one-shot
            // warn — those shapes would have pushed if rewritten as
            // `UNWIND $param AS u` (where parameter resolution makes
            // every value a primitive Value).
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let entries = match item {
                    Expr::Map(entries) => entries,
                    _ => return None,
                };
                let Some((_, value_expr)) = entries.iter().find(|(k, _)| k == field) else {
                    warn_unpushable_unwind_once(
                        "UNWIND map literal is missing the field referenced by the join predicate",
                    );
                    return None;
                };
                let Expr::Literal(_) = value_expr else {
                    warn_unpushable_unwind_once(
                        "UNWIND map literal has a non-literal value at the joined field \
                         (e.g., a parameter or function call) — substitute with a literal \
                         or rewrite as `UNWIND $param AS u` with the param bound at runtime",
                    );
                    return None;
                };
                out.push(value_expr.clone());
            }
            Some(out)
        }
        Expr::Parameter(name) => match params.get(name)? {
            uni_common::Value::List(values) => {
                if values.len() > MAX_UNWIND_IN_PUSHDOWN_VALUES {
                    return None;
                }
                let mut out = Vec::with_capacity(values.len());
                for v in values {
                    let map = match v {
                        uni_common::Value::Map(m) => m,
                        _ => return None,
                    };
                    let inner = map.get(field)?;
                    out.push(Expr::Literal(value_to_cypher_literal(inner)?));
                }
                Some(out)
            }
            _ => None,
        },
        _ => None,
    }
}

/// If `unwind_side_expr` is bound to a variable produced by a static UNWIND
/// in `unwind_subplan`, and `scan_side_expr` is a property of a scan variable,
/// build an `Expr::In { expr: scan_side_expr, list: [literals...] }` to inject
/// as a scan-side filter. Returns `None` if any condition fails.
///
/// Accepts two forms on the unwind side:
/// - `Variable(v)` — direct list element (e.g. `UNWIND $names AS n ... = n`).
/// - `Property(Variable(v), _)` — list of maps (e.g. `UNWIND $rows AS r ... = r.k`).
///   Property form requires the parameter list to be a list of `Value::Map`s,
///   so we conservatively skip it here (the materializer rejects non-primitive
///   values anyway).
fn build_in_pushdown(
    unwind_side_expr: &Expr,
    scan_side_expr: &Expr,
    unwind_subplan: &LogicalPlan,
    params: &uni_common::Params,
) -> Option<Expr> {
    // Identify the UNWIND variable (and optional field) on the unwind side.
    let (unwind_var, field) = match unwind_side_expr {
        Expr::Variable(v) => (v.as_str(), None),
        Expr::Property(box_var, f) => match box_var.as_ref() {
            Expr::Variable(v) => (v.as_str(), Some(f.as_str())),
            _ => {
                tracing::debug!(
                    target: "uni_query::cross_join_in_pushdown",
                    reason = "unwind side Property inner is not Variable",
                    "build_in_pushdown rejected"
                );
                return None;
            }
        },
        _ => {
            tracing::debug!(
                target: "uni_query::cross_join_in_pushdown",
                reason = "unwind side is not Variable or Property",
                unwind_kind = std::any::type_name_of_val(&unwind_side_expr),
                "build_in_pushdown rejected"
            );
            return None;
        }
    };

    // Scan side must be `Property(Variable(_), _)` so that `is_pushable`
    // (which accepts `Property(Variable(scan_var), prop)` on the LHS of an IN)
    // will push the filter into the scan.
    let Expr::Property(scan_box_var, _scan_field) = scan_side_expr else {
        tracing::debug!(
            target: "uni_query::cross_join_in_pushdown",
            reason = "scan side is not Property",
            "build_in_pushdown rejected"
        );
        return None;
    };
    if !matches!(scan_box_var.as_ref(), Expr::Variable(_)) {
        tracing::debug!(
            target: "uni_query::cross_join_in_pushdown",
            reason = "scan side Property inner is not Variable",
            "build_in_pushdown rejected"
        );
        return None;
    }

    // Resolve the IN-list values from the UNWIND source. The two cases are:
    //   * `UNWIND $list AS e ... = e`           → primitive list at $list
    //   * `UNWIND $list AS e ... = e.field`     → list of maps at $list,
    //                                              project `field` per element
    let values = match field {
        None => match extract_static_unwind_values(unwind_subplan, unwind_var, params) {
            Some(v) => v,
            None => {
                tracing::debug!(
                    target: "uni_query::cross_join_in_pushdown",
                    reason = "extract_static_unwind_values returned None",
                    unwind_var,
                    "build_in_pushdown rejected"
                );
                return None;
            }
        },
        Some(f) => {
            match extract_static_unwind_field_values(unwind_subplan, unwind_var, f, params) {
                Some(v) => v,
                None => {
                    tracing::debug!(
                        target: "uni_query::cross_join_in_pushdown",
                        reason = "extract_static_unwind_field_values returned None \
                                  (UNWIND source is not Expr::Parameter, or param is not \
                                  Value::List<Value::Map>, or a map element lacks field, \
                                  or list size exceeded MAX_UNWIND_IN_PUSHDOWN_VALUES)",
                        unwind_var,
                        field = f,
                        "build_in_pushdown rejected"
                    );
                    return None;
                }
            }
        }
    };
    if values.is_empty() {
        tracing::debug!(
            target: "uni_query::cross_join_in_pushdown",
            reason = "extracted value list is empty",
            unwind_var,
            ?field,
            "build_in_pushdown rejected"
        );
        return None;
    }

    tracing::debug!(
        target: "uni_query::cross_join_in_pushdown",
        unwind_var,
        ?field,
        values_count = values.len(),
        "build_in_pushdown extracted IN-list"
    );
    Some(Expr::In {
        expr: Box::new(scan_side_expr.clone()),
        list: Box::new(Expr::List(values)),
    })
}

/// Wrap `plan` with a `LogicalPlan::Filter` AND-combining `filters` if any.
/// Returns true if `expr` is `Property(Variable(_), "_vid")`. Used by
/// [`try_emit_vid_lookup_join`] (issue #55 PR #5) to identify the probe side
/// of an inner-equi-join. `id(x)` is lowered to this shape during AST→
/// logical-plan translation, so we don't need a separate `FunctionCall`
/// arm here.
fn expr_is_vid_property(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Property(inner, prop)
            if prop == "_vid" && matches!(inner.as_ref(), Expr::Variable(_))
    )
}

/// Applies a join side's own conjuncts beneath the join.
///
/// Those a scan can take are merged into it by [`wrap_with_filter`]. A
/// conjunct holding a subquery (a pattern predicate, `EXISTS`, `COUNT {}`), a
/// comprehension or a quantifier cannot be: a scan's filter goes through the
/// DataFusion expression translator, which has none of them. It becomes a `Filter` over the side,
/// which `plan_filter` compiles with the physical expression compiler.
fn filter_join_side(plan: LogicalPlan, filters: &[Expr]) -> LogicalPlan {
    let (custom, plain): (Vec<Expr>, Vec<Expr>) = filters.iter().cloned().partition(
        crate::query::df_graph::expr_compiler::CypherPhysicalExprCompiler::contains_custom_expr,
    );
    let plan = wrap_with_filter(plan, &plain);
    match and_combine(custom) {
        Some(predicate) => LogicalPlan::Filter {
            input: Box::new(plan),
            predicate,
            optional_variables: HashSet::new(),
        },
        None => plan,
    }
}

fn wrap_with_filter(plan: LogicalPlan, filters: &[Expr]) -> LogicalPlan {
    if filters.is_empty() {
        return plan;
    }
    let predicate = and_combine(filters.to_vec()).expect("non-empty filters");
    // Critical for issue #55: when `plan` is a Scan node, we MUST merge the
    // predicate into the Scan's own `filter` field. Wrapping the Scan in a
    // Filter LogicalPlan node would route through `plan_filter`, which builds
    // a FilterExec on top of GraphScanExec — that runs Lance's full-table
    // scan first and only filters in DataFusion afterwards, defeating the
    // pushdown. Merging into Scan.filter lets `plan_scan` /
    // `plan_schemaless_scan` extract the IN-list and push it to Lance.
    match plan {
        LogicalPlan::Scan {
            label_id,
            labels,
            variable,
            filter: existing,
            optional,
        } => LogicalPlan::Scan {
            label_id,
            labels,
            variable,
            filter: merge_filter(existing, predicate),
            optional,
        },
        LogicalPlan::ScanMainByLabels {
            labels,
            variable,
            filter: existing,
            optional,
        } => LogicalPlan::ScanMainByLabels {
            labels,
            variable,
            filter: merge_filter(existing, predicate),
            optional,
        },
        LogicalPlan::ScanAll {
            variable,
            filter: existing,
            optional,
        } => LogicalPlan::ScanAll {
            variable,
            filter: merge_filter(existing, predicate),
            optional,
        },
        // For any other shape (CrossJoin, nested Filter, etc.) keep the
        // historical wrap-in-Filter behavior. plan_internal will recurse and
        // any inner Scan-wrapped subtree will benefit from the merge above.
        other => LogicalPlan::Filter {
            input: Box::new(other),
            predicate,
            optional_variables: HashSet::new(),
        },
    }
}

/// Gives each side of a cross join that is a cross join itself the conjuncts of
/// `predicate` that read nothing else.
///
/// Returns the join and what stays above it. In
/// `MATCH (a), (b) WHERE a.k = e.k AND b.k = e.j` only `b` was joined on its
/// key: the condition on `a` stood above the pairs of every row with every `a`.
fn split_among_joins(join: LogicalPlan, predicate: Expr) -> (LogicalPlan, Option<Expr>) {
    let LogicalPlan::CrossJoin { left, right } = join else {
        return (join, Some(predicate));
    };
    let left_vars = collect_plan_variables(&left);
    let right_vars = collect_plan_variables(&right);
    let mut above = Vec::new();
    let (mut to_left, mut to_right) = (Vec::new(), Vec::new());
    for conjunct in split_and_conjuncts(&predicate) {
        let one = classify_join_predicate(&conjunct, &left_vars, &right_vars);
        if !one.left_only.is_empty() && matches!(*left, LogicalPlan::CrossJoin { .. }) {
            to_left.push(conjunct);
        } else if !one.right_only.is_empty() && matches!(*right, LogicalPlan::CrossJoin { .. }) {
            to_right.push(conjunct);
        } else {
            above.push(conjunct);
        }
    }
    let join = LogicalPlan::CrossJoin {
        left: Box::new(filter_join_side(*left, &to_left)),
        right: Box::new(filter_join_side(*right, &to_right)),
    };
    (join, and_combine(above))
}

/// Orders the scans of a chain of cross joins so that each has a key to be joined
/// on, where `predicate` has one.
///
/// `MATCH (c), (a) WHERE a.k = e.k AND c.k = a.k` pairs every row with every `c`
/// when `c` comes first. A scan without a key at its place waits for the first
/// one that has a key; nothing else moves.
fn order_scans_by_key(join: LogicalPlan, predicate: &Expr) -> LogicalPlan {
    fn is_plain_scan(plan: &LogicalPlan) -> bool {
        matches!(
            plan,
            LogicalPlan::Scan {
                optional: false,
                ..
            } | LogicalPlan::ScanMainByLabels {
                optional: false,
                ..
            } | LogicalPlan::ScanAll {
                optional: false,
                ..
            }
        )
    }
    let mut first = join;
    let mut scans = Vec::new();
    while let LogicalPlan::CrossJoin { left, right } = first {
        if !is_plain_scan(&right) {
            first = LogicalPlan::CrossJoin { left, right };
            break;
        }
        scans.push(*right);
        first = *left;
    }
    scans.reverse();
    let mut bound = collect_plan_variables(&first);
    let mut joined = first;
    while !scans.is_empty() {
        let keyed = scans.iter().position(|scan| {
            let own = collect_plan_variables(scan);
            !classify_join_predicate(predicate, &bound, &own)
                .equi_pairs
                .is_empty()
        });
        let scan = scans.remove(keyed.unwrap_or(0));
        bound.extend(collect_plan_variables(&scan));
        joined = LogicalPlan::CrossJoin {
            left: Box::new(joined),
            right: Box::new(scan),
        };
    }
    joined
}

/// AND-merge an optional existing filter with a new predicate.
///
/// Idempotent: if `existing == predicate`, the existing filter is
/// returned unchanged (no `Expr::BinaryOp(And, X, X)` duplication).
/// This makes the `merge_unwind_in_filters` rewrite pass safely
/// re-runnable and keeps Scan filters minimal across the planner's
/// recursive descent.
fn merge_filter(existing: Option<Expr>, predicate: Expr) -> Option<Expr> {
    match existing {
        Some(prev) if prev == predicate => Some(prev),
        Some(prev) => and_combine(vec![prev, predicate]),
        None => Some(predicate),
    }
}

/// Pre-physical-plan rewrite: walk a [`LogicalPlan`] tree and, at every
/// `Filter(CrossJoin(L, R), pred)` shape, lift IN-list filters extracted
/// from UNWIND-correlated equi-pairs into the appropriate `Scan.filter`
/// field of L or R.
///
/// **Why this lives outside `try_plan_cross_join_as_hash_join`**:
///
/// Historically the merge happened inside `try_plan_cross_join_as_hash_join`
/// before the HashJoin attempt. When join-key type unification failed (e.g.
/// `Utf8 ↔ LargeBinary CV` — see `unify_join_key_types` line ~6995), the
/// function returned `Ok(None)` and the caller (`plan_filter`) re-planned
/// the **original** CrossJoin from scratch, discarding the merged-filter
/// subtrees. The Hash-index pushdown silently vanished.
///
/// Separating the rewrite as an independent logical-plan pass that runs
/// **before** any physical-plan optimization closes that class of bugs at
/// the source: regardless of whether `HashJoinExec`, `VidLookupJoinExec`,
/// or a future optimization succeeds or bails, the scan-side filters are
/// already in the LogicalPlan and propagate to the eventual physical
/// plan via the normal `plan_scan` → `build_indexed_property_pushdown`
/// path.
///
/// **What this pass does NOT do**:
///
///  - It does not push the conjuncts of one side into a scan. The planner
///    places those (`QueryPlanner::place`), and what it leaves is pushed by
///    `try_plan_cross_join_as_hash_join`. It gives a conjunct to a side that is
///    a cross join itself, which is then a join on a key as well
///    ([`split_among_joins`]). That has to come before
///    `drop_unread_columns`, which may put a node between the two.
///  - It does not change a node other than a filter over a cross join. It
///    descends through all of them, whatever their kind.
///
/// **Idempotence**: running the pass twice produces the same result.
/// The IN-list filters merged on the first pass are not equi-join
/// predicates against the (now-already-filtered) subtree's UNWIND, so
/// the second pass extracts nothing new.
fn merge_unwind_in_filters(plan: LogicalPlan, params: &uni_common::Params) -> LogicalPlan {
    match plan {
        // Target shape: Filter wrapping a CrossJoin — try IN-list pushdown.
        LogicalPlan::Filter {
            input,
            predicate,
            optional_variables,
        } if matches!(input.as_ref(), LogicalPlan::CrossJoin { .. }) => {
            // Safe: matches! above guarantees this destructure succeeds.
            let (input, predicate) = if optional_variables.is_empty() {
                split_among_joins(order_scans_by_key(*input, &predicate), predicate)
            } else {
                (*input, Some(predicate))
            };
            let Some(predicate) = predicate else {
                return input.map_children(|child| merge_unwind_in_filters(child, params));
            };
            let LogicalPlan::CrossJoin { left, right } = input else {
                unreachable!("both rewrites keep a cross join a cross join")
            };

            // Recurse into the subtrees first to catch nested CrossJoins.
            let left_rewritten = merge_unwind_in_filters(*left, params);
            let right_rewritten = merge_unwind_in_filters(*right, params);

            let left_vars = collect_plan_variables(&left_rewritten);
            let right_vars = collect_plan_variables(&right_rewritten);
            let cls = classify_join_predicate(&predicate, &left_vars, &right_vars);

            let rebuild_unmodified = |l: LogicalPlan, r: LogicalPlan| LogicalPlan::Filter {
                input: Box::new(LogicalPlan::CrossJoin {
                    left: Box::new(l),
                    right: Box::new(r),
                }),
                predicate: predicate.clone(),
                optional_variables: optional_variables.clone(),
            };

            if cls.equi_pairs.is_empty() {
                return rebuild_unmodified(left_rewritten, right_rewritten);
            }

            // Build IN-list filters for each equi-pair × subtree orientation.
            // See `build_in_pushdown` for the gating; `materialize_unwind_source_*`
            // returns None for shapes we can't statically resolve.
            let mut left_extra_in: Vec<Expr> = Vec::new();
            let mut right_extra_in: Vec<Expr> = Vec::new();
            for (l_expr, r_expr) in &cls.equi_pairs {
                if let Some(in_filter) = build_in_pushdown(l_expr, r_expr, &left_rewritten, params)
                {
                    right_extra_in.push(in_filter);
                    continue;
                }
                if let Some(in_filter) = build_in_pushdown(r_expr, l_expr, &left_rewritten, params)
                {
                    right_extra_in.push(in_filter);
                    continue;
                }
                if let Some(in_filter) = build_in_pushdown(l_expr, r_expr, &right_rewritten, params)
                {
                    left_extra_in.push(in_filter);
                    continue;
                }
                if let Some(in_filter) = build_in_pushdown(r_expr, l_expr, &right_rewritten, params)
                {
                    left_extra_in.push(in_filter);
                }
            }

            tracing::debug!(
                target: "uni_query::cross_join_in_pushdown",
                left_in_filters = left_extra_in.len(),
                right_in_filters = right_extra_in.len(),
                "merge_unwind_in_filters: IN-pushdown result"
            );

            if left_extra_in.is_empty() && right_extra_in.is_empty() {
                return rebuild_unmodified(left_rewritten, right_rewritten);
            }

            let left_merged = wrap_with_filter(left_rewritten, &left_extra_in);
            let right_merged = wrap_with_filter(right_rewritten, &right_extra_in);
            rebuild_unmodified(left_merged, right_merged)
        }
        // Every other node: rewrite its inputs. A subtree is replaced by one
        // with the same rows, which is right below any parent. This was a list
        // of nodes, and a traversal was not on it, so an id looked up before a
        // hop read the whole label.
        other => other.map_children(|child| merge_unwind_in_filters(child, params)),
    }
}

/// Whether an `=` between a `left` and a `right` column can be keyed through
/// `_cypher_join_key`.
///
/// Every pair the key admits is compared again by the original equality, so
/// what matters is that the key is the same for all equal values, which it is
/// for the values themselves, and that some values of the two types are equal:
/// a string never equals a number, and such a pair keeps the cross-join
/// fallback.
fn bucketable(left: &DataType, right: &DataType) -> bool {
    let number = |t: &DataType| {
        matches!(t, DataType::Float32 | DataType::Float64)
            || key_domain(t) == Some(KeyDomain::Integer)
    };
    let zoned = |t: &DataType| {
        uni_common::core::schema::is_datetime_struct(t)
            || uni_common::core::schema::is_time_struct(t)
    };
    let any_value = |t: &DataType| *t == DataType::LargeBinary;
    let keyed = |t: &DataType| any_value(t) || number(t) || zoned(t) || key_domain(t).is_some();
    if any_value(left) || any_value(right) {
        return keyed(left) && keyed(right);
    }
    (number(left) && number(right)) || (zoned(left) && left == right)
}

/// Whether Arrow orders a column of type `dt` as Cypher orders its values.
fn orders_natively(dt: &DataType) -> bool {
    key_domain(dt).is_some() || matches!(dt, DataType::Float32 | DataType::Float64 | DataType::Null)
}

/// The key a window orders `expr` by: rows are peers exactly when their keys
/// are the same.
///
/// # Errors
///
/// Returns an error if the expression's type cannot be determined.
fn window_order_key(
    expr: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
    schema: &Schema,
) -> Result<Arc<dyn datafusion::physical_plan::PhysicalExpr>> {
    let dt = expr.data_type(schema)?;
    Ok(match dt {
        // One bit pattern for each zero and for NaN, which Arrow puts last.
        DataType::Float32 | DataType::Float64 => {
            let udf = Arc::new(crate::query::df_udfs::create_cypher_float_key_udf());
            wrap_with_unary_udf(expr, udf, dt)
        }
        dt if orders_natively(&dt) => expr,
        _ => {
            let udf = Arc::new(crate::query::df_udfs::create_cypher_sort_key_udf());
            wrap_with_unary_udf(expr, udf, DataType::LargeBinary)
        }
    })
}

/// Wrap `expr` with a 1-arg scalar UDF that returns `return_dt`.
fn wrap_with_unary_udf(
    expr: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
    udf: Arc<datafusion::logical_expr::ScalarUDF>,
    return_dt: DataType,
) -> Arc<dyn datafusion::physical_plan::PhysicalExpr> {
    let config_options = Arc::new(datafusion::config::ConfigOptions::default());
    let udf_name = udf.name().to_string();
    let return_field = Arc::new(arrow_schema::Field::new(&udf_name, return_dt, true));
    Arc::new(datafusion::physical_expr::ScalarFunctionExpr::new(
        &udf_name,
        udf,
        vec![expr],
        return_field,
        config_options,
    ))
}

/// Encodes `column`, a column marked as raw `Bytes`, as Cypher values.
fn encode_raw_bytes(
    column: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
) -> Arc<dyn datafusion::physical_plan::PhysicalExpr> {
    let udf = Arc::new(crate::query::df_udfs::create_cypher_scalar_to_cv_udf());
    wrap_with_unary_udf(column, udf, DataType::LargeBinary)
}

/// Compiles `expr` with a raw `Bytes` result encoded as a Cypher value.
///
/// For a place that keeps no raw-bytes marker.
///
/// # Errors
///
/// When `expr` does not compile against `schema`.
fn compile_with_encoded_bytes(
    compiler: &crate::query::df_graph::expr_compiler::CypherPhysicalExprCompiler<'_>,
    expr: &Expr,
    schema: &Schema,
) -> Result<Arc<dyn datafusion::physical_plan::PhysicalExpr>> {
    use crate::query::df_graph::raw_bytes_marker::{encoded_if_raw, is_raw_scalar};

    if is_raw_scalar(expr, schema) {
        compiler.compile(&encoded_if_raw(expr, schema), schema)
    } else {
        compiler.compile(expr, schema)
    }
}

/// Key a float grouping expression on its Cypher equivalence class.
///
/// `AggregateExec` hashes and compares a float key bit-exactly (IEEE total
/// order), so `-0.0` and `0.0` formed two groups and NaNs with different sign
/// bits two more. openCypher groups by equivalence: equality, under which
/// `-0.0 = 0.0`, except that every NaN is one value (CIP2016-06-14).
/// `_cypher_float_key` maps each class to one bit pattern and keeps the type,
/// so the group's output column is unchanged apart from showing `0.0` for a
/// group of zeros. A `CypherValue` column has the same defect through its
/// encoded bytes, among which a long `collect()` is a reference that differs
/// between equal lists (#372), and is keyed by `_cypher_value_key`; so is a
/// native list or map that holds floats or CypherValues, a zoned datetime or
/// time, which is grouped by its instant, and a node, a relationship or a path,
/// which is grouped by its ids (`nested_value_needs_key`). Those keys are a
/// `LargeBinary` that is not the value: emit the value itself, never the key
/// ([`EquivalenceGroups`]).
/// Other expressions are returned as they are.
///
/// # Errors
///
/// Returns an error if the expression's type cannot be determined.
fn float_equivalence_key(
    expr: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
    schema: &Schema,
) -> Result<Arc<dyn datafusion::physical_plan::PhysicalExpr>> {
    let field = expr.return_field(schema)?;
    let dt = field.data_type().clone();
    match dt {
        DataType::Float32 | DataType::Float64 => {
            let udf = Arc::new(crate::query::df_udfs::create_cypher_float_key_udf());
            Ok(wrap_with_unary_udf(expr, udf, dt))
        }
        // A CypherValue groups by its bytes; raw `Bytes` columns share the
        // type and must be left as they are.
        DataType::LargeBinary if !field.metadata().contains_key("uni_raw_bytes") => {
            let udf = Arc::new(crate::query::df_udfs::create_cypher_value_key_udf());
            Ok(wrap_with_unary_udf(expr, udf, dt))
        }
        // A list or map of such values holds their bytes.
        _ if crate::query::df_udfs::nested_value_needs_key(&dt) => {
            let udf = Arc::new(crate::query::df_udfs::create_cypher_value_key_udf());
            Ok(wrap_with_unary_udf(expr, udf, DataType::LargeBinary))
        }
        _ => Ok(expr),
    }
}

/// The groups of an aggregation under Cypher equivalence, and where each output
/// column comes from.
///
/// A float key is its canonical float ([`float_equivalence_key`]), which is
/// the value up to the sign of a zero, and is emitted as it is. The key of a
/// `CypherValue` is that of its equivalence class, in which `1.0` is `1`:
/// grouping on it makes `1` and `1.0` one group, as openCypher equality
/// requires, but emitting it would replace the value the query produced. Such a
/// column is emitted through `_cypher_first_seen`, the first value of the group.
#[derive(Default)]
struct EquivalenceGroups {
    /// The group keys, each under the name of its column of the aggregation.
    keys: Vec<(Arc<dyn datafusion::physical_plan::PhysicalExpr>, String)>,
    /// The `_cypher_first_seen` aggregates.
    first_seen: Vec<Arc<AggregateFunctionExpr>>,
    /// The output columns in order, by name.
    columns: Vec<(String, GroupColumn)>,
}

/// Where an output column of [`EquivalenceGroups`] is read from.
#[derive(Clone, Copy)]
enum GroupColumn {
    /// The group key at this position.
    Key(usize),
    /// The first-seen aggregate at this position.
    FirstSeen(usize),
}

impl EquivalenceGroups {
    /// Groups on `expr` and emits its value as column `name`.
    ///
    /// # Errors
    ///
    /// Returns an error if the expression's type cannot be determined or the
    /// aggregate cannot be built.
    fn push(
        &mut self,
        expr: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        name: String,
        schema: &Schema,
    ) -> Result<()> {
        let field = expr.return_field(schema)?;
        let value_is_its_key = match field.data_type() {
            DataType::LargeBinary => field.metadata().contains_key("uni_raw_bytes"),
            nested => !crate::query::df_udfs::nested_value_needs_key(nested),
        };
        let key = float_equivalence_key(Arc::clone(&expr), schema)?;
        let position = self.keys.len();
        if value_is_its_key {
            self.keys.push((key, name.clone()));
            self.columns.push((name, GroupColumn::Key(position)));
            return Ok(());
        }
        self.keys
            .push((key, format!("__cypher_group_key_{position}")));
        self.push_dependent(expr, name, schema)
    }

    /// Emits `expr` of the group's first row as column `name`, without grouping
    /// on it.
    ///
    /// # Errors
    ///
    /// Returns an error if the aggregate cannot be built.
    fn push_dependent(
        &mut self,
        expr: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
        name: String,
        schema: &Schema,
    ) -> Result<()> {
        let position = self.first_seen.len();
        let first_seen = datafusion::physical_expr::aggregate::AggregateExprBuilder::new(
            Arc::new(crate::query::df_udfs::create_cypher_first_seen_udaf()),
            vec![expr],
        )
        .schema(Arc::new(schema.clone()))
        .alias(format!("__cypher_first_seen_{position}"))
        .build()?;
        self.first_seen.push(Arc::new(first_seen));
        self.columns.push((name, GroupColumn::FirstSeen(position)));
        Ok(())
    }

    /// The output columns over `aggregated`, the schema of the aggregation,
    /// whose first-seen aggregates start at `first_seen_at`.
    fn outputs(
        &self,
        aggregated: &Schema,
        first_seen_at: usize,
    ) -> Vec<(Arc<dyn datafusion::physical_plan::PhysicalExpr>, String)> {
        self.columns
            .iter()
            .map(|(name, column)| {
                let i = match *column {
                    GroupColumn::Key(i) => i,
                    GroupColumn::FirstSeen(i) => first_seen_at + i,
                };
                let column: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
                    Arc::new(datafusion::physical_expr::expressions::Column::new(
                        aggregated.field(i).name(),
                        i,
                    ));
                (column, name.clone())
            })
            .collect()
    }
}

/// The columns of `schema` that only accompany an entity: `n.age` beside the id
/// `n._vid`.
///
/// Such a column is a property read along with the entity, not a value of the
/// row, unless the statement asked for it by name (`projected`).
fn entity_companions(schema: &Schema, projected: &[String]) -> HashSet<usize> {
    let entities: Vec<&str> = schema
        .fields()
        .iter()
        .filter_map(|f| identified_by(f))
        .collect();
    let accompanies = |name: &str| {
        entities.iter().any(|entity| {
            name.strip_prefix(entity)
                .is_some_and(|rest| rest.starts_with('.'))
        })
    };
    schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| {
            !is_identity_column(f) && !projected.contains(f.name()) && accompanies(f.name())
        })
        .map(|(i, _)| i)
        .collect()
}

/// Deduplicate the rows of `input` under Cypher equivalence: one row per
/// group of equivalent rows, every column kept in place under its name.
///
/// Float columns group on their canonical float and are emitted as it.
/// CypherValue columns group on their equivalence class and are emitted as
/// the group's first-seen value ([`EquivalenceGroups`]), so
/// `UNWIND [1.0, 1] AS x RETURN DISTINCT x` is one row, `1.0`.
///
/// A node or a relationship is its id. The columns that carry its properties
/// beside it ([`entity_companions`]) decide nothing, or two rows that read one
/// node with different properties would both stay; `projected` names the columns
/// the statement returns, which all count.
///
/// Which way a row walked an undirected relationship ([`COL_FWD`]) is not part
/// of its value: the relationship's struct already reads the stored direction.
/// The column is dropped, or `MATCH ()-[r]-() WITH DISTINCT r` kept both walks.
///
/// # Errors
///
/// Returns an error if a key or the aggregate cannot be planned.
fn plan_equivalence_distinct(
    input: Arc<dyn ExecutionPlan>,
    projected: &[String],
) -> Result<Arc<dyn ExecutionPlan>> {
    let walked =
        |f: &arrow_schema::Field| owner_of_engine_column(f, COL_FWD, &DataType::Boolean).is_some();
    let input: Arc<dyn ExecutionPlan> = if input.schema().fields().iter().any(|f| walked(f)) {
        let schema = input.schema();
        let kept = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| !walked(f))
            .map(|(i, f)| {
                let column: Arc<dyn datafusion::physical_plan::PhysicalExpr> = Arc::new(
                    datafusion::physical_expr::expressions::Column::new(f.name(), i),
                );
                (column, f.name().clone())
            })
            .collect::<Vec<_>>();
        Arc::new(ProjectionExec::try_new(kept, input)?)
    } else {
        input
    };
    let schema = input.schema();
    let companions = entity_companions(&schema, projected);
    let mut groups = EquivalenceGroups::default();
    for (i, f) in schema.fields().iter().enumerate() {
        let column: Arc<dyn datafusion::physical_plan::PhysicalExpr> = Arc::new(
            datafusion::physical_expr::expressions::Column::new(f.name(), i),
        );
        if companions.contains(&i) {
            groups.push_dependent(column, f.name().clone(), &schema)?;
        } else {
            groups.push(column, f.name().clone(), &schema)?;
        }
    }
    let num_groups = groups.keys.len();
    let first_seen = std::mem::take(&mut groups.first_seen);
    let filters = vec![None; first_seen.len()];
    let has_first_seen = !first_seen.is_empty();
    let agg: Arc<dyn ExecutionPlan> = Arc::new(AggregateExec::try_new(
        AggregateMode::Single,
        PhysicalGroupBy::new_single(std::mem::take(&mut groups.keys)),
        first_seen,
        filters,
        input,
        Arc::clone(&schema),
    )?);
    if !has_first_seen {
        return Ok(agg);
    }
    let outputs = groups.outputs(&agg.schema(), num_groups);
    Ok(Arc::new(ProjectionExec::try_new(outputs, agg)?))
}

/// One equi-pair lowered to hash-join keys.
struct JoinKeyPair {
    left: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
    right: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
    /// The keys only bucket candidates: equal values always share a key, but
    /// unequal ones may too, so the original equality must be re-checked on
    /// every candidate pair (as a join filter, so outer joins stay correct).
    needs_recheck: bool,
}

/// Bilateral type unification for a HashJoin equi-pair.
///
/// 1. One dtype that has a [`key_domain`] → keys used as they are: its cells
///    are the same exactly when the values are equal.
/// 2. Two integer dtypes → both as `Int64`. Exact: a `UInt64` is the id of a
///    node or relationship and keeps its bits, as `id()` reads it. The id of a
///    plugin's node has the top bit set, which a cast refuses.
/// 3. Two string dtypes → both cast to `LargeUtf8`. Exact.
/// 4. Any other pairing whose values can be equal ([`bucketable`]) → both
///    wrapped in `_cypher_join_key`, a bucket key under which equal values
///    always collide, with `needs_recheck` set so the caller re-applies the
///    original equality. This covers a `CypherValue` against a string (a
///    correlated `MATCH (n {uid: row.uid})`), a number, a date or another
///    `CypherValue`, a float against a number, and two zoned instants.
/// 5. Anything else → `None`, and the caller falls back to FilterExec over a
///    CrossJoin, which compares with Cypher-aware UDFs. A pairing whose values
///    can never compare equal (a string against a number) also lands here.
///
/// The numeric bucket key is coarse above 2^53 (an integer is keyed through
/// the float it rounds to), while `=` compares an integer with a float
/// exactly. Bucket-then-recheck is what makes the join answer identical to
/// the filter answer.
fn unify_join_key_types(
    left: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
    right: Arc<dyn datafusion::physical_plan::PhysicalExpr>,
    left_schema: &Schema,
    right_schema: &Schema,
) -> Option<JoinKeyPair> {
    use datafusion::physical_expr::expressions::CastExpr;

    let l_dt = left.data_type(left_schema).ok()?;
    let r_dt = right.data_type(right_schema).ok()?;
    let exact = |left, right| {
        Some(JoinKeyPair {
            left,
            right,
            needs_recheck: false,
        })
    };
    let cast = |expr, dt: DataType| -> Arc<dyn datafusion::physical_plan::PhysicalExpr> {
        Arc::new(CastExpr::new(expr, dt, None))
    };

    match (key_domain(&l_dt), key_domain(&r_dt)) {
        (Some(_), Some(_)) if l_dt == r_dt => return exact(left, right),
        (Some(KeyDomain::Integer), Some(KeyDomain::Integer)) => {
            let signed = |expr, dt: &DataType| match dt {
                DataType::UInt64 => wrap_with_unary_udf(
                    expr,
                    Arc::new(crate::query::df_udfs::create_id_udf()),
                    DataType::Int64,
                ),
                _ => cast(expr, DataType::Int64),
            };
            return exact(signed(left, &l_dt), signed(right, &r_dt));
        }
        (Some(KeyDomain::Text), Some(KeyDomain::Text)) => {
            return exact(
                cast(left, DataType::LargeUtf8),
                cast(right, DataType::LargeUtf8),
            );
        }
        _ => {}
    }
    if !bucketable(&l_dt, &r_dt) {
        return None;
    }
    let udf = Arc::new(crate::query::df_udfs::create_cypher_join_key_udf());
    Some(JoinKeyPair {
        left: wrap_with_unary_udf(left, udf.clone(), DataType::LargeBinary),
        right: wrap_with_unary_udf(right, udf, DataType::LargeBinary),
        needs_recheck: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `all_properties` with one edge variable marked as building a struct.
    fn builds_struct_for(edge_var: &str) -> HashMap<String, HashSet<String>> {
        HashMap::from([(
            edge_var.to_string(),
            HashSet::from([STRUCT_ONLY_SENTINEL.to_string()]),
        )])
    }

    /// The predicate and `add_edge_structural_projection` are two halves of one
    /// contract: whenever this says false for an undirected struct-building hop,
    /// that projection has no `_fwd` to consult and now errors instead of
    /// silently reporting traversal order. Pinning it here is what keeps the two
    /// request sites from drifting apart again — the drift that was #193.
    #[test]
    fn orientation_is_wanted_only_for_an_undirected_single_hop_that_builds_a_struct() {
        let props = builds_struct_for("r");

        assert!(
            wants_orientation_column(&AstDirection::Both, false, "r", &props),
            "an undirected single hop building a struct cannot answer statically"
        );
        for direction in [AstDirection::Outgoing, AstDirection::Incoming] {
            assert!(
                !wants_orientation_column(&direction, false, "r", &props),
                "a directed hop knows its orientation at plan time"
            );
        }
        assert!(
            !wants_orientation_column(&AstDirection::Both, true, "r", &props),
            "a variable-length hop binds a list, not one edge struct"
        );
        assert!(
            !wants_orientation_column(&AstDirection::Both, false, "r", &HashMap::new()),
            "no struct is built, so nothing consults orientation"
        );
        assert!(
            !wants_orientation_column(&AstDirection::Both, false, "other", &props),
            "the request is per edge variable"
        );
    }

    /// The wildcard is the other spelling that builds a struct (`RETURN r`),
    /// alongside the struct-only sentinel (`SET r.p`). Both must request it —
    /// recognising one and not the other would leave the wildcard case reaching
    /// the projection without a `_fwd` column.
    #[test]
    fn orientation_is_wanted_for_both_struct_building_spellings() {
        for marker in ["*", STRUCT_ONLY_SENTINEL] {
            let props = HashMap::from([("r".to_string(), HashSet::from([marker.to_string()]))]);
            assert!(
                wants_orientation_column(&AstDirection::Both, false, "r", &props),
                "`{marker}` builds a struct and so needs orientation"
            );
        }
    }

    #[test]
    fn test_convert_direction() {
        assert!(matches!(
            convert_direction(AstDirection::Outgoing),
            Direction::Outgoing
        ));
        assert!(matches!(
            convert_direction(AstDirection::Incoming),
            Direction::Incoming
        ));
        assert!(matches!(
            convert_direction(AstDirection::Both),
            Direction::Both
        ));
    }

    /// The `"*"` marker itself is dropped, but the wildcard still demands
    /// `_all_props`.
    ///
    /// This previously asserted `["name"]` -- that a wildcard alongside named
    /// properties added nothing. That was the defect, not the contract:
    /// `resolve_properties` expands `"*"` to the declared set before this runs,
    /// so on any label that declares a property the list is non-empty and
    /// `_all_props` was never added, dropping every schemaless property from
    /// whole-entity VLP results. `whole_entity_results_carry_every_property`
    /// covers it end to end.
    #[test]
    fn test_sanitize_vlp_target_properties_removes_wildcard() {
        let props = vec!["*".to_string(), "name".to_string()];
        let label_props = HashSet::from(["name".to_string()]);
        let sanitized = sanitize_vlp_target_properties(props, true, Some(&label_props));

        assert_eq!(
            sanitized,
            vec!["name".to_string(), "_all_props".to_string()]
        );
    }

    #[test]
    fn test_sanitize_vlp_target_properties_adds_all_props_for_wildcard_empty() {
        let props = vec!["*".to_string()];
        let sanitized = sanitize_vlp_target_properties(props, true, None);

        assert_eq!(sanitized, vec!["_all_props".to_string()]);
    }

    #[test]
    fn test_sanitize_vlp_target_properties_adds_all_props_for_non_schema() {
        let props = vec!["custom_prop".to_string()];
        let label_props = HashSet::from(["name".to_string()]);
        let sanitized = sanitize_vlp_target_properties(props, false, Some(&label_props));

        assert_eq!(
            sanitized,
            vec!["custom_prop".to_string(), "_all_props".to_string()]
        );
    }

    // -----------------------------------------------------------------
    // UNWIND IN-list pushdown — `materialize_unwind_source_field`
    //
    // Background: an inlined `UNWIND [{nid: 64}, {nid: 65}] AS u
    // MATCH (n:Entity) WHERE id(n) = u.nid` should be pushable to a
    // `_vid IN (64, 65)` scan filter — identical observable result to
    // the param-bound form `UNWIND $updates AS u`. The Parameter branch
    // (df_planner.rs:6515-6532) handles parameter-bound lists of maps;
    // the literal-list branch must handle the equivalent inlined form.
    // -----------------------------------------------------------------

    use uni_cypher::ast::CypherLiteral;

    fn int_lit(n: i64) -> Expr {
        Expr::Literal(CypherLiteral::Integer(n))
    }

    fn str_lit(s: &str) -> Expr {
        Expr::Literal(CypherLiteral::String(s.to_string()))
    }

    fn map_entry(k: &str, v: Expr) -> (String, Expr) {
        (k.to_string(), v)
    }

    #[test]
    fn materialize_unwind_field_accepts_inlined_map_literals() {
        // `UNWIND [{nid: 64, x: 1}, {nid: 65, x: 2}] AS u ... = u.nid`
        let unwind_expr = Expr::List(vec![
            Expr::Map(vec![
                map_entry("nid", int_lit(64)),
                map_entry("x", int_lit(1)),
            ]),
            Expr::Map(vec![
                map_entry("nid", int_lit(65)),
                map_entry("x", int_lit(2)),
            ]),
        ]);
        let params = uni_common::Params::new();
        let result = materialize_unwind_source_field(&unwind_expr, &params, "nid");
        let values = result.expect("literal-map UNWIND should produce an IN-list");
        assert_eq!(values.len(), 2);
        assert!(matches!(
            &values[0],
            Expr::Literal(CypherLiteral::Integer(64))
        ));
        assert!(matches!(
            &values[1],
            Expr::Literal(CypherLiteral::Integer(65))
        ));
    }

    #[test]
    fn materialize_unwind_field_handles_mixed_primitive_field_types() {
        // String field — should also work since value_to_cypher_literal
        // accepts strings.
        let unwind_expr = Expr::List(vec![
            Expr::Map(vec![map_entry("k", str_lit("a"))]),
            Expr::Map(vec![map_entry("k", str_lit("b"))]),
        ]);
        let params = uni_common::Params::new();
        let values = materialize_unwind_source_field(&unwind_expr, &params, "k")
            .expect("literal-map UNWIND should produce an IN-list");
        assert_eq!(values.len(), 2);
    }

    #[test]
    fn materialize_unwind_field_rejects_non_literal_value_at_target_field() {
        // `UNWIND [{nid: $p}, ...]` — value is a Parameter, not a Literal.
        // Should bail conservatively (we don't substitute parameters
        // inside inlined map literals at plan time).
        let unwind_expr = Expr::List(vec![Expr::Map(vec![map_entry(
            "nid",
            Expr::Parameter("p".to_string()),
        )])]);
        let params = uni_common::Params::new();
        let result = materialize_unwind_source_field(&unwind_expr, &params, "nid");
        assert!(result.is_none(), "non-literal value at field should bail");
    }

    #[test]
    fn materialize_unwind_field_rejects_when_target_field_missing() {
        // `UNWIND [{other: 64}, ...] ... = u.nid` — no `nid` entry.
        let unwind_expr = Expr::List(vec![Expr::Map(vec![map_entry("other", int_lit(64))])]);
        let params = uni_common::Params::new();
        let result = materialize_unwind_source_field(&unwind_expr, &params, "nid");
        assert!(
            result.is_none(),
            "map missing the requested field should bail"
        );
    }

    #[test]
    fn materialize_unwind_field_rejects_non_map_list_item() {
        // `UNWIND [64, 65] AS u ... = u.nid` — items are bare ints, not
        // maps. We're projecting `.nid` from a non-map.
        let unwind_expr = Expr::List(vec![int_lit(64), int_lit(65)]);
        let params = uni_common::Params::new();
        let result = materialize_unwind_source_field(&unwind_expr, &params, "nid");
        assert!(
            result.is_none(),
            "non-map list items can't be field-projected"
        );
    }

    #[test]
    fn materialize_unwind_field_rejects_oversized_list() {
        // Guard against the `MAX_UNWIND_IN_PUSHDOWN_VALUES` ceiling.
        let oversized = MAX_UNWIND_IN_PUSHDOWN_VALUES + 1;
        let items: Vec<Expr> = (0..oversized)
            .map(|i| Expr::Map(vec![map_entry("nid", int_lit(i as i64))]))
            .collect();
        let unwind_expr = Expr::List(items);
        let params = uni_common::Params::new();
        let result = materialize_unwind_source_field(&unwind_expr, &params, "nid");
        assert!(result.is_none(), "oversized list should bail");
    }

    #[test]
    fn materialize_unwind_field_param_form_still_works() {
        // Regression guard: the param branch must still work after the
        // literal branch change.
        let mut params = uni_common::Params::new();
        params.insert(
            "updates".to_string(),
            uni_common::Value::List(vec![
                uni_common::Value::Map({
                    let mut m = HashMap::new();
                    m.insert("nid".to_string(), uni_common::Value::Int(64));
                    m
                }),
                uni_common::Value::Map({
                    let mut m = HashMap::new();
                    m.insert("nid".to_string(), uni_common::Value::Int(65));
                    m
                }),
            ]),
        );
        let unwind_expr = Expr::Parameter("updates".to_string());
        let values = materialize_unwind_source_field(&unwind_expr, &params, "nid")
            .expect("parameter form should produce IN-list");
        assert_eq!(values.len(), 2);
    }

    // -----------------------------------------------------------------
    // `merge_unwind_in_filters` rewrite pass — lifts IN-list filters
    // from `Filter(CrossJoin(Unwind, Scan))` predicates into `Scan.filter`
    // BEFORE physical-plan optimizations can bail and discard the merge.
    // Closes the systemic class where HashJoin emission failure (e.g.,
    // Utf8 ↔ LargeBinary key unification) caused scan-side pushdowns to
    // silently vanish.
    // -----------------------------------------------------------------

    /// Build `Filter(CrossJoin(Unwind, Scan), n.name = u)` — the
    /// canonical shape the pass targets.
    fn make_filter_crossjoin_scan(
        unwind_source: Expr,
        unwind_var: &str,
        scan_label_id: u16,
        scan_label: &str,
        scan_var: &str,
        predicate: Expr,
    ) -> LogicalPlan {
        let unwind = LogicalPlan::Unwind {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(LogicalPlan::Scan {
                    label_id: scan_label_id,
                    labels: vec![scan_label.to_string()],
                    variable: "__dummy__".to_string(),
                    filter: None,
                    optional: false,
                }),
                projections: vec![],
            }),
            expr: unwind_source,
            variable: unwind_var.to_string(),
        };
        let scan = LogicalPlan::Scan {
            label_id: scan_label_id,
            labels: vec![scan_label.to_string()],
            variable: scan_var.to_string(),
            filter: None,
            optional: false,
        };
        LogicalPlan::Filter {
            input: Box::new(LogicalPlan::CrossJoin {
                left: Box::new(unwind),
                right: Box::new(scan),
            }),
            predicate,
            optional_variables: HashSet::new(),
        }
    }

    /// `n.scan_var.field = u.unwind_var` predicate, for use as the
    /// join predicate in the rewrite-pass tests.
    fn eq_property_predicate(scan_var: &str, prop: &str, unwind_var: &str) -> Expr {
        Expr::BinaryOp {
            left: Box::new(Expr::Property(
                Box::new(Expr::Variable(scan_var.to_string())),
                prop.to_string(),
            )),
            op: uni_cypher::ast::BinaryOp::Eq,
            right: Box::new(Expr::Variable(unwind_var.to_string())),
        }
    }

    fn assert_scan_filter_is_in_list(plan: &LogicalPlan, expected_label: &str) {
        // Find the right subtree of the top-level CrossJoin and assert
        // its Scan node has a filter containing an IN-list.
        let LogicalPlan::Filter { input, .. } = plan else {
            panic!("expected top-level Filter, got {plan:?}");
        };
        let LogicalPlan::CrossJoin { right, .. } = input.as_ref() else {
            panic!("expected CrossJoin under Filter, got {input:?}");
        };
        let LogicalPlan::Scan { labels, filter, .. } = right.as_ref() else {
            panic!("expected Scan as right subtree, got {right:?}");
        };
        assert_eq!(labels, &vec![expected_label.to_string()]);
        let filter_expr = filter
            .as_ref()
            .expect("Scan.filter must be Some after pass");
        assert!(
            matches!(filter_expr, Expr::In { .. }),
            "Scan.filter should be Expr::In, got {filter_expr:?}"
        );
    }

    #[test]
    fn merge_pass_pushes_in_list_into_scan_filter() {
        // UNWIND ['a', 'b'] AS u MATCH (n:Item) WHERE n.name = u
        let unwind_source = Expr::List(vec![str_lit("a"), str_lit("b")]);
        let plan = make_filter_crossjoin_scan(
            unwind_source,
            "u",
            1,
            "Item",
            "n",
            eq_property_predicate("n", "name", "u"),
        );
        let params = uni_common::Params::new();
        let rewritten = merge_unwind_in_filters(plan, &params);
        assert_scan_filter_is_in_list(&rewritten, "Item");
    }

    #[test]
    fn merge_pass_idempotent() {
        // Running the pass twice should produce a structurally equivalent
        // plan to the single-pass result. We assert the scan filter is
        // an IN-list both times (not nested ANDs from re-extraction).
        let unwind_source = Expr::List(vec![str_lit("a"), str_lit("b")]);
        let plan = make_filter_crossjoin_scan(
            unwind_source,
            "u",
            1,
            "Item",
            "n",
            eq_property_predicate("n", "name", "u"),
        );
        let params = uni_common::Params::new();
        let pass1 = merge_unwind_in_filters(plan, &params);
        let pass2 = merge_unwind_in_filters(pass1, &params);

        // The second pass should leave the merged filter as-is (its
        // walker doesn't recurse into Scan.filter, so the IN-list is
        // not re-extracted and re-ANDed). Verify the scan.filter
        // structure remains `Expr::In`, not `Expr::BinaryOp(And, ...)`.
        let LogicalPlan::Filter { input, .. } = &pass2 else {
            panic!("expected Filter");
        };
        let LogicalPlan::CrossJoin { right, .. } = input.as_ref() else {
            panic!("expected CrossJoin");
        };
        let LogicalPlan::Scan { filter, .. } = right.as_ref() else {
            panic!("expected Scan");
        };
        let filter_expr = filter.as_ref().expect("Scan.filter must be Some");
        assert!(
            matches!(filter_expr, Expr::In { .. }),
            "After 2 passes the filter should still be a single Expr::In, \
             not ANDed with a duplicate; got {filter_expr:?}"
        );
    }

    #[test]
    fn merge_pass_leaves_non_pushable_predicates_alone() {
        // Filter with a non-equi predicate (e.g., n.name STARTS WITH "x")
        // shouldn't trigger any pushdown — classify_join_predicate
        // produces no equi-pairs, so the pass leaves the plan unchanged.
        let unwind_source = Expr::List(vec![str_lit("a")]);
        let starts_with = Expr::BinaryOp {
            left: Box::new(Expr::Property(
                Box::new(Expr::Variable("n".to_string())),
                "name".to_string(),
            )),
            op: uni_cypher::ast::BinaryOp::StartsWith,
            right: Box::new(str_lit("x")),
        };
        let plan = make_filter_crossjoin_scan(unwind_source, "u", 1, "Item", "n", starts_with);
        let params = uni_common::Params::new();
        let rewritten = merge_unwind_in_filters(plan, &params);

        // The Scan's filter should remain None (no equi-pair → no
        // IN-list lifted).
        let LogicalPlan::Filter { input, .. } = &rewritten else {
            panic!("expected Filter");
        };
        let LogicalPlan::CrossJoin { right, .. } = input.as_ref() else {
            panic!("expected CrossJoin");
        };
        let LogicalPlan::Scan { filter, .. } = right.as_ref() else {
            panic!("expected Scan");
        };
        assert!(
            filter.is_none(),
            "no equi-pair → no pushdown; Scan.filter should remain None, got {filter:?}"
        );
    }

    #[test]
    fn merge_pass_handles_nested_crossjoin() {
        // `Filter(CrossJoin(Unwind, CrossJoin(Scan_A, Scan_B)), n.name = u)` —
        // The pass should recurse and lift the IN-list into Scan_A
        // (which is the side that owns the joined variable "n").
        //
        // To make the test self-contained, build:
        //   Outer: Filter(predicate=`n.name=u`, CrossJoin(L=Unwind(u), R=CrossJoin(Scan(Item,n), Scan(Other,m))))
        // The pass walks the outer Filter, recurses into the inner CrossJoin
        // first, finds no Filter wrapping it (so leaves it), then handles
        // the outer Filter+CrossJoin and lifts the IN-list into the
        // appropriate Scan via wrap_with_filter, which recurses into the
        // inner CrossJoin to find the matching Scan.
        let unwind_source = Expr::List(vec![str_lit("a")]);
        let unwind = LogicalPlan::Unwind {
            input: Box::new(LogicalPlan::Project {
                input: Box::new(LogicalPlan::Scan {
                    label_id: 0,
                    labels: vec!["__".to_string()],
                    variable: "__".to_string(),
                    filter: None,
                    optional: false,
                }),
                projections: vec![],
            }),
            expr: unwind_source,
            variable: "u".to_string(),
        };
        let inner_cross = LogicalPlan::CrossJoin {
            left: Box::new(LogicalPlan::Scan {
                label_id: 1,
                labels: vec!["Item".to_string()],
                variable: "n".to_string(),
                filter: None,
                optional: false,
            }),
            right: Box::new(LogicalPlan::Scan {
                label_id: 2,
                labels: vec!["Other".to_string()],
                variable: "m".to_string(),
                filter: None,
                optional: false,
            }),
        };
        let plan = LogicalPlan::Filter {
            input: Box::new(LogicalPlan::CrossJoin {
                left: Box::new(unwind),
                right: Box::new(inner_cross),
            }),
            predicate: eq_property_predicate("n", "name", "u"),
            optional_variables: HashSet::new(),
        };
        let params = uni_common::Params::new();
        let rewritten = merge_unwind_in_filters(plan, &params);

        // Navigate to the Item scan (via outer Filter → CrossJoin.right
        // → CrossJoin (or Filter wrapping it) → leftmost Scan). The
        // wrap_with_filter helper merges into the right subtree of the
        // top-level CrossJoin; that subtree was the inner CrossJoin,
        // which isn't a Scan — so wrap_with_filter fell through to its
        // "wrap in Filter" branch.
        let LogicalPlan::Filter { input, .. } = &rewritten else {
            panic!("expected outer Filter");
        };
        let LogicalPlan::CrossJoin { right, .. } = input.as_ref() else {
            panic!("expected outer CrossJoin");
        };
        // wrap_with_filter wrapped the inner CrossJoin in a Filter
        // because it's not a Scan-shape. The IN-list ended up on top
        // of the inner CrossJoin, not inside Scan.filter.
        match right.as_ref() {
            LogicalPlan::Filter { predicate, .. } => {
                assert!(
                    matches!(predicate, Expr::In { .. }),
                    "expected Expr::In wrapping inner CrossJoin, got {predicate:?}"
                );
            }
            other => panic!(
                "expected Filter wrapping inner CrossJoin, got {other:?}. \
                 This is acceptable behaviour — the IN-list is preserved \
                 above the inner join — but the test should be updated if \
                 wrap_with_filter changes to descend through CrossJoins."
            ),
        }
    }
}
