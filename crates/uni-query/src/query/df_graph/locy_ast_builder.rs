// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Cypher AST building utilities for Locy native execution.
//!
//! Relocated from `uni-locy/src/orchestrator/ast_builder.rs` during Phase 7.

use uni_common::{Properties, Value};
use uni_cypher::ast::{
    BinaryOp, Clause, CreateClause, CypherLiteral, Direction, Expr, LabelExpr, MatchClause,
    MergeClause, NodePattern, PathPattern, Pattern, PatternElement, Query, RelationshipPattern,
    ReturnClause, ReturnItem, Statement, UnwindClause, WithClause,
};
use uni_cypher::locy_ast::{DeriveClause, DeriveNodeSpec, DerivePattern};
use uni_locy::{FactRow, LocyError};

use super::locy_eval::Bindings;

/// Build a `MATCH pattern RETURN *` query from a compiled clause's match pattern.
pub fn build_match_return_query(pattern: &Pattern, where_conditions: &[Expr]) -> Query {
    let where_clause = combine_where_conditions(where_conditions);

    let match_clause = Clause::Match(MatchClause {
        optional: false,
        pattern: pattern.clone(),
        where_clause,
        for_update: false,
    });

    let return_clause = Clause::Return(ReturnClause {
        distinct: false,
        items: vec![ReturnItem::All],
        order_by: None,
        skip: None,
        limit: None,
    });

    Query::Single(Statement {
        clauses: vec![match_clause, return_clause],
    })
}

/// The parameter that carries the rows of [`build_row_filter`], the variable
/// it unwinds one into, and the row's number, also the column it returns.
pub(super) const FILTER_ROWS_PARAM: &str = "__locy_rows";
const FILTER_ROW_VAR: &str = "__locy_row";
pub(super) const FILTER_ROW_INDEX: &str = "__locy_index";

/// Builds the query that returns the numbers of the rows `condition` holds
/// for, and the value of its parameter [`FILTER_ROWS_PARAM`].
///
/// It is for a condition that needs the graph, such as one with a subquery.
/// `names` are the variables of a row the condition may read. A node or a
/// relationship is matched again by its id, so a subquery can start from it;
/// any other value is handed over as it is:
///
/// ```text
/// UNWIND $__locy_rows AS __locy_row
/// MATCH (y) WHERE id(y) = __locy_row.y
/// WITH __locy_row.__locy_index AS __locy_index, y, __locy_row.v AS v
/// WHERE <condition>
/// RETURN __locy_index
/// ```
pub(super) fn build_row_filter(
    condition: &Expr,
    names: &[&str],
    rows: &[FactRow],
) -> (Query, Value) {
    let variable = |name: &str| Expr::Variable(name.to_string());
    let of_row = |key: &str| Expr::Property(Box::new(variable(FILTER_ROW_VAR)), key.to_string());
    let item = |expr: Expr, alias: Option<&str>| ReturnItem::Expr {
        expr,
        alias: alias.map(str::to_string),
        source_text: None,
    };
    let match_by_id = |name: &str, elements: Vec<PatternElement>| {
        Clause::Match(MatchClause {
            optional: false,
            pattern: Pattern {
                paths: vec![PathPattern {
                    variable: None,
                    elements,
                    shortest_path_mode: None,
                }],
            },
            where_clause: Some(Expr::BinaryOp {
                left: Box::new(Expr::FunctionCall {
                    name: "id".to_string(),
                    args: vec![variable(name)],
                    distinct: false,
                    window_spec: None,
                }),
                op: BinaryOp::Eq,
                right: Box::new(of_row(name)),
            }),
            for_update: false,
        })
    };
    let node = |name: Option<&str>| {
        PatternElement::Node(NodePattern {
            variable: name.map(str::to_string),
            labels: LabelExpr::Empty,
            properties: None,
            where_clause: None,
        })
    };

    let mut clauses = vec![Clause::Unwind(UnwindClause {
        expr: Expr::Parameter(FILTER_ROWS_PARAM.to_string()),
        variable: FILTER_ROW_VAR.to_string(),
    })];
    let mut items = vec![item(of_row(FILTER_ROW_INDEX), Some(FILTER_ROW_INDEX))];
    for &name in names {
        let values: Vec<&Value> = rows.iter().filter_map(|row| row.get(name)).collect();
        let any = !values.is_empty();
        if any && values.iter().all(|v| matches!(v, Value::Node(_))) {
            clauses.push(match_by_id(name, vec![node(Some(name))]));
            items.push(item(variable(name), None));
        } else if any && values.iter().all(|v| matches!(v, Value::Edge(_))) {
            // The types narrow the scan; the id decides.
            let types: std::collections::BTreeSet<String> = values
                .iter()
                .filter_map(|v| match v {
                    Value::Edge(edge) => Some(edge.edge_type.clone()),
                    _ => None,
                })
                .collect();
            let relationship = PatternElement::Relationship(RelationshipPattern {
                variable: Some(name.to_string()),
                types: LabelExpr::Disjunction(types.into_iter().collect()),
                direction: Direction::Outgoing,
                range: None,
                properties: None,
                where_clause: None,
            });
            clauses.push(match_by_id(
                name,
                vec![node(None), relationship, node(None)],
            ));
            items.push(item(variable(name), None));
        } else {
            items.push(item(of_row(name), Some(name)));
        }
    }
    clauses.push(Clause::With(WithClause {
        distinct: false,
        items,
        order_by: None,
        skip: None,
        limit: None,
        where_clause: Some(condition.clone()),
    }));
    clauses.push(Clause::Return(ReturnClause {
        distinct: false,
        items: vec![item(variable(FILTER_ROW_INDEX), None)],
        order_by: None,
        skip: None,
        limit: None,
    }));

    let carried = rows
        .iter()
        .zip(0i64..)
        .map(|(row, index)| {
            let mut carried: std::collections::HashMap<String, Value> = names
                .iter()
                .filter_map(|&name| {
                    let value = match row.get(name)? {
                        Value::Node(node) => Value::Int(node.vid.as_u64() as i64),
                        Value::Edge(edge) => Value::Int(edge.eid.as_u64() as i64),
                        other => other.clone(),
                    };
                    Some((name.to_string(), value))
                })
                .collect();
            carried.insert(FILTER_ROW_INDEX.to_string(), Value::Int(index));
            Value::Map(carried)
        })
        .collect();
    (Query::Single(Statement { clauses }), Value::List(carried))
}

/// Builds the statements that write one fact of a DERIVE clause, without
/// parameters.
///
/// A `$name` in the head is [`uni_common::UniError::ParameterMissing`].
///
/// # Errors
///
/// [`LocyError`] when a property map does not evaluate, or an endpoint of a
/// `MERGE` is not bound to a node.
#[deprecated(
    since = "7.1.0",
    note = "it evaluates without the program's parameters; run the program through a session or \
            transaction. It is removed in 8.0.0"
)]
pub fn build_derive_create(
    derive: &DeriveClause,
    bindings: &FactRow,
) -> Result<Vec<Query>, LocyError> {
    let params = uni_common::Params::new();
    let values = pattern_values(derive, &Bindings::with_params(bindings, &params))?;
    derive_statements(derive, bindings, &values)
}

/// The properties one pattern of a DERIVE head writes for one row.
///
/// Evaluated here rather than handed to the CREATE as expressions: a map may
/// name any variable of the row, while the CREATE binds only the pattern's
/// existing endpoints. Evaluated once, so that the facts a session reports are
/// the ones it writes, whatever a map calls (`rand()`).
#[derive(Debug)]
pub(super) struct PatternValues {
    /// The properties of a `NEW` source.
    pub(super) source: Option<Properties>,
    /// The properties of the relationship, a null among them.
    pub(super) edge: Option<Properties>,
    /// The properties of a `NEW` target.
    pub(super) target: Option<Properties>,
}

/// Evaluates the property maps of a DERIVE head against a row, one entry per
/// pattern; none for `MERGE`, which has no maps.
///
/// # Errors
///
/// [`LocyError`] when a map does not evaluate, or evaluates to a non-map.
pub(super) fn pattern_values(
    derive: &DeriveClause,
    bindings: &Bindings<'_>,
) -> Result<Vec<PatternValues>, LocyError> {
    let DeriveClause::Patterns(patterns) = derive else {
        return Ok(Vec::new());
    };
    let created = |spec: &DeriveNodeSpec| {
        spec.is_new
            .then(|| new_node_properties(spec, bindings))
            .transpose()
    };
    patterns
        .iter()
        .map(|pattern| {
            Ok(PatternValues {
                source: created(&pattern.source)?,
                edge: pattern
                    .edge
                    .properties
                    .as_ref()
                    .map(|map| super::locy_derive::eval_map_expr(map, bindings))
                    .transpose()?,
                target: created(&pattern.target)?,
            })
        })
        .collect()
}

/// Builds the statements that write one fact of a DERIVE clause.
///
/// `values` are the head's [`pattern_values`] for `row`.
///
/// # Errors
///
/// [`LocyError::EvaluationError`] when an endpoint that is not `NEW` is not
/// bound to a node.
pub(super) fn derive_statements(
    derive: &DeriveClause,
    row: &FactRow,
    values: &[PatternValues],
) -> Result<Vec<Query>, LocyError> {
    match derive {
        DeriveClause::Patterns(patterns) => {
            let mut queries = Vec::new();
            for (pattern, values) in patterns.iter().zip(values) {
                let query = build_create_from_derive_pattern(pattern, row, values)?;
                queries.push(query);
            }
            Ok(queries)
        }
        DeriveClause::Merge(a, b) => {
            let query = build_merge_query(a, b, row)?;
            Ok(vec![query])
        }
    }
}

/// Whether an endpoint of a derived edge is a node the row binds.
///
/// `false` for a `NEW` endpoint, which the statement creates.
///
/// # Errors
///
/// [`LocyError::EvaluationError`] when the endpoint is not `NEW` and the row
/// does not bind it to a node: a CREATE of it would add a blank node.
fn is_existing_endpoint(spec: &DeriveNodeSpec, row: &FactRow) -> Result<bool, LocyError> {
    if spec.is_new {
        return Ok(false);
    }
    match row.get(&spec.variable) {
        Some(Value::Node(_)) => Ok(true),
        _ => Err(LocyError::EvaluationError {
            message: format!(
                "DERIVE: '{}' in the head is not bound to a node",
                spec.variable
            ),
        }),
    }
}

/// Build a MATCH+CREATE query from a single derive pattern.
fn build_create_from_derive_pattern(
    pattern: &DerivePattern,
    row: &FactRow,
    values: &PatternValues,
) -> Result<Query, LocyError> {
    let source = &pattern.source;
    let edge = &pattern.edge;
    let target = &pattern.target;
    let direction = pattern.direction.clone();

    let source_is_existing = is_existing_endpoint(source, row)?;
    let target_is_existing = is_existing_endpoint(target, row)?;

    let mut clauses = Vec::new();

    if source_is_existing || target_is_existing {
        let mut match_paths = Vec::new();
        let mut vid_filters: Vec<Expr> = Vec::new();
        if source_is_existing {
            let (node_pat, vid_filter) = match_node_from_binding(&source.variable, row);
            match_paths.push(PathPattern {
                variable: None,
                elements: vec![PatternElement::Node(node_pat)],
                shortest_path_mode: None,
            });
            if let Some(f) = vid_filter {
                vid_filters.push(f);
            }
        }
        if target_is_existing {
            let (node_pat, vid_filter) = match_node_from_binding(&target.variable, row);
            match_paths.push(PathPattern {
                variable: None,
                elements: vec![PatternElement::Node(node_pat)],
                shortest_path_mode: None,
            });
            if let Some(f) = vid_filter {
                vid_filters.push(f);
            }
        }
        let where_clause = combine_where_conditions(&vid_filters);
        clauses.push(Clause::Match(MatchClause {
            optional: false,
            pattern: Pattern { paths: match_paths },
            where_clause,
            for_update: false,
        }));
    }

    let source_create = if source_is_existing {
        NodePattern {
            variable: Some(source.variable.clone()),
            labels: LabelExpr::Empty,
            properties: None,
            where_clause: None,
        }
    } else {
        new_node_pattern(source, values.source.as_ref())
    };

    let target_create = if target_is_existing {
        NodePattern {
            variable: Some(target.variable.clone()),
            labels: LabelExpr::Empty,
            properties: None,
            where_clause: None,
        }
    } else {
        new_node_pattern(target, values.target.as_ref())
    };

    let rel = PatternElement::Relationship(RelationshipPattern {
        variable: None,
        types: LabelExpr::Disjunction(vec![edge.edge_type.clone()]),
        direction,
        range: None,
        properties: values.edge.as_ref().map(property_map_to_expr),
        where_clause: None,
    });

    let path = PathPattern {
        variable: None,
        elements: vec![
            PatternElement::Node(source_create),
            rel,
            PatternElement::Node(target_create),
        ],
        shortest_path_mode: None,
    };

    clauses.push(Clause::Create(CreateClause {
        pattern: Pattern { paths: vec![path] },
    }));

    Ok(Query::Single(Statement { clauses }))
}

/// Build a MATCH node pattern that rebinds an existing graph node by VID.
///
/// Uses `WHERE id(var) = <vid>` on the enclosing MATCH clause rather than
/// property matching.  Property-based matching breaks in schema mode because
/// internal columns (e.g. `overflow_json`) may appear as `Null`-valued
/// properties.  Since `x = null` is always *unknown* in three-valued logic,
/// the MATCH returns zero rows and the subsequent CREATE does nothing.
///
/// Returns `(NodePattern, Option<Expr>)` — the node pattern and an optional
/// VID-equality predicate for the MATCH WHERE clause.
fn match_node_from_binding(var_name: &str, bindings: &FactRow) -> (NodePattern, Option<Expr>) {
    if let Some(Value::Node(node)) = bindings.get(var_name) {
        let vid_i64 = node.vid.as_u64() as i64;
        let vid_filter = Expr::BinaryOp {
            left: Box::new(Expr::FunctionCall {
                name: "id".to_string(),
                args: vec![Expr::Variable(var_name.to_string())],
                distinct: false,
                window_spec: None,
            }),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(CypherLiteral::Integer(vid_i64))),
        };
        (
            NodePattern {
                variable: Some(var_name.to_string()),
                labels: LabelExpr::from_conjunction(node.labels.iter().cloned()),
                properties: None,
                where_clause: None,
            },
            Some(vid_filter),
        )
    } else {
        (
            NodePattern {
                variable: Some(var_name.to_string()),
                labels: LabelExpr::Empty,
                properties: None,
                where_clause: None,
            },
            None,
        )
    }
}

/// Build a MERGE query for DERIVE MERGE a, b.
///
/// Both endpoints are rebound by VID from `bindings`, as an existing endpoint
/// of a derived edge is: a bare `MERGE (a)-[:MERGED_WITH]->(b)` binds neither
/// variable, so it cannot run.
///
/// # Errors
///
/// [`LocyError::EvaluationError`] when `a` or `b` is not bound to a node.
pub fn build_merge_query(a: &str, b: &str, bindings: &FactRow) -> Result<Query, LocyError> {
    let mut match_paths = Vec::new();
    let mut vid_filters = Vec::new();
    for var in [a, b] {
        let (node, vid_filter) = match_node_from_binding(var, bindings);
        let vid_filter = vid_filter.ok_or_else(|| LocyError::EvaluationError {
            message: format!("DERIVE MERGE {a}, {b}: '{var}' is not bound to a node"),
        })?;
        match_paths.push(PathPattern {
            variable: None,
            elements: vec![PatternElement::Node(node)],
            shortest_path_mode: None,
        });
        vid_filters.push(vid_filter);
    }

    let source = PatternElement::Node(NodePattern {
        variable: Some(a.to_string()),
        labels: LabelExpr::Empty,
        properties: None,
        where_clause: None,
    });

    let rel = PatternElement::Relationship(RelationshipPattern {
        variable: None,
        types: LabelExpr::Disjunction(vec!["MERGED_WITH".to_string()]),
        direction: Direction::Outgoing,
        range: None,
        properties: None,
        where_clause: None,
    });

    let target = PatternElement::Node(NodePattern {
        variable: Some(b.to_string()),
        labels: LabelExpr::Empty,
        properties: None,
        where_clause: None,
    });

    let path = PathPattern {
        variable: None,
        elements: vec![source, rel, target],
        shortest_path_mode: None,
    };

    Ok(Query::Single(Statement {
        clauses: vec![
            Clause::Match(MatchClause {
                optional: false,
                pattern: Pattern { paths: match_paths },
                where_clause: combine_where_conditions(&vid_filters),
                for_update: false,
            }),
            Clause::Merge(MergeClause {
                pattern: Pattern { paths: vec![path] },
                on_match: vec![],
                on_create: vec![],
            }),
        ],
    }))
}

/// The pattern that creates a `NEW` node, with the values of its properties.
fn new_node_pattern(spec: &DeriveNodeSpec, properties: Option<&Properties>) -> NodePattern {
    NodePattern {
        variable: Some(spec.variable.clone()),
        labels: LabelExpr::from_conjunction(spec.labels.iter().cloned()),
        properties: properties.map(property_map_to_expr),
        where_clause: None,
    }
}

/// The properties a `NEW` node is created with: its declared property map
/// evaluated against the matched row, plus its Skolem id.
///
/// A `_skolem_id` the map names itself is replaced by the generated one, which
/// is the node's identity.
///
/// # Errors
///
/// [`LocyError`] when the map does not evaluate, or evaluates to a non-map.
fn new_node_properties(
    spec: &DeriveNodeSpec,
    bindings: &Bindings<'_>,
) -> Result<Properties, LocyError> {
    let mut props = match &spec.properties {
        Some(expr) => super::locy_derive::eval_map_expr(expr, bindings)?,
        None => Properties::new(),
    };
    props.retain(|_, v| !matches!(v, Value::Null));
    props.insert(
        "_skolem_id".to_string(),
        Value::String(generate_skolem_id(&spec.variable, bindings.row())),
    );
    Ok(props)
}

/// A property map as the literal a `CREATE` stores it from, keys in order.
fn property_map_to_expr(map: &Properties) -> Expr {
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    Expr::Map(
        keys.into_iter()
            .map(|k| (k.clone(), property_value_to_expr(&map[k])))
            .collect(),
    )
}

/// A property value as the literal a `CREATE` stores it from.
///
/// Unlike [`value_to_expr`], every value keeps its type. A list stays a list, and a vector is written
/// as one, so the write path converts it to the property's declared form as it
/// does any Cypher-written list. An entity cannot be a property; it is its
/// canonical text.
fn property_value_to_expr(v: &Value) -> Expr {
    match v {
        Value::Null => Expr::Literal(CypherLiteral::Null),
        Value::Bool(b) => Expr::Literal(CypherLiteral::Bool(*b)),
        Value::Int(i) => Expr::Literal(CypherLiteral::Integer(*i)),
        Value::Float(f) => Expr::Literal(CypherLiteral::Float(*f)),
        Value::String(s) => Expr::Literal(CypherLiteral::String(s.clone())),
        Value::List(items) => Expr::List(items.iter().map(property_value_to_expr).collect()),
        Value::Map(map) => property_map_to_expr(map),
        Value::Vector(values) => Expr::List(
            values
                .iter()
                .map(|f| Expr::Literal(CypherLiteral::Float(f64::from(*f))))
                .collect(),
        ),
        // Not `Debug`: this literal is persisted, and a `Debug` rendering of a
        // map-bearing value follows `HashMap` order.
        Value::Node(_) | Value::Edge(_) | Value::Path(_) => {
            Expr::Literal(CypherLiteral::String(v.canonical_string()))
        }
        other => Expr::Literal(CypherLiteral::tagged(other)),
    }
}

/// Generate a deterministic Skolem ID for a NEW node based on its variable name and bindings.
pub fn generate_skolem_id(var_name: &str, bindings: &FactRow) -> String {
    use std::collections::BTreeMap;
    let sorted: BTreeMap<&String, &Value> = bindings.iter().collect();
    let mut parts = vec![var_name.to_string()];
    for (k, v) in &sorted {
        parts.push(format!("{}={}", k, value_to_string(v)));
    }
    parts.join("::")
}

/// Render one binding for the Skolem id.
///
/// The scalar arms keep their plain spelling because the id is persisted and
/// human-legible. Everything else — in practice a `Value::Node`, which
/// `enrich_vids_with_nodes` substitutes for the vid column before this runs —
/// goes through the canonical rendering.
///
/// That catch-all was `format!("{v:?}")`, which put `Node.properties` through
/// `HashMap` iteration order. Since `RandomState` is seeded per map instance,
/// a five-property node produced a different "deterministic" id on each call
/// *within one process* (#252).
fn value_to_string(v: &Value) -> String {
    match v {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) => f.to_string(),
        Value::String(s) => s.clone(),
        other => other.canonical_string(),
    }
}

pub(crate) fn value_to_expr(v: &Value) -> Expr {
    match v {
        Value::Null => Expr::Literal(CypherLiteral::Null),
        Value::Bool(b) => Expr::Literal(CypherLiteral::Bool(*b)),
        Value::Int(i) => Expr::Literal(CypherLiteral::Integer(*i)),
        Value::Float(f) => Expr::Literal(CypherLiteral::Float(*f)),
        Value::String(s) => Expr::Literal(CypherLiteral::String(s.clone())),
        // Same defect as `value_to_string` above, and with a longer reach: this
        // literal is spliced into a CREATE, so a `Debug` rendering of a map-
        // bearing value was *persisted* as a property.
        other => Expr::Literal(CypherLiteral::String(other.canonical_string())),
    }
}

pub(crate) fn combine_where_conditions(conditions: &[Expr]) -> Option<Expr> {
    if conditions.is_empty() {
        return None;
    }
    let mut combined = conditions[0].clone();
    for cond in &conditions[1..] {
        combined = Expr::BinaryOp {
            left: Box::new(combined),
            op: BinaryOp::And,
            right: Box::new(cond.clone()),
        };
    }
    Some(combined)
}
