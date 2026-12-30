// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! DERIVE command execution via `LocyExecutionContext`.
//!
//! Extracted from `uni-locy/src/orchestrator/mod.rs::derive_command`.
//! Uses `LocyExecutionContext` for fact lookup and mutation execution.
//!
//! Supports two modes:
//! - **execute mode** (`derive_command`): immediately applies mutations via `ctx.execute_mutation()`
//! - **collect mode** (`collect_derive_facts`): collects Cypher ASTs + vertex/edge data for deferred application

use std::collections::{BTreeSet, HashMap};

use uni_common::Properties;
use uni_cypher::ast::Query;
use uni_cypher::locy_ast::{DeriveClause, DeriveCommand, DerivePattern, RuleOutput};
use uni_locy::binding_plan::VarSource;
use uni_locy::incremental::{MutationFootprint, query_footprint};
use uni_locy::result::DerivedEdge;
use uni_locy::types::{CompiledClause, CompiledRule};
use uni_locy::{ClauseBindingPlan, ColumnKind, CompiledProgram, FactRow, LocyError, LocyStats};

use super::locy_ast_builder::{PatternValues, derive_statements, pattern_values};
use super::locy_delta::{RowStore, resolve_clause_with_is_refs};
use super::locy_eval::{Bindings, eval_bound, eval_bound_condition};
use super::locy_traits::LocyExecutionContext;
use crate::query::executor::result_normalizer::ResultNormalizer;

/// Output of `collect_derive_facts()` — collected but not yet executed.
pub struct CollectedDeriveOutput {
    pub queries: Vec<Query>,
    pub vertices: HashMap<String, Vec<Properties>>,
    pub edges: Vec<DerivedEdge>,
    pub affected: usize,
    /// The ids of the existing nodes the queries name (a DERIVE head's
    /// bound endpoints). A replay finds each by this id, so each must exist
    /// where the queries are replayed.
    pub bound_vids: BTreeSet<u64>,
}

/// Execute a top-level DERIVE command (auto-apply mode).
///
/// Evaluates each DERIVE clause of the rule, its IS references against
/// `derived_store` (the issuing command's store), applies the command's WHERE
/// to the clause's rows, and writes each through that clause's head via
/// `ctx.execute_mutation()`.
pub async fn derive_command(
    dc: &DeriveCommand,
    program: &CompiledProgram,
    ctx: &dyn LocyExecutionContext,
    derived_store: &RowStore,
    stats: &mut LocyStats,
) -> Result<usize, LocyError> {
    derive_command_footprint(dc, program, ctx, derived_store, stats)
        .await
        .map(|(affected, _)| affected)
}

/// Executes a DERIVE command as [`derive_command`] does, and also returns
/// the footprint of the mutations it ran (empty when it derived nothing).
///
/// A caller that keeps facts across commands (an `ASSUME` body) needs the
/// footprint to tell which of them the DERIVE made stale.
///
/// # Errors
///
/// A rule lookup, `WHERE` evaluation or mutation failure, or a rule whose
/// DERIVE clauses state what a DERIVE cannot honor (FOLD, REQUIRE, BEST BY,
/// differing PRIORITY, an endpoint that is no node); nothing is written then.
pub async fn derive_command_footprint(
    dc: &DeriveCommand,
    program: &CompiledProgram,
    ctx: &dyn LocyExecutionContext,
    derived_store: &RowStore,
    stats: &mut LocyStats,
) -> Result<(usize, MutationFootprint), LocyError> {
    let collected = collect_derive_facts_inner(dc, program, ctx, derived_store).await?;
    let mut footprint = MutationFootprint::default();
    for query in &collected.queries {
        footprint.extend(&query_footprint(query));
    }
    for statement in batch_derive_statements(collected.queries) {
        ctx.execute_mutation(statement.query, statement.params)
            .await?;
        // One per derived fact, however many statements wrote them.
        stats.mutations_executed += statement.facts;
    }
    Ok((collected.affected, footprint))
}

/// The parameter a batched DERIVE statement unwinds, and the variable it
/// unwinds each fact's ids into.
const DERIVE_FACTS_PARAM: &str = "__derive_facts";
const DERIVE_FACT_VAR: &str = "__derive_fact";

/// The start of the keys that hold a fact's relationship properties, beside
/// its ids, which the variables of the head name.
const DERIVE_PROPERTY_KEY: &str = "__derive_property_";

/// The most facts one batched statement carries: beyond the `UNWIND` list
/// size the planner turns into an id filter on the scans, a statement would
/// scan its labels whole.
const DERIVE_BATCH_SIZE: usize = 10_000;

/// A statement writing one or more DERIVE facts.
struct DeriveStatement {
    query: Query,
    params: uni_common::Params,
    /// The facts the statement writes.
    facts: usize,
}

/// Writes DERIVE facts that differ only in the nodes they connect and in the
/// values of the relationship's properties with one statement, not one each.
///
/// A fact between existing nodes is written by
/// `MATCH (a), (b) WHERE id(a) = X AND id(b) = Y CREATE (a)-[:T]->(b)`
/// (`build_create_from_derive_pattern`). A thousand facts were a thousand
/// such statements, each planned and run on its own. Statements equal up to
/// the ids and values are grouped and run as
/// `UNWIND $__derive_facts AS f MATCH (a), (b) WHERE id(a) = f.a AND id(b) = f.b CREATE …`,
/// each property read from `f` too,
/// in the order their first fact appeared. A statement of any other shape
/// (a `NEW` node, `DERIVE MERGE`), and a group of one, runs as it was built.
fn batch_derive_statements(queries: Vec<Query>) -> Vec<DeriveStatement> {
    use uni_common::Value;

    enum Group {
        Single(Query),
        Batch {
            template: Query,
            first: Query,
            rows: Vec<Value>,
        },
    }
    let mut groups: Vec<Group> = Vec::new();
    for query in queries {
        let Some((template, row)) = lift_fact(&query) else {
            groups.push(Group::Single(query));
            continue;
        };
        let existing = groups.iter_mut().find_map(|g| match g {
            Group::Batch {
                template: t, rows, ..
            } if *t == template => Some(rows),
            _ => None,
        });
        match existing {
            Some(rows) => rows.push(row),
            None => groups.push(Group::Batch {
                template,
                first: query,
                rows: vec![row],
            }),
        }
    }

    let mut statements = Vec::new();
    for group in groups {
        match group {
            Group::Single(query) => statements.push(DeriveStatement {
                query,
                params: uni_common::Params::new(),
                facts: 1,
            }),
            Group::Batch { first, rows, .. } if rows.len() == 1 => {
                statements.push(DeriveStatement {
                    query: first,
                    params: uni_common::Params::new(),
                    facts: 1,
                });
            }
            Group::Batch { template, rows, .. } => {
                for chunk in rows.chunks(DERIVE_BATCH_SIZE) {
                    statements.push(DeriveStatement {
                        query: template.clone(),
                        params: uni_common::Params::from([(
                            DERIVE_FACTS_PARAM.to_string(),
                            Value::List(chunk.to_vec()),
                        )]),
                        facts: chunk.len(),
                    });
                }
            }
        }
    }
    statements
}

/// `query` with the node ids and property values it states lifted into a row
/// of the unwound parameter: the statement every fact of its shape shares, and
/// this fact's row. `None` unless `query` is
/// `MATCH … WHERE id(v) = <int> [AND …] CREATE ()-[:T {k: <literal>, …}]->()`
/// with nothing else in its `WHERE`.
fn lift_fact(query: &Query) -> Option<(Query, uni_common::Value)> {
    use uni_common::Value;
    use uni_cypher::ast::{
        BinaryOp, Clause, CypherLiteral, Expr, MatchClause, NodePattern, PatternElement,
        RelationshipPattern, Statement, UnwindClause,
    };

    fn lift(expr: &Expr, row: &mut HashMap<String, Value>) -> Option<Expr> {
        match expr {
            Expr::BinaryOp {
                left,
                op: BinaryOp::And,
                right,
            } => Some(Expr::BinaryOp {
                left: Box::new(lift(left, row)?),
                op: BinaryOp::And,
                right: Box::new(lift(right, row)?),
            }),
            Expr::BinaryOp {
                left,
                op: BinaryOp::Eq,
                right,
            } => {
                let Expr::FunctionCall { name, args, .. } = left.as_ref() else {
                    return None;
                };
                let [Expr::Variable(variable)] = args.as_slice() else {
                    return None;
                };
                let Expr::Literal(CypherLiteral::Integer(id)) = right.as_ref() else {
                    return None;
                };
                if name != "id" || row.insert(variable.clone(), Value::Int(*id)).is_some() {
                    return None;
                }
                Some(Expr::BinaryOp {
                    left: left.clone(),
                    op: BinaryOp::Eq,
                    right: Box::new(Expr::Property(
                        Box::new(Expr::Variable(DERIVE_FACT_VAR.to_string())),
                        variable.clone(),
                    )),
                })
            }
            _ => None,
        }
    }

    /// Replaces each value of a literal property map by a read of the row.
    fn lift_properties(map: &mut Expr, row: &mut HashMap<String, Value>) -> Option<()> {
        // The builder writes evaluated values, so the map reads nothing.
        let (empty, params) = (FactRow::new(), uni_common::Params::new());
        let constants = Bindings::with_params(&empty, &params);
        let Expr::Map(entries) = map else {
            return None;
        };
        for (i, (_, value)) in entries.iter_mut().enumerate() {
            // By position: a property's name may be one the planner reads as
            // an engine column.
            let key = format!("{DERIVE_PROPERTY_KEY}{i}");
            let lifted = eval_bound(value, &constants).ok()?.into_owned();
            if row.insert(key.clone(), lifted).is_some() {
                return None;
            }
            *value = Expr::Property(Box::new(Expr::Variable(DERIVE_FACT_VAR.to_string())), key);
        }
        Some(())
    }

    let Query::Single(statement) = query else {
        return None;
    };
    let [Clause::Match(m), Clause::Create(create)] = statement.clauses.as_slice() else {
        return None;
    };
    let mut row = HashMap::new();
    let where_clause = lift(m.where_clause.as_ref()?, &mut row)?;
    let mut create = create.clone();
    for element in create
        .pattern
        .paths
        .iter_mut()
        .flat_map(|p| &mut p.elements)
    {
        match element {
            PatternElement::Relationship(RelationshipPattern {
                properties: Some(map),
                ..
            }) => lift_properties(map, &mut row)?,
            // A NEW node: its Skolem id is its own.
            PatternElement::Node(NodePattern {
                properties: Some(_),
                ..
            }) => return None,
            _ => {}
        }
    }
    let template = Query::Single(Statement {
        clauses: vec![
            Clause::Unwind(UnwindClause {
                expr: Expr::Parameter(DERIVE_FACTS_PARAM.to_string()),
                variable: DERIVE_FACT_VAR.to_string(),
            }),
            Clause::Match(MatchClause {
                where_clause: Some(where_clause),
                ..m.clone()
            }),
            Clause::Create(create),
        ],
    });
    Some((template, Value::Map(row)))
}

/// Collect derived facts without executing mutations (collect mode).
///
/// Returns the Cypher ASTs, vertex data, and edge data for deferred
/// application via `tx.apply()`.
pub async fn collect_derive_facts(
    dc: &DeriveCommand,
    program: &CompiledProgram,
    ctx: &dyn LocyExecutionContext,
    derived_store: &RowStore,
) -> Result<CollectedDeriveOutput, LocyError> {
    collect_derive_facts_inner(dc, program, ctx, derived_store).await
}

/// Shared implementation for both execute and collect modes.
async fn collect_derive_facts_inner(
    dc: &DeriveCommand,
    program: &CompiledProgram,
    ctx: &dyn LocyExecutionContext,
    derived_store: &RowStore,
) -> Result<CollectedDeriveOutput, LocyError> {
    let rule_name = dc.rule_name.to_string();
    let rule = program
        .rule_catalog
        .get(&rule_name)
        .ok_or_else(|| LocyError::EvaluationError {
            message: format!("rule '{}' not found for DERIVE command", rule_name),
        })?;

    refuse_unhonored_parts(&rule_name, rule)?;

    let params = ctx.params();
    let mut all_queries = Vec::new();
    let mut all_vertices: HashMap<String, Vec<Properties>> = HashMap::new();
    let mut all_edges = Vec::new();
    let mut affected = 0;
    let mut bound_vids = BTreeSet::new();

    for clause in &rule.clauses {
        // A YIELD clause of the rule derives facts, not graph structure.
        if let RuleOutput::Derive(derive_clause) = &clause.output {
            let head = bound_endpoints(derive_clause);
            // The clause's own rows, evaluated in the state the command runs
            // in: the fixpoint does not evaluate DERIVE clauses, and `ctx`
            // reads an ASSUME body's hypothetical graph.
            let rows = resolve_clause_with_is_refs(
                clause,
                ctx,
                derived_store,
                &program.rule_catalog,
                None,
            )
            .await?;
            for row in &rows {
                if let Some(where_expr) = &dc.where_expr {
                    let bindings = Bindings::with_params(row, params);
                    if !eval_bound_condition(where_expr, &bindings, "DERIVE WHERE")? {
                        continue;
                    }
                }
                for row in expand_group_bindings(&head, row) {
                    let values =
                        pattern_values(derive_clause, &Bindings::with_params(&row, params))?;
                    let queries = derive_statements(derive_clause, &row, &values)?;
                    affected += queries.len();
                    if !queries.is_empty() {
                        bound_vids.extend(head.iter().filter_map(|var| match row.get(*var) {
                            Some(uni_common::Value::Node(n)) => Some(n.vid.as_u64()),
                            _ => None,
                        }));
                    }

                    // Extract vertex/edge data for inspection
                    extract_vertex_edge_data(
                        derive_clause,
                        &row,
                        &values,
                        &mut all_vertices,
                        &mut all_edges,
                    );

                    all_queries.extend(queries);
                }
            }
        }
    }

    Ok(CollectedDeriveOutput {
        queries: all_queries,
        vertices: all_vertices,
        edges: all_edges,
        affected,
        bound_vids,
    })
}

/// How to derive from groups or a ranking.
const FOLD_ADVICE: &str = "State it in a rule with YIELD KEY and derive from that rule with IS: \
     `CREATE RULE big AS MATCH .. FOLD .. REQUIRE .. YIELD KEY a, ..`, then \
     `MATCH (a) WHERE a IS big DERIVE ..`";

/// Refuses a rule whose DERIVE clauses state what a DERIVE cannot honor.
///
/// FOLD groups rows by the KEY, and REQUIRE, a post-FOLD WHERE, BEST BY and
/// PRIORITY then drop some; a DERIVE head declares no KEY. An endpoint that
/// nothing binds to a node is no endpoint. Ignoring them wrote what the
/// conditions discard, and a blank node for the endpoint.
///
/// Checked when a command names the rule and before it reads a row, not by the
/// compiler: a registered rule is compiled again at every open, and one that
/// no longer compiles would keep the store from opening.
///
/// # Errors
///
/// [`LocyError::EvaluationError`] naming the clause part or the endpoint.
fn refuse_unhonored_parts(rule_name: &str, rule: &CompiledRule) -> Result<(), LocyError> {
    let refuse = |message: String| {
        Err(LocyError::EvaluationError {
            message: format!("DERIVE {rule_name}: {message}"),
        })
    };
    let derives = |clause: &&CompiledClause| matches!(clause.output, RuleOutput::Derive(_));
    if !rule.clauses.iter().any(|clause| derives(&clause)) {
        return Ok(());
    }
    // One priority for every clause drops nothing.
    if rule
        .clauses
        .windows(2)
        .any(|pair| pair[0].priority != pair[1].priority)
    {
        return refuse(
            "the clauses have different PRIORITY values, which choose among the facts of a KEY, \
             and a DERIVE head declares no KEY. State the PRIORITY in a rule with YIELD KEY and \
             derive from that rule with IS"
                .to_string(),
        );
    }
    for clause in rule.clauses.iter().filter(derives) {
        let CompiledClause {
            match_pattern: _,
            where_conditions: _,
            along,
            fold,
            require,
            having,
            best_by,
            output,
            priority: _,
            model_invocations: _,
            hidden_yield_cols: _,
            binding,
        } = clause;
        let grouped = [
            ("FOLD", !fold.is_empty()),
            ("REQUIRE", !require.is_empty()),
            ("WHERE after FOLD", !having.is_empty()),
            ("BEST BY", best_by.is_some()),
        ];
        let stated: Vec<&str> = grouped
            .into_iter()
            .filter_map(|(part, stated)| stated.then_some(part))
            .collect();
        if !stated.is_empty() {
            return refuse(format!(
                "{} cannot be applied, since a DERIVE head declares no KEY to group by. {FOLD_ADVICE}",
                stated.join(", "),
            ));
        }
        let (RuleOutput::Derive(head), Some(plan)) = (output, binding.plan()) else {
            continue;
        };
        for endpoint in bound_endpoints(head) {
            let computed =
                along.iter().any(|a| a.name == endpoint) || plan.exposure.contains_key(endpoint);
            if computed {
                continue;
            }
            match plan.scope.get(endpoint) {
                None => {
                    return refuse(format!(
                        "'{endpoint}' in the head is not bound to a node: nothing in the rule's \
                         body binds it. Write (NEW {endpoint}:Label) to create a node; a NEW node \
                         is known only in the pattern that creates it"
                    ));
                }
                Some(source) if holds_relationship(plan, source) => {
                    return refuse(format!(
                        "'{endpoint}' in the head is not bound to a node but to a relationship"
                    ));
                }
                // A list of a quantified group is derived from per item, and
                // the kind of a computed value is known only from the value.
                Some(_) => {}
            }
        }
    }
    Ok(())
}

/// Whether the binder of a variable makes it a relationship in every row.
fn holds_relationship(plan: &ClauseBindingPlan, source: &VarSource) -> bool {
    match source {
        VarSource::Match(kind) => *kind == ColumnKind::Edge,
        VarSource::RefPosition { r, pos } => plan.refs[*r].positions[*pos].kind == ColumnKind::Edge,
        VarSource::Generator { .. } | VarSource::YieldAlias(_) => false,
    }
}

/// Expand a bindings row over any group variables the DERIVE head references.
///
/// A variable bound inside a quantified path pattern is a GQL group variable —
/// a list with one element per iteration of the quantifier — so a head that
/// references one is asking to derive a fact *per iteration*. Rather than
/// giving the head a list where it expects a node (which produced a derived
/// edge with an empty target), bind the i-th element of every referenced group
/// variable and emit one row per iteration. This is the implicit `UNWIND` a
/// user would otherwise have to write by hand.
///
/// Rows that reference no group variable are returned unchanged, so the common
/// case allocates nothing beyond the clone.
///
/// `endpoints` are the head's [`bound_endpoints`].
fn expand_group_bindings(endpoints: &[&str], row: &FactRow) -> Vec<FactRow> {
    use uni_common::Value;

    // Group variables all have one element per iteration, so they are the same
    // length and are zipped by index — not crossed. Position i of every list is
    // iteration i of the same match.
    // Locy's fact rows come from the raw read path, so a list element arrives
    // as a node-shaped map rather than a `Value::Node`. Normalize it to the
    // same shape a singleton binding has, or the head sees a map where it
    // expects a node.
    let as_nodes = |items: &[Value]| -> Option<Vec<Value>> {
        items
            .iter()
            .map(|v| match ResultNormalizer::normalize_value(v.clone()) {
                Ok(node @ Value::Node(_)) => Some(node),
                _ => None,
            })
            .collect()
    };

    let grouped: Vec<(&str, Vec<Value>)> = endpoints
        .iter()
        .filter_map(|var| match row.get(*var) {
            Some(Value::List(items)) => as_nodes(items).map(|nodes| (*var, nodes)),
            _ => None,
        })
        .collect();

    if grouped.is_empty() {
        return vec![row.clone()];
    }

    let iterations = grouped
        .iter()
        .map(|(_, items)| items.len())
        .min()
        .unwrap_or(0);
    (0..iterations)
        .map(|i| {
            let mut expanded = row.clone();
            for (name, items) in &grouped {
                expanded.insert((*name).to_string(), items[i].clone());
            }
            expanded
        })
        .collect()
}

/// The endpoints of a DERIVE head that name a node of the body, in order.
///
/// A `NEW` endpoint is none: it names the node it creates.
fn bound_endpoints(derive_clause: &DeriveClause) -> Vec<&str> {
    match derive_clause {
        DeriveClause::Patterns(patterns) => patterns
            .iter()
            .flat_map(|p| [&p.source, &p.target])
            .filter(|spec| !spec.is_new)
            .map(|spec| spec.variable.as_str())
            .collect(),
        DeriveClause::Merge(a, b) => vec![a.as_str(), b.as_str()],
    }
}

/// Extract vertex and edge inspection data from a DeriveClause + bindings row.
///
/// `values` are the head's [`pattern_values`] for `row`.
fn extract_vertex_edge_data(
    derive_clause: &DeriveClause,
    row: &FactRow,
    values: &[PatternValues],
    vertices: &mut HashMap<String, Vec<Properties>>,
    edges: &mut Vec<DerivedEdge>,
) {
    match derive_clause {
        DeriveClause::Patterns(patterns) => {
            for (pattern, values) in patterns.iter().zip(values) {
                extract_from_pattern(pattern, row, values, vertices, edges);
            }
        }
        DeriveClause::Merge(a, b) => {
            // MERGE produces an edge between two existing nodes, no new vertices
            let source_props = node_properties_from_binding(a, row);
            let target_props = node_properties_from_binding(b, row);
            edges.push(DerivedEdge {
                edge_type: "MERGED_WITH".to_string(),
                source_label: node_label_from_binding(a, row),
                source_properties: source_props,
                target_label: node_label_from_binding(b, row),
                target_properties: target_props,
                edge_properties: Properties::new(),
            });
        }
    }
}

/// Extract vertex/edge data from a single DerivePattern.
fn extract_from_pattern(
    pattern: &DerivePattern,
    row: &FactRow,
    values: &PatternValues,
    vertices: &mut HashMap<String, Vec<Properties>>,
    edges: &mut Vec<DerivedEdge>,
) {
    let source = &pattern.source;
    let target = &pattern.target;
    let edge = &pattern.edge;

    let source_label = source
        .labels
        .first()
        .cloned()
        .unwrap_or_else(|| node_label_from_binding(&source.variable, row));
    let target_label = target
        .labels
        .first()
        .cloned()
        .unwrap_or_else(|| node_label_from_binding(&target.variable, row));

    // A NEW node has no binding in the row: its properties are the ones it
    // is created with.
    let source_props = match &values.source {
        Some(created) => created.clone(),
        None => node_properties_from_binding(&source.variable, row),
    };
    let target_props = match &values.target {
        Some(created) => created.clone(),
        None => node_properties_from_binding(&target.variable, row),
    };

    if source.is_new {
        vertices
            .entry(source_label.clone())
            .or_default()
            .push(source_props.clone());
    }
    if target.is_new {
        vertices
            .entry(target_label.clone())
            .or_default()
            .push(target_props.clone());
    }

    edges.push(DerivedEdge {
        edge_type: edge.edge_type.clone(),
        source_label,
        source_properties: source_props,
        target_label,
        target_properties: target_props,
        edge_properties: values.edge.clone().unwrap_or_default(),
    });
}

/// Extract properties from a binding row for a node variable.
fn node_properties_from_binding(var: &str, row: &FactRow) -> Properties {
    use uni_common::Value;
    match row.get(var) {
        Some(Value::Node(node)) => node.properties.clone(),
        Some(Value::Map(map)) => map.clone(),
        _ => Properties::new(),
    }
}

/// Extract the label from a binding row for a node variable.
fn node_label_from_binding(var: &str, row: &FactRow) -> String {
    use uni_common::Value;
    match row.get(var) {
        Some(Value::Node(node)) => node.labels.first().cloned().unwrap_or_default(),
        _ => String::new(),
    }
}

/// Evaluates a derived edge's or `NEW` node's property map against a row.
///
/// An evaluation error, or a value that is not a map, is an error; both used to
/// report the derived edge with no properties at all.
pub(super) fn eval_map_expr(
    expr: &uni_cypher::ast::Expr,
    bindings: &Bindings<'_>,
) -> Result<Properties, LocyError> {
    use uni_common::Value;
    match eval_bound(expr, bindings)?.into_owned() {
        Value::Map(m) => Ok(m),
        other => Err(LocyError::TypeError {
            message: format!("DERIVE properties must be a map, got {other:?}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use uni_common::{Node, Value, Vid};
    use uni_cypher::locy_ast::{DeriveEdgeSpec, DeriveNodeSpec};

    use super::*;

    /// The head `(a)-[:X {w: <w>, u: 'k'}]->(<target>)`.
    fn head(w: &str, target: DeriveNodeSpec) -> DeriveClause {
        DeriveClause::Patterns(vec![DerivePattern {
            source: endpoint("a", false),
            edge: DeriveEdgeSpec {
                edge_type: "X".to_string(),
                properties: Some(
                    uni_cypher::parse_expression(&format!("{{w: {w}, u: 'k'}}")).expect("parse"),
                ),
            },
            target,
            direction: uni_cypher::ast::Direction::Outgoing,
        }])
    }

    fn endpoint(variable: &str, is_new: bool) -> DeriveNodeSpec {
        DeriveNodeSpec {
            is_new,
            variable: variable.to_string(),
            labels: Vec::new(),
            properties: None,
        }
    }

    fn node(vid: u64) -> Value {
        Value::Node(Node {
            vid: Vid::from(vid),
            labels: vec!["N".to_string()],
            properties: Properties::new(),
        })
    }

    /// The statements that write one fact per value, from node `i` to `i + 100`.
    fn statements(head: &DeriveClause, values: &[Value]) -> Vec<DeriveStatement> {
        let params = uni_common::Params::new();
        let queries = values
            .iter()
            .zip(0u64..)
            .flat_map(|(value, i)| {
                let row = FactRow::from([
                    ("a".to_string(), node(i)),
                    ("b".to_string(), node(i + 100)),
                    ("v".to_string(), value.clone()),
                ]);
                let values = pattern_values(head, &Bindings::with_params(&row, &params))
                    .expect("the maps evaluate");
                derive_statements(head, &row, &values).expect("the endpoints are nodes")
            })
            .collect();
        batch_derive_statements(queries)
    }

    /// Facts whose relationship differs in its values share one statement, and
    /// each keeps its value, of whatever type.
    #[test]
    fn facts_of_different_values_share_a_statement() {
        let values = [
            Value::Int(1),
            Value::Float(1.0),
            Value::Null,
            Value::from("x"),
            Value::List(vec![Value::Int(1), Value::from("y")]),
        ];
        let statements = statements(&head("v", endpoint("b", false)), &values);
        assert_eq!(statements.len(), 1);
        assert_eq!(statements[0].facts, values.len());
        let Some(Value::List(rows)) = statements[0].params.get(DERIVE_FACTS_PARAM) else {
            panic!("a batched statement unwinds its facts");
        };
        for ((row, value), i) in rows.iter().zip(&values).zip(0i64..) {
            let expected = HashMap::from([
                ("a".to_string(), Value::Int(i)),
                ("b".to_string(), Value::Int(i + 100)),
                // `u` and `w`: the builder writes the keys in order.
                (format!("{DERIVE_PROPERTY_KEY}0"), Value::from("k")),
                (format!("{DERIVE_PROPERTY_KEY}1"), value.clone()),
            ]);
            assert_eq!(*row, Value::Map(expected));
        }
    }

    /// A statement that creates a node carries that node's own identity.
    #[test]
    fn a_new_node_has_a_statement_of_its_own() {
        let mut target = endpoint("z", true);
        target.labels = vec!["Z".to_string()];
        let statements = statements(&head("v", target), &[Value::Int(1), Value::Int(1)]);
        assert_eq!(statements.len(), 2);
        assert!(statements.iter().all(|s| s.facts == 1));
    }
}
