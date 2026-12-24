// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What each name of a statement is bound to, clause by clause.
//!
//! The planner resolves a pattern variable that is already bound to its
//! binding, and authorization ([`crate::authz`]) counts an unlabelled pattern
//! as every label unless its variable is a node something judged already
//! bound. Both ask the same question, so both read the answer here: a second
//! set of scope rules would differ, and each difference is a pattern matched
//! but not judged.

// Rust guideline compliant

use std::collections::HashSet;

use crate::authz::Misused;
use anyhow::{Result, anyhow};
use uni_common::Value;
use uni_cypher::ast::{
    CallClause, CallKind, Clause, CypherLiteral, Expr, NodePattern, PathPattern, Pattern,
    PatternElement, Query, RelationshipPattern, RemoveItem, ReturnItem, SetItem,
};
use uni_cypher::visit::{Visitor, walk_node_pattern, walk_relationship_pattern};

/// Type of variable in scope for semantic validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VariableType {
    /// Node variable (from MATCH (n), CREATE (n), etc.)
    Node,
    /// Edge/relationship variable (from `MATCH ()-[r]->()`, etc.)
    Edge,
    /// Path variable (from `MATCH p = (a)-[*]->(b)`, etc.)
    Path,
    /// A list of nodes: a GQL group variable bound by a quantified path
    /// pattern, or the result of `nodes(p)`.
    ///
    /// Deliberately a distinct variant rather than a `List(Box<VariableType>)`
    /// payload: `VariableType` is `Copy` and is compared by equality at ~90
    /// sites, so every one of those comparisons excludes a list *by
    /// construction* — using a group variable where a node is expected fails
    /// without a bespoke check at each site.
    NodeList,
    /// A list of relationships: a group variable bound by a quantified path
    /// pattern, a variable-length pattern's step variable, `shortestPath`'s
    /// bound relationship, or the result of `relationships(p)`.
    EdgeList,
    /// Scalar variable (from WITH expr AS x, UNWIND list AS item, etc.)
    /// Could hold a map or dynamic value — property access is allowed.
    Scalar,
    /// Scalar from a known non-graph literal (int, float, bool, string, list).
    /// Property access is NOT allowed on these at compile time.
    ScalarLiteral,
    /// A value whose type is not known: a name imported by
    /// `plan_with_scope`, a procedure's result, a node list read from a value
    /// that is not known to be a path.
    ///
    /// Compatible with any type, so nothing is refused for it at compile time.
    /// It is not evidence of one either: a pattern that names such a variable
    /// is planned over its value checked at run time (`checked_bindings` in
    /// the planner), and authorization counts it as any label and type.
    Imported,
    /// `null`, which every type has. It says nothing about what a name holds
    /// beside it: `coalesce(null, n)` is what `n` is.
    Null,
}

impl VariableType {
    /// Returns true if this type is compatible with the expected type.
    ///
    /// `Imported` is always compatible because the actual type is unknown at
    /// plan time, and `Null` because every type has a null.
    pub(crate) fn is_compatible_with(self, expected: VariableType) -> bool {
        self == expected
            || self.is_open()
            // ScalarLiteral behaves like Scalar for compatibility checks
            || (self == VariableType::ScalarLiteral && expected == VariableType::Scalar)
    }

    /// Whether the type is still to be learned: unknown, or only `null` seen.
    pub(crate) fn is_open(self) -> bool {
        matches!(self, VariableType::Imported | VariableType::Null)
    }

    /// Whether the value is known to be made of graph elements.
    fn is_graph(self) -> bool {
        matches!(
            self,
            VariableType::Node
                | VariableType::Edge
                | VariableType::Path
                | VariableType::NodeList
                | VariableType::EdgeList
        )
    }

    /// Whether no value of this type is `expected`, a node, a relationship or
    /// a list of relationships.
    ///
    /// [`Self::Scalar`] says no more than that the type was not worked out
    /// (`head(collect(n))` has it), and a list literal is a
    /// [`Self::ScalarLiteral`], so neither rules out what it may hold.
    pub(crate) fn never_matches(self, expected: VariableType) -> bool {
        match self {
            VariableType::Scalar | VariableType::Imported | VariableType::Null => false,
            VariableType::ScalarLiteral => expected != VariableType::EdgeList,
            graph => graph != expected,
        }
    }

    /// The type of a variable that holds `value`.
    pub(crate) fn of_value(value: &Value) -> Self {
        match value {
            Value::Null => VariableType::Null,
            Value::Node(_) => VariableType::Node,
            Value::Edge(_) => VariableType::Edge,
            Value::Path(_) => VariableType::Path,
            Value::Map(_) => VariableType::Scalar,
            Value::List(items) => match items
                .iter()
                .map(VariableType::of_value)
                .reduce(VariableType::joined)
            {
                Some(VariableType::Node) => VariableType::NodeList,
                Some(VariableType::Edge) => VariableType::EdgeList,
                _ => VariableType::ScalarLiteral,
            },
            _ => VariableType::ScalarLiteral,
        }
    }

    /// The type of a value that is one of `self` or `other`.
    ///
    /// `Null` is neutral. An unknown type stays unknown, and a graph type
    /// beside a plain value becomes unknown: it is no evidence of what the
    /// other holds. Two different graph types make a value of neither.
    pub(crate) fn joined(self, other: Self) -> Self {
        match (self, other) {
            (a, b) if a == b => a,
            (VariableType::Null, t) | (t, VariableType::Null) => t,
            (
                VariableType::Scalar | VariableType::ScalarLiteral,
                VariableType::Scalar | VariableType::ScalarLiteral,
            ) => VariableType::Scalar,
            (a, b) if a.is_graph() && b.is_graph() => VariableType::Scalar,
            _ => VariableType::Imported,
        }
    }
}

/// Information about a variable in scope during planning.
#[derive(Debug, Clone)]
pub struct VariableInfo {
    /// Variable name as written in the query.
    pub name: String,
    /// Semantic type of the variable.
    pub var_type: VariableType,
}

impl VariableInfo {
    pub fn new(name: String, var_type: VariableType) -> Self {
        Self { name, var_type }
    }
}

/// Find a variable in scope by name.
pub(crate) fn find_var_in_scope<'a>(
    vars: &'a [VariableInfo],
    name: &str,
) -> Option<&'a VariableInfo> {
    vars.iter().find(|v| v.name == name)
}

/// Check if a variable is in scope.
pub(crate) fn is_var_in_scope(vars: &[VariableInfo], name: &str) -> bool {
    find_var_in_scope(vars, name).is_some()
}

/// Add a variable to scope with type conflict validation.
/// Returns an error if the variable already exists with a different type.
pub(crate) fn add_var_to_scope(
    vars: &mut Vec<VariableInfo>,
    name: &str,
    var_type: VariableType,
) -> Result<()> {
    if name.is_empty() {
        return Ok(());
    }

    if let Some(existing) = vars.iter_mut().find(|v| v.name == name) {
        if existing.var_type.is_open() {
            // Imported vars upgrade to the concrete type
            existing.var_type = var_type;
        } else if var_type.is_open() || existing.var_type == var_type {
            // New type is Imported (keep existing) or same type — no conflict
        } else if matches!(
            existing.var_type,
            VariableType::Scalar | VariableType::ScalarLiteral
        ) && matches!(var_type, VariableType::Node | VariableType::Edge)
        {
            // Scalar can be used as Node/Edge in CREATE context — a scalar
            // holding a node/edge reference is valid for pattern use
            existing.var_type = var_type;
        } else {
            return Err(anyhow!(
                "SyntaxError: VariableTypeConflict - Variable '{}' already defined as {:?}, cannot use as {:?}",
                name,
                existing.var_type,
                var_type
            ));
        }
    } else {
        refuse_shared_column(vars, name)?;
        vars.push(VariableInfo::new(name.to_string(), var_type));
    }
    Ok(())
}

/// Refuses to bind `name` beside a name of `vars` where one is the other, a
/// dot and more.
///
/// The property `b` of `a` is the column `a.b` of a row. With a variable
/// `` `a.b` `` beside `a`, one column is two things: `` WITH a, 5 AS `a.id` ``
/// made `` `a.id` `` the property of `a`, or the property 5. What `a` holds
/// makes no difference: a map has properties too.
///
/// A subquery planned for one row has the row's columns in its scope, the
/// column `a.b` of `a` among them. Those are of type `Imported`, and no
/// variables of the statement.
pub(crate) fn refuse_shared_column(vars: &[VariableInfo], name: &str) -> Result<()> {
    match shared_columns(vars, name).next() {
        Some((dotted, owner)) => Err(shared_column_error(dotted, owner)),
        None => Ok(()),
    }
}

/// The pairs of `name` and a name of `vars` that [`refuse_shared_column`]
/// refuses: the one with the dot, and the one it reads as a property of.
fn shared_columns<'a>(
    vars: &'a [VariableInfo],
    name: &'a str,
) -> impl Iterator<Item = (&'a str, &'a str)> {
    let is_property = |name: &str, owner: &str| {
        name.strip_prefix(owner)
            .is_some_and(|rest| rest.starts_with('.'))
    };
    vars.iter().filter_map(move |other| {
        if is_property(name, &other.name) {
            Some((name, other.name.as_str()))
        } else if is_property(&other.name, name) && other.var_type != VariableType::Imported {
            Some((other.name.as_str(), name))
        } else {
            None
        }
    })
}

fn shared_column_error(dotted: &str, owner: &str) -> anyhow::Error {
    anyhow!(
        "SyntaxError: VariableTypeConflict - `{dotted}` cannot be told from a property of \
         `{owner}`; choose another name for one of them"
    )
}

/// [`refuse_shared_column`] for the names `items` project to `vars`.
///
/// `` WITH a, a.id AS `a.id` `` is no conflict: the variable holds what the
/// property does. Nor is carrying on two names that were let in together.
pub(crate) fn refuse_projected_shared_columns(
    items: &[ReturnItem],
    vars: &[VariableInfo],
) -> Result<()> {
    let projected = |name: &str| {
        items.iter().find_map(|item| match item {
            ReturnItem::Expr { expr, alias, .. } => match (alias, expr) {
                (Some(alias), _) => (alias == name).then_some(expr),
                (None, Expr::Variable(variable)) => (variable == name).then_some(expr),
                _ => None,
            },
            ReturnItem::All => None,
        })
    };
    // Not among the items: a wildcard carried it on.
    let carried =
        |name: &str| projected(name).is_none_or(|e| matches!(e, Expr::Variable(v) if v == name));
    let holds_the_property = |dotted: &str, owner: &str| match projected(dotted) {
        Some(Expr::Property(of, key)) => {
            matches!(of.as_ref(), Expr::Variable(of) if of == owner)
                && dotted[owner.len()..].strip_prefix('.') == Some(key.as_str())
        }
        _ => carried(dotted),
    };
    for item in items {
        let name = match item {
            ReturnItem::Expr {
                alias: Some(name), ..
            }
            | ReturnItem::Expr {
                expr: Expr::Variable(name),
                ..
            } => name,
            _ => continue,
        };
        for (dotted, owner) in shared_columns(vars, name) {
            if !(carried(owner) && holds_the_property(dotted, owner)) {
                return Err(shared_column_error(dotted, owner));
            }
        }
    }
    Ok(())
}

/// Refuses `clause` if it may write a property that a variable of `scope` is
/// named after, as `` SET a.id = 9 `` after `` WITH a, a.id AS `a.id` ``.
///
/// The variable keeps the value from before, and the property has the new one,
/// in a single column. The write may go through another name of the element.
pub(crate) fn refuse_write_to_shared_column(clause: &Clause, scope: &[VariableInfo]) -> Result<()> {
    for dotted in scope {
        if dotted.var_type == VariableType::Imported || !dotted.name.contains('.') {
            continue;
        }
        for (name, owner) in shared_columns(scope, &dotted.name) {
            if name == dotted.name && may_write_property(clause, &name[owner.len() + 1..]) {
                return Err(shared_column_error(name, owner));
            }
        }
    }
    Ok(())
}

/// Whether `clause` may write the property `key` of some element.
fn may_write_property(clause: &Clause, key: &str) -> bool {
    // An index expression may name any key.
    let property = |expr: &Expr| !matches!(expr, Expr::Property(_, name) if name != key);
    let set = |item: &SetItem| match item {
        SetItem::Property { expr, .. } => property(expr),
        SetItem::Labels { .. } => false,
        SetItem::Variable { .. } | SetItem::VariablePlus { .. } => true,
    };
    match clause {
        Clause::Set(c) => c.items.iter().any(set),
        Clause::Merge(c) => c.on_match.iter().chain(&c.on_create).any(set),
        Clause::Remove(c) => c.items.iter().any(|item| match item {
            RemoveItem::Property(expr) => property(expr),
            RemoveItem::Labels { .. } => false,
        }),
        Clause::Foreach(c) => c.body.iter().any(|clause| may_write_property(clause, key)),
        Clause::Call(CallClause {
            kind: CallKind::Subquery(body),
            ..
        }) => subquery_may_write_property(body, key),
        _ => false,
    }
}

fn subquery_may_write_property(body: &Query, key: &str) -> bool {
    match body {
        Query::Single(statement) => statement
            .clauses
            .iter()
            .any(|clause| may_write_property(clause, key)),
        Query::Union { left, right, .. } => {
            subquery_may_write_property(left, key) || subquery_may_write_property(right, key)
        }
        _ => false,
    }
}

/// The binding type for a relationship variable: a single edge for a
/// fixed-length pattern, a list of edges for a variable-length one.
pub(crate) fn edge_binding_type(is_variable_length: bool) -> VariableType {
    if is_variable_length {
        VariableType::EdgeList
    } else {
        VariableType::Edge
    }
}

/// The type of the value `expr` has for a row of `vars_in_scope`.
///
/// `Node`, `Edge`, `Path` and the list types are claims: the value is one the
/// engine bound to a graph element, or null. An expression that may hold
/// anything else has another type, so that nothing is taken for an element
/// (one already matched, and judged) that a user's map or number stands for.
pub(crate) fn infer_with_output_type(expr: &Expr, vars_in_scope: &[VariableInfo]) -> VariableType {
    match expr {
        Expr::Variable(v) => find_var_in_scope(vars_in_scope, v)
            .map(|info| info.var_type)
            .unwrap_or(VariableType::Scalar),
        Expr::Literal(CypherLiteral::Null) => VariableType::Null,
        // Known non-graph literals: property access is NOT valid on these.
        Expr::Literal(CypherLiteral::Integer(_))
        | Expr::Literal(CypherLiteral::Float(_))
        | Expr::Literal(CypherLiteral::String(_))
        | Expr::Literal(CypherLiteral::Bool(_))
        | Expr::Literal(CypherLiteral::Bytes(_)) => VariableType::ScalarLiteral,
        Expr::FunctionCall { name, args, .. } => {
            let lower = name.to_lowercase();
            if lower == "coalesce" {
                infer_coalesce_type(args, vars_in_scope)
            } else if matches!(lower.as_str(), "nodes" | "relationships") {
                // Only a path holds nodes and relationships the engine found;
                // of any other argument the result is not known.
                match args
                    .first()
                    .map(|a| infer_with_output_type(a, vars_in_scope))
                {
                    Some(VariableType::Path) if lower == "nodes" => VariableType::NodeList,
                    Some(VariableType::Path) => VariableType::EdgeList,
                    _ => VariableType::Imported,
                }
            } else if lower == "collect" && !args.is_empty() {
                let collected = infer_with_output_type(&args[0], vars_in_scope);
                match collected {
                    // `collect` aggregates *into a list*, so collecting nodes
                    // yields a node list, exactly as `nodes()` does above.
                    // Returning the element type unchanged made
                    // `WITH collect(n) AS ns` look like a single node, which
                    // rejected `size(ns)` as "size() requires a string, list, or
                    // path argument" and would equally have let `MATCH (ns)-->()`
                    // through. `unwrap_list_type` maps these back for `UNWIND`,
                    // so consuming the list one element at a time is unaffected.
                    VariableType::Node => VariableType::NodeList,
                    VariableType::Edge => VariableType::EdgeList,
                    // `Path` has no list counterpart to map to, and `Imported`
                    // is deliberately opaque; both are carried through as before
                    // rather than collapsed to `Scalar`.
                    VariableType::Path | VariableType::Imported | VariableType::Null => collected,
                    _ => VariableType::Scalar,
                }
            } else {
                VariableType::Scalar
            }
        }
        // WITH list literals/expressions produce scalar list values. Preserving
        // entity typing here causes invalid node/edge reuse in later MATCH clauses
        // (e.g. WITH [n] AS users; MATCH (users)-->() should fail at compile time).
        // Lists are ScalarLiteral since property access is not valid on them.
        Expr::List(_) => VariableType::ScalarLiteral,
        _ => VariableType::Scalar,
    }
}

fn infer_coalesce_type(args: &[Expr], vars_in_scope: &[VariableInfo]) -> VariableType {
    args.iter()
        .map(|arg| infer_with_output_type(arg, vars_in_scope))
        .reduce(VariableType::joined)
        .unwrap_or(VariableType::Scalar)
}

/// The element type produced by unwrapping one level of list-ness.
///
/// `UNWIND` over a list of graph elements yields the elements themselves — this
/// is the inverse of the list binding and the supported way to consume a group
/// variable as individual nodes or relationships.
fn unwrap_list_type(t: VariableType) -> VariableType {
    match t {
        VariableType::NodeList => VariableType::Node,
        VariableType::EdgeList => VariableType::Edge,
        other => other,
    }
}

/// The type of each element `UNWIND` or a loop takes from `expr`.
pub(crate) fn infer_unwind_output_type(
    expr: &Expr,
    vars_in_scope: &[VariableInfo],
) -> VariableType {
    match expr {
        Expr::Variable(v) => find_var_in_scope(vars_in_scope, v)
            .map(|info| match unwrap_list_type(info.var_type) {
                // That a value is a list says nothing about its items:
                // `WITH [n] AS ns UNWIND ns AS m` binds a node.
                VariableType::ScalarLiteral => VariableType::Scalar,
                item => item,
            })
            .unwrap_or(VariableType::Scalar),
        Expr::FunctionCall { name, args, .. }
            if name.eq_ignore_ascii_case("collect") && !args.is_empty() =>
        {
            infer_with_output_type(&args[0], vars_in_scope)
        }
        // `nodes(p)` / `relationships(p)` yield nodes / relationships one at a
        // time. Typing the element `Scalar` rejected `UNWIND nodes(p) AS m
        // RETURN labels(m)` as "labels() requires a node argument".
        Expr::FunctionCall { .. } => match infer_with_output_type(expr, vars_in_scope) {
            t @ (VariableType::NodeList | VariableType::EdgeList | VariableType::Imported) => {
                unwrap_list_type(t)
            }
            _ => VariableType::Scalar,
        },
        Expr::List(items) if items.is_empty() => VariableType::Scalar,
        Expr::List(items) => items
            .iter()
            .map(|item| infer_with_output_type(item, vars_in_scope))
            .try_fold(VariableType::Null, |all, t| {
                // A plain value or a list among the items settles it: the
                // name does not hold graph elements.
                matches!(
                    t,
                    VariableType::Node | VariableType::Edge | VariableType::Path
                )
                .then_some(())
                .or(t.is_open().then_some(()))
                .map(|()| all.joined(t))
            })
            .unwrap_or(VariableType::Scalar),
        _ => VariableType::Scalar,
    }
}

/// The names a projection (`WITH`, a `RETURN`) of `vars_in_scope` leaves
/// bound, and to what.
///
/// Only the projected names: an incoming name the projection drops is not in
/// the result, though a planner may still let `WHERE` or `ORDER BY` read it.
/// An unaliased expression that is no variable names nothing.
pub(crate) fn projected_scope(
    items: &[ReturnItem],
    vars_in_scope: &[VariableInfo],
) -> Vec<VariableInfo> {
    let mut out = Vec::new();
    for item in items {
        match item {
            ReturnItem::All => out.extend(vars_in_scope.iter().cloned()),
            ReturnItem::Expr { expr, alias, .. } => {
                out.extend(projected_name(expr, alias.as_deref(), vars_in_scope));
            }
        }
    }
    out
}

/// What projecting `expr AS alias` binds; a wildcard keeps every name.
pub(crate) fn projected_name(
    expr: &Expr,
    alias: Option<&str>,
    vars_in_scope: &[VariableInfo],
) -> Vec<VariableInfo> {
    let name = match (alias, expr) {
        (_, Expr::Wildcard) => return vars_in_scope.to_vec(),
        (Some(alias), _) => alias,
        (None, Expr::Variable(name)) => name,
        (None, _) => return Vec::new(),
    };
    vec![VariableInfo::new(
        name.to_owned(),
        infer_with_output_type(expr, vars_in_scope),
    )]
}

/// The type of what `CALL name(..) YIELD field` binds.
///
/// A built-in search yields vertices of the label it searches. What any other
/// procedure returns is its own business: the declared type of a user's
/// procedure is a claim, not a match.
pub(crate) fn yield_type(procedure: &str, field: &str) -> VariableType {
    use crate::query::df_graph::procedure_call::{
        is_node_yield_procedure_static, map_yield_to_canonical,
    };
    if is_node_yield_procedure_static(procedure) && map_yield_to_canonical(field) == "node" {
        VariableType::Node
    } else {
        VariableType::Imported
    }
}

/// Binds the variables of `pattern` in `scope`, to what a match or a
/// creation of it binds them to.
///
/// A name that is already bound now holds what the pattern matched, so its
/// type is replaced. The variables inside a quantified group are lists.
pub(crate) fn bind_pattern(scope: &mut Vec<VariableInfo>, pattern: &Pattern) {
    for path in &pattern.paths {
        bind_path(scope, path, false);
    }
}

fn bind_path(scope: &mut Vec<VariableInfo>, path: &PathPattern, quantified: bool) {
    let listed = |t| match t {
        VariableType::Node if quantified => VariableType::NodeList,
        VariableType::Edge if quantified => VariableType::EdgeList,
        t => t,
    };
    if let Some(name) = &path.variable {
        rebind(scope, name, VariableType::Path);
    }
    for element in &path.elements {
        match element {
            PatternElement::Node(node) => {
                if let Some(name) = &node.variable {
                    rebind(scope, name, listed(VariableType::Node));
                }
            }
            PatternElement::Relationship(rel) => {
                if let Some(name) = &rel.variable {
                    rebind(scope, name, listed(edge_binding_type(rel.range.is_some())));
                }
            }
            PatternElement::Parenthesized { pattern, range } => {
                bind_path(scope, pattern, quantified || range.is_some());
            }
        }
    }
}

/// Binds `name` to a value of `var_type`, whatever it was bound to.
pub(crate) fn rebind(scope: &mut Vec<VariableInfo>, name: &str, var_type: VariableType) {
    if name.is_empty() {
        return;
    }
    match scope.iter_mut().find(|v| v.name == name) {
        Some(existing) => existing.var_type = var_type,
        None => scope.push(VariableInfo::new(name.to_owned(), var_type)),
    }
}

/// Whether `name` is bound in `scope` to a graph element a pattern may
/// refer to as `expected`, rather than to a value of another or an unknown
/// type.
pub(crate) fn is_bound_to(
    scope: &[VariableInfo],
    name: Option<&str>,
    expected: VariableType,
) -> bool {
    name.and_then(|name| find_var_in_scope(scope, name))
        .is_some_and(|info| info.var_type == expected)
}

/// Whether the planner made `name` up, for an element the statement leaves
/// unnamed, for what a step to a bound variable walks to or to keep count of
/// a walk.
///
/// Two statements planned apart use the same such names, so one of an
/// enclosing statement is never in scope for a subquery. Taken over, the outer
/// `()` of `MATCH (a)-->() RETURN COUNT { MATCH () }` was the one in the body,
/// which then matched one vertex.
pub(crate) fn is_made_up(name: &str) -> bool {
    name == "_hop_count"
        || ["_anon_", "__anon_", "__rebound_", "__eid_to_"]
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

/// The node and relationship variables of the patterns in `query`, at any
/// depth.
pub(crate) fn pattern_variables(query: &Query) -> HashSet<String> {
    #[derive(Default)]
    struct Names(HashSet<String>);
    impl Visitor for Names {
        fn visit_node_pattern(&mut self, node: &NodePattern) {
            self.0.extend(node.variable.clone());
            walk_node_pattern(self, node);
        }
        fn visit_relationship_pattern(&mut self, rel: &RelationshipPattern) {
            self.0.extend(rel.variable.clone());
            walk_relationship_pattern(self, rel);
        }
    }
    let mut names = Names::default();
    names.visit_query(query);
    names.0
}

/// Refuses `query`, a subquery run for a row in which `name` holds `value`,
/// when a pattern of it uses `name` as an element `value` is not.
///
/// The planner refuses what it knows of the enclosing statement; this decides
/// the rest, once the value is there. A null passes: it matches nothing.
///
/// # Errors
///
/// The planner's own `VariableTypeConflict` error.
pub(crate) fn check_outer_value(query: &Query, name: &str, value: &Value) -> Result<()> {
    let var_type = match VariableType::of_value(value) {
        // Of a value in hand, "not worked out" means a map.
        VariableType::Scalar => VariableType::ScalarLiteral,
        t => t,
    };
    refuse_misused(query, &[VariableInfo::new(name.to_owned(), var_type)])
}

/// Refuses `query` when a pattern of it, at any depth, uses a name as a node
/// or relationship that is known to hold something else, names two
/// relationships of one pattern alike, or names a variable like an element's
/// identity column.
///
/// # Errors
///
/// A `VariableTypeConflict`, `RelationshipUniquenessViolation` or
/// `InvalidVariableName` error naming the variable.
pub(crate) fn refuse_misused(query: &Query, scope: &[VariableInfo]) -> Result<()> {
    match crate::authz::misused_binding(query, scope) {
        None => Ok(()),
        Some(Misused::Kind {
            name,
            bound,
            used_as,
        }) => Err(anyhow!(
            "SyntaxError: VariableTypeConflict - Variable '{name}' already defined as {bound:?}, \
             cannot use as {used_as:?}"
        )),
        Some(Misused::Repeated(name)) => Err(anyhow!(
            "SyntaxError: RelationshipUniquenessViolation - Relationship variable '{name}' is \
             already used in this pattern"
        )),
        Some(Misused::Reserved(name)) => Err(anyhow!(
            "SyntaxError: InvalidVariableName - '{name}' is reserved: a name containing `._` \
             stands for the identity of a node or relationship"
        )),
    }
}
