// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Exhaustive, read-only traversal of the Cypher AST.
//!
//! A [`Visitor`] overrides the `visit_*` methods for the nodes it cares about
//! and calls the matching `walk_*` function to continue into the children.
//! The default of every method is to walk, so a visitor that overrides nothing
//! reaches every node: every clause, including a `FOREACH` body and a
//! `CALL { … }` body; every expression, including the bodies of `EXISTS { … }`,
//! `COUNT { … }` and `COLLECT { … }` and the pattern of a pattern
//! comprehension; and every pattern.
//!
//! The `walk_*` functions match every variant with no wildcard arm, and deny
//! `clippy::wildcard_enum_match_arm`, so a new `Clause` or `Expr` variant does
//! not compile until it is decided here how the walk enters it. That is the
//! point of the module: walkers written as a `match` that handled a few
//! variants and ended in `_ => {}` missed `FOREACH` writes in the read-only
//! check and subquery bodies in authorization (RFC 2026-12-19, class K2).
//!
//! # Examples
//!
//! ```
//! use uni_cypher::ast::NodePattern;
//! use uni_cypher::visit::{Visitor, walk_node_pattern};
//!
//! #[derive(Default)]
//! struct Labels(Vec<String>);
//!
//! impl Visitor for Labels {
//!     fn visit_node_pattern(&mut self, node: &NodePattern) {
//!         self.0.extend(node.labels.names().iter().cloned());
//!         walk_node_pattern(self, node);
//!     }
//! }
//!
//! let q = uni_cypher::parse("MATCH (a:A) WHERE EXISTS { MATCH (:B) } RETURN a").unwrap();
//! let mut labels = Labels::default();
//! labels.visit_query(&q);
//! assert_eq!(labels.0, ["A", "B"]);
//! ```

// Rust guideline compliant

use crate::ast::{
    AlterAction, CallClause, CallKind, Clause, Expr, MapProjectionItem, NodePattern, PathPattern,
    Pattern, PatternElement, Query, RelationshipPattern, RemoveItem, ReturnItem, SchemaCommand,
    SetItem, SortItem, Statement,
};

/// A read-only visitor over the Cypher AST.
///
/// Every method defaults to the matching `walk_*` function, which visits the
/// node's children. Override a method to observe a node; call the `walk_*`
/// function from the override to keep descending, or return without calling
/// it to prune that subtree.
pub trait Visitor {
    /// Visits a query: a statement, a `UNION`, a schema command, an `EXPLAIN`
    /// or a time-travel wrapper.
    fn visit_query(&mut self, query: &Query) {
        walk_query(self, query);
    }

    /// Visits a statement, a sequence of clauses.
    fn visit_statement(&mut self, statement: &Statement) {
        walk_statement(self, statement);
    }

    /// Visits one clause.
    fn visit_clause(&mut self, clause: &Clause) {
        walk_clause(self, clause);
    }

    /// Visits a schema (DDL or admin) command.
    fn visit_schema_command(&mut self, command: &SchemaCommand) {
        walk_schema_command(self, command);
    }

    /// Visits a pattern: one or more comma-separated paths.
    fn visit_pattern(&mut self, pattern: &Pattern) {
        walk_pattern(self, pattern);
    }

    /// Visits a node in a pattern.
    fn visit_node_pattern(&mut self, node: &NodePattern) {
        walk_node_pattern(self, node);
    }

    /// Visits a relationship in a pattern.
    fn visit_relationship_pattern(&mut self, relationship: &RelationshipPattern) {
        walk_relationship_pattern(self, relationship);
    }

    /// Visits one item of a `SET` clause, or of `ON MATCH` / `ON CREATE`.
    fn visit_set_item(&mut self, item: &SetItem) {
        walk_set_item(self, item);
    }

    /// Visits one item of a `REMOVE` clause.
    fn visit_remove_item(&mut self, item: &RemoveItem) {
        walk_remove_item(self, item);
    }

    /// Visits an expression.
    fn visit_expr(&mut self, expr: &Expr) {
        walk_expr(self, expr);
    }
}

/// The relationship types that `query` writes, if it also reads relationships.
///
/// A pattern without a type is planned as one of all the types there are, so
/// one behind the write of a new type has to know that type when it is planned.
/// Without a pattern to read, the answer is empty. So is that for an `EXPLAIN`,
/// which writes nothing.
///
/// # Examples
///
/// ```
/// use uni_cypher::{parse, visit::types_written_and_read};
///
/// let types = |text| types_written_and_read(&parse(text).unwrap());
/// assert_eq!(types("CREATE (a)-[:R]->(b) WITH a MATCH (a)-[r]->() RETURN r"), ["R"]);
/// assert!(types("MATCH (a) CREATE (a)-[:R]->(b) RETURN b").is_empty());
/// ```
#[must_use]
pub fn types_written_and_read(query: &Query) -> Vec<String> {
    #[derive(Default)]
    struct Types {
        written: Vec<String>,
        writing: bool,
        reads: bool,
    }
    impl Visitor for Types {
        fn visit_clause(&mut self, clause: &Clause) {
            let outer = self.writing;
            self.writing = matches!(clause, Clause::Create(_) | Clause::Merge(_));
            walk_clause(self, clause);
            self.writing = outer;
        }
        fn visit_relationship_pattern(&mut self, relationship: &RelationshipPattern) {
            if self.writing {
                self.written
                    .extend(relationship.types.names().iter().cloned());
            } else {
                self.reads = true;
            }
            walk_relationship_pattern(self, relationship);
        }
        // A subquery in the properties of a written pattern reads.
        fn visit_expr(&mut self, expr: &Expr) {
            let outer = std::mem::replace(&mut self.writing, false);
            walk_expr(self, expr);
            self.writing = outer;
        }
    }

    if matches!(query, Query::Explain(_)) {
        return Vec::new();
    }
    let mut types = Types::default();
    types.visit_query(query);
    if types.reads {
        types.written
    } else {
        Vec::new()
    }
}

/// Visits the children of `query`.
pub fn walk_query<V: Visitor + ?Sized>(visitor: &mut V, query: &Query) {
    match query {
        Query::Single(statement) => visitor.visit_statement(statement),
        Query::Union { left, right, .. } => {
            visitor.visit_query(left);
            visitor.visit_query(right);
        }
        Query::Schema(command) => visitor.visit_schema_command(command),
        Query::Explain(inner) | Query::TimeTravel { query: inner, .. } => {
            visitor.visit_query(inner);
        }
    }
}

/// Visits each clause of `statement`.
pub fn walk_statement<V: Visitor + ?Sized>(visitor: &mut V, statement: &Statement) {
    for clause in &statement.clauses {
        visitor.visit_clause(clause);
    }
}

/// Visits the patterns, expressions, items and nested clauses or queries of
/// `clause`.
#[deny(clippy::wildcard_enum_match_arm)]
pub fn walk_clause<V: Visitor + ?Sized>(visitor: &mut V, clause: &Clause) {
    match clause {
        Clause::Match(m) => {
            visitor.visit_pattern(&m.pattern);
            visit_opt(visitor, m.where_clause.as_ref());
        }
        Clause::Create(c) => visitor.visit_pattern(&c.pattern),
        Clause::Merge(m) => {
            visitor.visit_pattern(&m.pattern);
            for item in m.on_match.iter().chain(&m.on_create) {
                visitor.visit_set_item(item);
            }
        }
        Clause::With(w) => {
            walk_return_items(visitor, &w.items);
            walk_sort_items(visitor, w.order_by.as_deref());
            visit_opt(visitor, w.skip.as_ref());
            visit_opt(visitor, w.limit.as_ref());
            visit_opt(visitor, w.where_clause.as_ref());
        }
        Clause::WithRecursive(w) => {
            visitor.visit_query(&w.query);
            walk_return_items(visitor, &w.items);
        }
        Clause::Unwind(u) => visitor.visit_expr(&u.expr),
        Clause::Return(r) => {
            walk_return_items(visitor, &r.items);
            walk_sort_items(visitor, r.order_by.as_deref());
            visit_opt(visitor, r.skip.as_ref());
            visit_opt(visitor, r.limit.as_ref());
        }
        Clause::Delete(d) => {
            for item in &d.items {
                visitor.visit_expr(item);
            }
        }
        Clause::Set(s) => {
            for item in &s.items {
                visitor.visit_set_item(item);
            }
        }
        Clause::Remove(r) => {
            for item in &r.items {
                visitor.visit_remove_item(item);
            }
        }
        Clause::Call(call) => walk_call(visitor, call),
        Clause::Foreach(f) => {
            visitor.visit_expr(&f.expr);
            for inner in &f.body {
                visitor.visit_clause(inner);
            }
        }
    }
}

/// Visits the arguments or body, and the `WHERE`, of a `CALL` clause.
#[deny(clippy::wildcard_enum_match_arm)]
fn walk_call<V: Visitor + ?Sized>(visitor: &mut V, call: &CallClause) {
    match &call.kind {
        CallKind::Procedure { arguments, .. } => {
            for arg in arguments {
                visitor.visit_expr(arg);
            }
        }
        CallKind::Subquery(query) => visitor.visit_query(query),
    }
    visit_opt(visitor, call.where_clause.as_ref());
}

/// Visits the expressions a schema command carries: index expressions and
/// predicates, constraint expressions and property defaults.
#[deny(clippy::wildcard_enum_match_arm)]
pub fn walk_schema_command<V: Visitor + ?Sized>(visitor: &mut V, command: &SchemaCommand) {
    match command {
        SchemaCommand::CreateScalarIndex(c) => {
            for expr in &c.expressions {
                visitor.visit_expr(expr);
            }
            visit_opt(visitor, c.where_clause.as_ref());
        }
        SchemaCommand::CreateConstraint(c) => visit_opt(visitor, c.expression.as_ref()),
        SchemaCommand::CreateLabel(c) => {
            for property in &c.properties {
                visit_opt(visitor, property.default.as_ref());
            }
        }
        SchemaCommand::CreateEdgeType(c) => {
            for property in &c.properties {
                visit_opt(visitor, property.default.as_ref());
            }
        }
        SchemaCommand::AlterLabel(crate::ast::AlterLabel { action, .. })
        | SchemaCommand::AlterEdgeType(crate::ast::AlterEdgeType { action, .. }) => match action {
            AlterAction::AddProperty(property) => visit_opt(visitor, property.default.as_ref()),
            AlterAction::DropProperty(_)
            | AlterAction::RenameProperty { .. }
            | AlterAction::SetDescription(_)
            | AlterAction::SetPropertyDescription { .. } => {}
        },
        // No expressions.
        SchemaCommand::CreateVectorIndex(_)
        | SchemaCommand::CreateFullTextIndex(_)
        | SchemaCommand::CreateJsonFtsIndex(_)
        | SchemaCommand::CreateInvertedIndex(_)
        | SchemaCommand::DropIndex(_)
        | SchemaCommand::DropConstraint(_)
        | SchemaCommand::DropLabel(_)
        | SchemaCommand::DropEdgeType(_)
        | SchemaCommand::ShowConstraints(_)
        | SchemaCommand::ShowIndexes(_)
        | SchemaCommand::ShowDatabase
        | SchemaCommand::ShowConfig
        | SchemaCommand::ShowStatistics
        | SchemaCommand::Vacuum
        | SchemaCommand::Checkpoint
        | SchemaCommand::Backup { .. }
        | SchemaCommand::CopyTo(_)
        | SchemaCommand::CopyFrom(_) => {}
    }
}

/// Visits every node and relationship of every path in `pattern`.
pub fn walk_pattern<V: Visitor + ?Sized>(visitor: &mut V, pattern: &Pattern) {
    for path in &pattern.paths {
        walk_path_pattern(visitor, path);
    }
}

/// Visits every element of one path, entering parenthesized sub-paths.
#[deny(clippy::wildcard_enum_match_arm)]
fn walk_path_pattern<V: Visitor + ?Sized>(visitor: &mut V, path: &PathPattern) {
    for element in &path.elements {
        match element {
            PatternElement::Node(node) => visitor.visit_node_pattern(node),
            PatternElement::Relationship(rel) => visitor.visit_relationship_pattern(rel),
            PatternElement::Parenthesized { pattern, .. } => walk_path_pattern(visitor, pattern),
        }
    }
}

/// Visits a node pattern's property map and inline `WHERE`.
pub fn walk_node_pattern<V: Visitor + ?Sized>(visitor: &mut V, node: &NodePattern) {
    visit_opt(visitor, node.properties.as_ref());
    visit_opt(visitor, node.where_clause.as_ref());
}

/// Visits a relationship pattern's property map and inline `WHERE`.
pub fn walk_relationship_pattern<V: Visitor + ?Sized>(visitor: &mut V, rel: &RelationshipPattern) {
    visit_opt(visitor, rel.properties.as_ref());
    visit_opt(visitor, rel.where_clause.as_ref());
}

/// Visits the expressions of a `SET` item.
#[deny(clippy::wildcard_enum_match_arm)]
pub fn walk_set_item<V: Visitor + ?Sized>(visitor: &mut V, item: &SetItem) {
    match item {
        SetItem::Property { expr, value } => {
            visitor.visit_expr(expr);
            visitor.visit_expr(value);
        }
        SetItem::Variable { value, .. } | SetItem::VariablePlus { value, .. } => {
            visitor.visit_expr(value);
        }
        SetItem::Labels { .. } => {}
    }
}

/// Visits the expression of a `REMOVE` item.
#[deny(clippy::wildcard_enum_match_arm)]
pub fn walk_remove_item<V: Visitor + ?Sized>(visitor: &mut V, item: &RemoveItem) {
    match item {
        RemoveItem::Property(expr) => visitor.visit_expr(expr),
        RemoveItem::Labels { .. } => {}
    }
}

/// Visits every direct child of `expr`, including subquery bodies and the
/// pattern of a pattern comprehension.
///
/// Unlike [`Expr::for_each_child`], which stops at a subquery because it
/// opens a new variable scope, this walk enters it: a visitor asking what a
/// statement does (writes, labels, procedures) must see inside.
#[deny(clippy::wildcard_enum_match_arm)]
pub fn walk_expr<V: Visitor + ?Sized>(visitor: &mut V, expr: &Expr) {
    match expr {
        Expr::Literal(_) | Expr::Parameter(_) | Expr::Variable(_) | Expr::Wildcard => {}
        Expr::Property(base, _) => visitor.visit_expr(base),
        Expr::List(items) => {
            for item in items {
                visitor.visit_expr(item);
            }
        }
        Expr::Map(entries) => {
            for (_, value) in entries {
                visitor.visit_expr(value);
            }
        }
        Expr::FunctionCall {
            args, window_spec, ..
        } => {
            for arg in args {
                visitor.visit_expr(arg);
            }
            if let Some(spec) = window_spec {
                for e in &spec.partition_by {
                    visitor.visit_expr(e);
                }
                walk_sort_items(visitor, Some(&spec.order_by));
            }
        }
        Expr::BinaryOp { left, right, .. } => {
            visitor.visit_expr(left);
            visitor.visit_expr(right);
        }
        Expr::UnaryOp { expr, .. }
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsUnique(expr)
        | Expr::LabelCheck { expr, .. } => visitor.visit_expr(expr),
        Expr::Case {
            expr,
            when_then,
            else_expr,
        } => {
            visit_opt(visitor, expr.as_deref());
            for (when, then) in when_then {
                visitor.visit_expr(when);
                visitor.visit_expr(then);
            }
            visit_opt(visitor, else_expr.as_deref());
        }
        Expr::Exists { query, .. } | Expr::CountSubquery(query) | Expr::CollectSubquery(query) => {
            visitor.visit_query(query);
        }
        Expr::In { expr, list } => {
            visitor.visit_expr(expr);
            visitor.visit_expr(list);
        }
        Expr::ArrayIndex { array, index } => {
            visitor.visit_expr(array);
            visitor.visit_expr(index);
        }
        Expr::ArraySlice { array, start, end } => {
            visitor.visit_expr(array);
            visit_opt(visitor, start.as_deref());
            visit_opt(visitor, end.as_deref());
        }
        Expr::Quantifier {
            list, predicate, ..
        } => {
            visitor.visit_expr(list);
            visitor.visit_expr(predicate);
        }
        Expr::Reduce {
            init, list, expr, ..
        } => {
            visitor.visit_expr(init);
            visitor.visit_expr(list);
            visitor.visit_expr(expr);
        }
        Expr::ListComprehension {
            list,
            where_clause,
            map_expr,
            ..
        } => {
            visitor.visit_expr(list);
            visit_opt(visitor, where_clause.as_deref());
            visitor.visit_expr(map_expr);
        }
        Expr::PatternComprehension {
            pattern,
            where_clause,
            map_expr,
            ..
        } => {
            visitor.visit_pattern(pattern);
            visit_opt(visitor, where_clause.as_deref());
            visitor.visit_expr(map_expr);
        }
        Expr::ValidAt {
            entity, timestamp, ..
        } => {
            visitor.visit_expr(entity);
            visitor.visit_expr(timestamp);
        }
        Expr::MapProjection { base, items } => {
            visitor.visit_expr(base);
            for item in items {
                match item {
                    MapProjectionItem::LiteralEntry(_, value) => visitor.visit_expr(value),
                    MapProjectionItem::Property(_)
                    | MapProjectionItem::AllProperties
                    | MapProjectionItem::Variable(_) => {}
                }
            }
        }
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
/// Visits the expressions of projection items.
pub fn walk_return_items<V: Visitor + ?Sized>(visitor: &mut V, items: &[ReturnItem]) {
    for item in items {
        match item {
            ReturnItem::Expr { expr, .. } => visitor.visit_expr(expr),
            ReturnItem::All => {}
        }
    }
}

/// Visits the expressions of an `ORDER BY`, if there is one.
pub fn walk_sort_items<V: Visitor + ?Sized>(visitor: &mut V, items: Option<&[SortItem]>) {
    for item in items.unwrap_or_default() {
        visitor.visit_expr(&item.expr);
    }
}

fn visit_opt<V: Visitor + ?Sized>(visitor: &mut V, expr: Option<&Expr>) {
    if let Some(expr) = expr {
        visitor.visit_expr(expr);
    }
}

/// The names a query or expression mentions, in any scope.
///
/// Whoever hands a subquery its outer row, or drops a column nothing reads,
/// asks this. It over-reports on purpose: a name bound inside is listed too,
/// because telling the scopes apart is the planner's work and a missed name is
/// a wrong answer.
///
/// # Examples
///
/// ```
/// let query = uni_cypher::parse("MATCH (a)-[r:T]->(b {k: $p}) RETURN b.v AS v").unwrap();
/// let read = uni_cypher::visit::Mentions::of_query(&query);
/// assert!(["a", "r", "b", "v"].iter().all(|name| read.contains(name)));
/// assert!(!read.contains("p"));
/// ```
#[derive(Debug, Clone, Default)]
pub struct Mentions {
    names: std::collections::HashSet<String>,
    everything: bool,
}

impl Mentions {
    /// The names `query` mentions.
    #[must_use]
    pub fn of_query(query: &Query) -> Self {
        let mut mentions = Self::default();
        mentions.visit_query(query);
        mentions
    }

    /// Whether `name` is mentioned, or everything in scope is (`RETURN *`).
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.everything || self.names.contains(name)
    }

    /// Whether everything in scope is read, by a `*` item.
    #[must_use]
    pub fn everything(&self) -> bool {
        self.everything
    }

    /// The names mentioned; not all of them when [`Self::everything`].
    #[must_use]
    pub fn names(&self) -> &std::collections::HashSet<String> {
        &self.names
    }

    fn add(&mut self, name: &str) {
        self.names.insert(name.to_string());
    }

    fn add_all<'n>(&mut self, names: impl IntoIterator<Item = &'n String>) {
        self.names.extend(names.into_iter().cloned());
    }

    fn items(&mut self, items: &[ReturnItem]) {
        for item in items {
            match item {
                ReturnItem::All => self.everything = true,
                ReturnItem::Expr { alias, .. } => self.add_all(alias),
            }
        }
    }

    fn path(&mut self, path: &PathPattern) {
        self.add_all(&path.variable);
        for element in &path.elements {
            if let PatternElement::Parenthesized { pattern, .. } = element {
                self.path(pattern);
            }
        }
    }
}

impl Visitor for Mentions {
    #[deny(clippy::wildcard_enum_match_arm)]
    fn visit_clause(&mut self, clause: &Clause) {
        match clause {
            Clause::With(c) => self.items(&c.items),
            Clause::Return(c) => self.items(&c.items),
            Clause::WithRecursive(c) => {
                self.add(&c.name);
                self.items(&c.items);
            }
            Clause::Unwind(c) => self.add(&c.variable),
            Clause::Foreach(c) => self.add(&c.variable),
            Clause::Call(c) => {
                for item in &c.yield_items {
                    self.add(&item.name);
                    self.add_all(&item.alias);
                }
            }
            // Their names are in the patterns, items and expressions.
            Clause::Match(_)
            | Clause::Create(_)
            | Clause::Merge(_)
            | Clause::Delete(_)
            | Clause::Set(_)
            | Clause::Remove(_) => {}
        }
        walk_clause(self, clause);
    }

    fn visit_pattern(&mut self, pattern: &Pattern) {
        for path in &pattern.paths {
            self.path(path);
        }
        walk_pattern(self, pattern);
    }

    fn visit_node_pattern(&mut self, node: &NodePattern) {
        self.add_all(&node.variable);
        walk_node_pattern(self, node);
    }

    fn visit_relationship_pattern(&mut self, relationship: &RelationshipPattern) {
        self.add_all(&relationship.variable);
        walk_relationship_pattern(self, relationship);
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn visit_set_item(&mut self, item: &SetItem) {
        match item {
            SetItem::Labels { variable, .. }
            | SetItem::Variable { variable, .. }
            | SetItem::VariablePlus { variable, .. } => self.add(variable),
            SetItem::Property { .. } => {}
        }
        walk_set_item(self, item);
    }

    #[deny(clippy::wildcard_enum_match_arm)]
    fn visit_remove_item(&mut self, item: &RemoveItem) {
        match item {
            RemoveItem::Labels { variable, .. } => self.add(variable),
            RemoveItem::Property(_) => {}
        }
        walk_remove_item(self, item);
    }

    fn visit_expr(&mut self, expr: &Expr) {
        match expr {
            Expr::Variable(name) => self.add(name),
            // `*` inside an expression is `count(*)`: it reads no column.
            Expr::MapProjection { items, .. } => {
                for item in items {
                    if let MapProjectionItem::Variable(name) = item {
                        self.add(name);
                    }
                }
            }
            Expr::PatternComprehension { path_variable, .. } => self.add_all(path_variable),
            _ => {}
        }
        walk_expr(self, expr);
    }
}

/// Whether `expr` may read one of `names` from the scope it stands in.
///
/// A name that `expr` binds itself is not read. What a subquery or a pattern
/// comprehension mentions counts as read, whichever scope it means.
///
/// # Examples
///
/// ```
/// use uni_cypher::{parse_expression, visit::may_read};
///
/// let expr = |text| parse_expression(text).unwrap();
/// assert!(may_read(&expr("n.g + 1"), &["n"]));
/// assert!(!may_read(&expr("[n IN xs | n.g]"), &["n"]));
/// assert!(may_read(&expr("COUNT { MATCH (n) }"), &["n"]));
/// ```
#[must_use]
pub fn may_read(expr: &Expr, names: &[&str]) -> bool {
    !reads_of(expr, names.iter().copied()).is_empty()
}

/// The names of `scope` that `expr` may read, at any depth. Never too few.
///
/// They come in the order of `scope`. A name that `expr` binds itself is not
/// read. A subquery or a pattern comprehension does not tell which of its names
/// it takes from outside, so each one it mentions counts as read.
///
/// Whoever moves, drops or folds by the variables of an expression asks this:
/// [`Expr::free_variables`] does not list what a subquery reads.
///
/// # Examples
///
/// ```
/// use uni_cypher::{parse_expression, visit::reads_of};
///
/// let expr = parse_expression("b.k = 5 OR size([(a)-[:R]->(q) | q.k]) = 1").unwrap();
/// assert_eq!(expr.free_variables().names, ["b"]);
/// assert_eq!(reads_of(&expr, ["a", "b", "c"]), ["a", "b"]);
/// ```
#[must_use]
pub fn reads_of<'s>(expr: &Expr, scope: impl IntoIterator<Item = &'s str>) -> Vec<&'s str> {
    let mut scope = scope.into_iter().peekable();
    if scope.peek().is_none() {
        return Vec::new();
    }
    let free = expr.free_variables();
    let hidden = (!free.complete).then(|| {
        let mut mentions = Mentions::default();
        mentions.visit_expr(expr);
        mentions
    });
    scope
        .filter(|name| {
            free.names.iter().any(|read| read == name)
                || hidden.as_ref().is_some_and(|inside| inside.contains(name))
        })
        .collect()
}

/// A variable that `expr` surely reads and `bound` does not hold.
///
/// This is the question of a check that refuses an undefined name. A name that
/// only a subquery or a pattern comprehension mentions is left out: it may be
/// one that the body binds itself. Whoever must not miss a read asks
/// [`reads_of`].
///
/// # Examples
///
/// ```
/// use uni_cypher::{parse_expression, visit::unbound_name};
///
/// let expr = parse_expression("a.k + b.k + COUNT { (a)-->(c) }").unwrap();
/// assert_eq!(unbound_name(&expr, |name| name == "a").as_deref(), Some("b"));
/// assert_eq!(unbound_name(&expr, |name| name != "c"), None);
/// ```
#[must_use]
pub fn unbound_name(expr: &Expr, bound: impl Fn(&str) -> bool) -> Option<String> {
    expr.free_variables()
        .names
        .into_iter()
        .find(|name| !bound(name))
}

/// Whether `expr` surely reads no variable but those `allowed` holds.
///
/// `false` for an expression with a subquery or a pattern comprehension, whose
/// reads cannot all be listed.
///
/// # Examples
///
/// ```
/// use uni_cypher::{parse_expression, visit::reads_only};
///
/// let expr = |text| parse_expression(text).unwrap();
/// assert!(reads_only(&expr("a.k + $p"), |name| name == "a"));
/// assert!(!reads_only(&expr("a.k + b.k"), |name| name == "a"));
/// assert!(!reads_only(&expr("COUNT { (a)-->() }"), |name| name == "a"));
/// ```
#[must_use]
pub fn reads_only(expr: &Expr, allowed: impl Fn(&str) -> bool) -> bool {
    let free = expr.free_variables();
    free.complete && free.names.iter().all(|name| allowed(name))
}

/// Finds a write clause at any depth.
#[derive(Default)]
struct WriteFinder {
    found: bool,
}

impl Visitor for WriteFinder {
    fn visit_clause(&mut self, clause: &Clause) {
        if self.found {
            return;
        }
        if clause.is_write() {
            self.found = true;
            return;
        }
        walk_clause(self, clause);
    }

    fn visit_expr(&mut self, expr: &Expr) {
        if !self.found {
            walk_expr(self, expr);
        }
    }
}

impl Clause {
    /// Whether this clause itself writes to the graph.
    ///
    /// `CREATE`, `MERGE`, `DELETE`, `SET` and `REMOVE` write; a `FOREACH`
    /// writes when its body does, which the grammar makes always. A `CALL`
    /// does not count here: whether its procedure writes depends on the
    /// procedure's registered mode, and its subquery body is a query of its
    /// own. Use [`Query::contains_write`] or [`Expr::contains_write`] for the
    /// answer at any depth.
    #[deny(clippy::wildcard_enum_match_arm)]
    #[must_use]
    pub fn is_write(&self) -> bool {
        match self {
            Clause::Create(_)
            | Clause::Merge(_)
            | Clause::Delete(_)
            | Clause::Set(_)
            | Clause::Remove(_) => true,
            Clause::Foreach(f) => f.body.iter().any(Clause::is_write),
            Clause::Match(_)
            | Clause::With(_)
            | Clause::WithRecursive(_)
            | Clause::Unwind(_)
            | Clause::Return(_)
            | Clause::Call(_) => false,
        }
    }
}

impl Query {
    /// Whether a write clause appears anywhere in this query: in its own
    /// clauses, a `FOREACH` body, a `CALL { … }` body, a `UNION` arm or an
    /// expression subquery.
    ///
    /// Procedure calls are not classified (their mode is not in the AST), and
    /// a schema command is not a write clause: callers that must refuse those
    /// check them separately, as `uni_query::validate_read_only_with` does.
    #[must_use]
    pub fn contains_write(&self) -> bool {
        let mut finder = WriteFinder::default();
        finder.visit_query(self);
        finder.found
    }
}

impl Expr {
    /// Whether a write clause appears in a subquery anywhere inside this
    /// expression (`EXISTS { … }`, `COUNT { … }`, `COLLECT { … }`).
    ///
    /// openCypher makes those bodies read-only; this is what checks it.
    #[must_use]
    pub fn contains_write(&self) -> bool {
        let mut finder = WriteFinder::default();
        finder.visit_expr(self);
        finder.found
    }
}

impl SchemaCommand {
    /// Whether the command only reports state (`SHOW …`). Every other schema
    /// or admin command changes the database or its files.
    #[deny(clippy::wildcard_enum_match_arm)]
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        match self {
            SchemaCommand::ShowConstraints(_)
            | SchemaCommand::ShowIndexes(_)
            | SchemaCommand::ShowDatabase
            | SchemaCommand::ShowConfig
            | SchemaCommand::ShowStatistics => true,
            SchemaCommand::CreateVectorIndex(_)
            | SchemaCommand::CreateFullTextIndex(_)
            | SchemaCommand::CreateScalarIndex(_)
            | SchemaCommand::CreateJsonFtsIndex(_)
            | SchemaCommand::CreateInvertedIndex(_)
            | SchemaCommand::DropIndex(_)
            | SchemaCommand::CreateConstraint(_)
            | SchemaCommand::DropConstraint(_)
            | SchemaCommand::CreateLabel(_)
            | SchemaCommand::CreateEdgeType(_)
            | SchemaCommand::AlterLabel(_)
            | SchemaCommand::AlterEdgeType(_)
            | SchemaCommand::DropLabel(_)
            | SchemaCommand::DropEdgeType(_)
            | SchemaCommand::Vacuum
            | SchemaCommand::Checkpoint
            | SchemaCommand::Backup { .. }
            | SchemaCommand::CopyTo(_)
            | SchemaCommand::CopyFrom(_) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(cypher: &str) -> Query {
        crate::parse(cypher).expect("parse")
    }

    #[test]
    fn contains_write_reaches_every_context() {
        for cypher in [
            "CREATE (:A)",
            "MATCH (n) FOREACH (x IN [1] | SET n.p = x)",
            "MATCH (n) FOREACH (x IN [1] | FOREACH (y IN [2] | DELETE n))",
            "CALL { CREATE (:A) } RETURN 1",
            "RETURN 1 AS a UNION MATCH (n) SET n.p = 1 RETURN 2 AS a",
            "EXPLAIN MATCH (n) DETACH DELETE n",
            "MATCH (n) MERGE (n)-[:R]->(:B)",
            "MATCH (n) REMOVE n:L",
        ] {
            assert!(parse(cypher).contains_write(), "{cypher}");
        }
        for cypher in [
            "MATCH (n) RETURN n",
            "MATCH (n) WHERE EXISTS { MATCH (n)-->(m) } RETURN n",
            "UNWIND [1, 2] AS x CALL { WITH x RETURN x * 2 AS y } RETURN y",
            "CALL db.labels() YIELD label RETURN label",
        ] {
            assert!(!parse(cypher).contains_write(), "{cypher}");
        }
    }

    /// A `CALL { }` body may be a `UNION`; both arms are walked.
    #[test]
    fn call_body_union_parses_and_is_walked() {
        let q = parse(
            "UNWIND [1, 1] AS r CALL { MATCH (n) RETURN 1 AS v \
             UNION ALL CREATE (:B) RETURN 2 AS v } RETURN v",
        );
        let Query::Single(stmt) = &q else {
            panic!("single statement")
        };
        let Clause::Call(call) = &stmt.clauses[1] else {
            panic!("CALL clause")
        };
        assert!(matches!(
            &call.kind,
            CallKind::Subquery(body) if matches!(body.as_ref(), Query::Union { all: true, .. })
        ));
        assert!(q.contains_write(), "the second arm writes");
    }

    #[test]
    fn is_write_classifies_foreach_by_its_body() {
        let Query::Single(stmt) = parse("MATCH (n) FOREACH (x IN [1] | SET n.p = x)") else {
            panic!("single statement")
        };
        assert!(!stmt.clauses[0].is_write());
        assert!(stmt.clauses[1].is_write());
    }

    /// What an expression reads is found wherever it stands, and a name the
    /// expression binds itself is not read.
    #[test]
    fn reads_of_finds_a_name_at_any_depth() {
        const SCOPE: [&str; 4] = ["a", "b", "p", "z"];
        for (expr, want) in [
            ("1 + $a", &[][..]),
            ("b.k + a.k", &["a", "b"]),
            ("[a IN b | a.k]", &["b"]),
            ("reduce(a = 0, p IN b | a + p + z)", &["b", "z"]),
            ("b {.k, a}", &["a", "b"]),
            ("COUNT { (a)-[:R]->() }", &["a"]),
            ("COUNT { MATCH (q) WHERE q.k = a.k }", &["a"]),
            ("EXISTS { (a)-[:R {w: b.k}]->() }", &["a", "b"]),
            ("COLLECT { MATCH (a) RETURN b.k }", &["a", "b"]),
            ("size([(a)-[:R]->(q) | q.k])", &["a"]),
            ("[p = (a)-->() | length(p)]", &["a", "p"]),
            ("b.k = 5 OR size([(a)-[:R]->(q) | 1]) = 1", &["a", "b"]),
            ("[x IN b WHERE EXISTS { (a)-->({k: x}) } | x]", &["a", "b"]),
            (
                "CASE WHEN EXISTS { (a)-->() } THEN 1 ELSE z END",
                &["a", "z"],
            ),
            // A `*` reads all there is.
            ("COLLECT { MATCH (q) WITH * RETURN 1 }", &SCOPE),
        ] {
            let parsed = crate::parse_expression(expr).expect("parse");
            assert_eq!(reads_of(&parsed, SCOPE), want, "{expr}");
            for name in SCOPE {
                assert_eq!(may_read(&parsed, &[name]), want.contains(&name), "{expr}");
            }
        }
        let parsed = crate::parse_expression("COUNT { (a)-->() }").expect("parse");
        assert!(reads_of(&parsed, []).is_empty());
    }

    /// The walk enters subquery bodies and pattern comprehensions, which
    /// [`Expr::for_each_child`] deliberately does not.
    #[test]
    fn walk_reaches_nodes_inside_subqueries_and_comprehensions() {
        #[derive(Default)]
        struct Labels(Vec<String>);
        impl Visitor for Labels {
            fn visit_node_pattern(&mut self, node: &NodePattern) {
                self.0.extend(node.labels.names().iter().cloned());
                walk_node_pattern(self, node);
            }
        }
        let q = parse(
            "MATCH (a:A) WHERE COUNT { MATCH (:B) } > 0 \
             CALL { MATCH (:C) RETURN 1 AS one } \
             FOREACH (x IN [1] | CREATE (:D)) \
             RETURN [(a)-->(:E) | 1] AS l, COLLECT { MATCH (:F) RETURN 1 } AS c",
        );
        let mut labels = Labels::default();
        labels.visit_query(&q);
        labels.0.sort();
        assert_eq!(labels.0, ["A", "B", "C", "D", "E", "F"]);
    }
}
