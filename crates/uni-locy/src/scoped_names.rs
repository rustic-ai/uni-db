// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Replacing the names an expression reads, at any depth.
//!
//! A Locy clause is written with names that its plan holds under others: a
//! value from `IS .. TO` lives in the column of its reference, and an `ALONG`
//! value is written out where it is read. An expression can read such a name
//! inside a comprehension, a quantifier, `reduce`, a map projection or a
//! subquery, where a name may also be one of the inner scope's own.

// Rust guideline compliant

use std::collections::HashSet;

use uni_cypher::ast::{
    Clause, Expr, MapProjectionItem, NodePattern, PathPattern, PatternElement, Query,
    RelationshipPattern, ReturnItem, WithClause,
};
use uni_cypher::visit::Mentions;

/// The outer names an expression stands among.
///
/// ```
/// use uni_cypher::ast::Expr;
/// use uni_locy::scoped_names::{OuterNames, replace_outer_names};
///
/// let expr = Expr::Variable("d".to_string());
/// let names = OuterNames {
///     replace: &|name| (name == "d").then(|| Expr::Variable("dist".to_string())),
///     bound: &|_| false,
/// };
/// assert_eq!(replace_outer_names(expr, names), Expr::Variable("dist".to_string()));
/// ```
#[derive(Clone, Copy)]
pub struct OuterNames<'f> {
    /// What to write in place of a name, or `None` to leave it.
    pub replace: &'f dyn Fn(&str) -> Option<Expr>,
    /// Whether a name that is left is bound outside.
    ///
    /// A subquery takes along the names it mentions that are.
    pub bound: &'f dyn Fn(&str) -> bool,
}

impl std::fmt::Debug for OuterNames<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OuterNames").finish_non_exhaustive()
    }
}

/// `expr` with every name it reads from outside replaced as `outer` says.
///
/// What `outer` writes in place of a name is not looked into again. A name
/// that a scope inside `expr` binds hides the outer one there, and a loop
/// variable that would capture a name of the replacement is renamed.
///
/// A subquery is not rewritten inside: `EXISTS { MATCH .. }` becomes
/// `EXISTS { WITH <replacement> AS v, x MATCH .. }`, with the outer names it
/// mentions.
pub fn replace_outer_names(expr: Expr, outer: OuterNames<'_>) -> Expr {
    let replace = |e: Expr| replace_outer_names(e, outer);
    match expr {
        Expr::Variable(name) => (outer.replace)(&name).unwrap_or(Expr::Variable(name)),
        Expr::ListComprehension {
            variable,
            list,
            where_clause,
            map_expr,
        } => {
            let bodies = where_clause.as_deref().into_iter().chain([&*map_expr]);
            let scope = LoopScope::new(&[&variable], bodies, outer);
            Expr::ListComprehension {
                list: Box::new(replace(*list)),
                where_clause: where_clause.map(|e| Box::new(scope.replace(*e, outer))),
                map_expr: Box::new(scope.replace(*map_expr, outer)),
                variable: scope.name(variable),
            }
        }
        Expr::Quantifier {
            quantifier,
            variable,
            list,
            predicate,
        } => {
            let scope = LoopScope::new(&[&variable], [&*predicate], outer);
            Expr::Quantifier {
                quantifier,
                list: Box::new(replace(*list)),
                predicate: Box::new(scope.replace(*predicate, outer)),
                variable: scope.name(variable),
            }
        }
        Expr::Reduce {
            accumulator,
            init,
            variable,
            list,
            expr,
        } => {
            let scope = LoopScope::new(&[&accumulator, &variable], [&*expr], outer);
            Expr::Reduce {
                init: Box::new(replace(*init)),
                list: Box::new(replace(*list)),
                expr: Box::new(scope.replace(*expr, outer)),
                accumulator: scope.name(accumulator),
                variable: scope.name(variable),
            }
        }
        Expr::PatternComprehension {
            path_variable,
            mut pattern,
            where_clause,
            map_expr,
        } => {
            // A name of the pattern is an outer node or relationship, or one
            // the pattern binds. Neither has a replacement of its own.
            let mut own: HashSet<String> = path_variable.iter().cloned().collect();
            for path in &pattern.paths {
                pattern_names(path, &mut own);
            }
            let inner = OuterNames {
                replace: &|name| (!own.contains(name)).then(|| (outer.replace)(name))?,
                bound: &|name| own.contains(name) || (outer.bound)(name),
            };
            for path in &mut pattern.paths {
                map_pattern_exprs(path, inner);
            }
            Expr::PatternComprehension {
                path_variable,
                pattern,
                where_clause: where_clause.map(|e| Box::new(replace_outer_names(*e, inner))),
                map_expr: Box::new(replace_outer_names(*map_expr, inner)),
            }
        }
        Expr::MapProjection { base, items } => Expr::MapProjection {
            base: Box::new(replace(*base)),
            items: items
                .into_iter()
                .map(|item| match item {
                    MapProjectionItem::Variable(name) => match (outer.replace)(&name) {
                        Some(value) => MapProjectionItem::LiteralEntry(name, Box::new(value)),
                        None => MapProjectionItem::Variable(name),
                    },
                    MapProjectionItem::LiteralEntry(key, value) => {
                        MapProjectionItem::LiteralEntry(key, Box::new(replace(*value)))
                    }
                    other => other,
                })
                .collect(),
        },
        Expr::Exists {
            mut query,
            from_pattern_predicate,
        } => {
            let imports = import_outer_names(&mut query, outer);
            Expr::Exists {
                query,
                from_pattern_predicate: from_pattern_predicate && !imports,
            }
        }
        Expr::CountSubquery(mut query) => {
            import_outer_names(&mut query, outer);
            Expr::CountSubquery(query)
        }
        Expr::CollectSubquery(mut query) => {
            import_outer_names(&mut query, outer);
            Expr::CollectSubquery(query)
        }
        other => other.map_children(&mut |child| replace(child)),
    }
}

/// The variables of one loop, and the names they take instead where a
/// replacement in the loop's body reads a name like theirs.
struct LoopScope {
    /// Each variable with its new name, if it needs one.
    variables: Vec<(String, Option<String>)>,
}

impl LoopScope {
    fn new<'e>(
        variables: &[&String],
        bodies: impl IntoIterator<Item = &'e Expr>,
        outer: OuterNames<'_>,
    ) -> Self {
        // What the replacements that end up in the body read.
        let mut incoming = HashSet::new();
        for body in bodies {
            let mut mentions = Mentions::default();
            uni_cypher::visit::Visitor::visit_expr(&mut mentions, body);
            for name in mentions.names() {
                if !variables.contains(&name)
                    && let Some(value) = (outer.replace)(name)
                {
                    let mut reads = Mentions::default();
                    uni_cypher::visit::Visitor::visit_expr(&mut reads, &value);
                    incoming.extend(reads.names().iter().cloned());
                }
            }
        }
        let variables = variables
            .iter()
            .map(|&variable| {
                let new = incoming
                    .contains(variable)
                    .then(|| format!("__loop_{variable}"));
                (variable.clone(), new)
            })
            .collect();
        Self { variables }
    }

    fn find(&self, name: &str) -> Option<&(String, Option<String>)> {
        self.variables.iter().find(|(old, _)| old == name)
    }

    /// The name the loop variable `variable` has now.
    fn name(&self, variable: String) -> String {
        match self.find(&variable) {
            Some((_, Some(new))) => new.clone(),
            _ => variable,
        }
    }

    /// `body`, which the loop's variables are bound in.
    fn replace(&self, body: Expr, outer: OuterNames<'_>) -> Expr {
        let inner = OuterNames {
            replace: &|name| match self.find(name) {
                Some((_, new)) => new.clone().map(Expr::Variable),
                None => (outer.replace)(name),
            },
            bound: &|name| self.find(name).is_some() || (outer.bound)(name),
        };
        replace_outer_names(body, inner)
    }
}

/// Puts a `WITH` before each part of `query` that binds the replaced names it
/// mentions, beside the other outer names it mentions. Returns whether it did.
fn import_outer_names(query: &mut Query, outer: OuterNames<'_>) -> bool {
    match query {
        Query::Single(statement) => {
            let mut mentions = Mentions::default();
            for clause in &statement.clauses {
                uni_cypher::visit::Visitor::visit_clause(&mut mentions, clause);
            }
            let mut names: Vec<&String> = mentions.names().iter().collect();
            names.sort_unstable();
            let mut replaced = false;
            let mut items = Vec::new();
            for name in names {
                let (expr, alias) = match (outer.replace)(name) {
                    Some(value) => {
                        replaced = true;
                        (value, Some(name.clone()))
                    }
                    None if (outer.bound)(name) => (Expr::Variable(name.clone()), None),
                    None => continue,
                };
                items.push(ReturnItem::Expr {
                    expr,
                    alias,
                    source_text: None,
                });
            }
            if replaced {
                let with = WithClause {
                    distinct: false,
                    items,
                    order_by: None,
                    skip: None,
                    limit: None,
                    where_clause: None,
                };
                statement.clauses.insert(0, Clause::With(with));
            }
            replaced
        }
        Query::Union { left, right, .. } => {
            let left = import_outer_names(left, outer);
            import_outer_names(right, outer) || left
        }
        Query::Schema(_) | Query::Explain(_) | Query::TimeTravel { .. } => false,
    }
}

/// Adds the names of `path`'s nodes, relationships and paths to `names`.
fn pattern_names(path: &PathPattern, names: &mut HashSet<String>) {
    names.extend(path.variable.clone());
    for element in &path.elements {
        match element {
            PatternElement::Node(node) => names.extend(node.variable.clone()),
            PatternElement::Relationship(rel) => names.extend(rel.variable.clone()),
            PatternElement::Parenthesized { pattern, .. } => pattern_names(pattern, names),
        }
    }
}

/// Replaces the outer names in the property maps and conditions of `path`.
fn map_pattern_exprs(path: &mut PathPattern, outer: OuterNames<'_>) {
    for element in &mut path.elements {
        let (properties, condition) = match element {
            PatternElement::Node(NodePattern {
                properties,
                where_clause,
                ..
            })
            | PatternElement::Relationship(RelationshipPattern {
                properties,
                where_clause,
                ..
            }) => (properties, where_clause),
            PatternElement::Parenthesized { pattern, .. } => {
                map_pattern_exprs(pattern, outer);
                continue;
            }
        };
        for slot in [properties, condition] {
            *slot = slot.take().map(|e| replace_outer_names(e, outer));
        }
    }
}
