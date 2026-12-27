// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Text that starts like two constructs keeps the one reading it has.
//!
//! The grammar rules one reading out by a lexical lookahead instead of trying
//! both (see `grammar/nesting_cost.rs`), so each lookahead must be exact. These
//! are the cases where a looser one would refuse valid text or change its
//! meaning; the oracle is the same expression with its grouping written out.

// Rust guideline compliant

use uni_cypher::ast::Expr;
use uni_cypher::{parse, parse_expression};

fn assert_reads_as(cases: &[(&str, &str)]) {
    for (text, oracle) in cases {
        let built = parse_expression(text).unwrap_or_else(|e| panic!("{text}: {e}"));
        let expected = parse_expression(oracle).unwrap_or_else(|e| panic!("{oracle}: {e}"));
        assert_eq!(built, expected, "{text} must read as {oracle}");
    }
}

/// `{k}` is a map projection, never a property map, so none of these is a
/// pattern although each looks like one up to its braces.
#[test]
fn map_projections_beside_dashes_are_arithmetic() {
    assert_reads_as(&[
        ("(a {k})--(b)", "((a {k})) - (-(b))"),
        ("(a {.k})--(b)", "((a {.k})) - (-(b))"),
        ("(a {k: 1, .x})--(b)", "((a {k: 1, .x})) - (-(b))"),
        ("(a)-[r {k}]-(b)", "((a) - ([r {k}])) - (b)"),
        ("(a) - -(b)", "(a) - (-(b))"),
        ("(a {k: 1}) - 1", "((a {k: 1})) - 1"),
    ]);
}

/// A pattern ends where its hops do; what follows is arithmetic again.
#[test]
fn a_pattern_followed_by_a_list_or_a_sum_ends_there() {
    assert_reads_as(&[
        ("(a)-->(b)-[r {k: 1}]", "((a)-->(b)) - ([r {k: 1}])"),
        (
            "(a)-->(b)--(c {k: 1} + 1)",
            "((a)-->(b)) - (-(c {k: 1} + 1))",
        ),
    ]);
    for text in [
        "(a)-->(b)-->(c)",
        "(a {k: 1, `l`: 2, 'm': 3})-->(b)",
        "(a $p)-[r $q]-(b)",
        "(a)-->(b)<-[ : T | U * 1 .. 2 { k : 1 } ]-(c : L {k: 1})",
    ] {
        match parse_expression(text) {
            Ok(Expr::Exists { .. }) => {}
            other => panic!("{text} must be one pattern: {other:?}"),
        }
    }
}

/// Whitespace in the first hop changes nothing, as in `MATCH`.
///
/// `(a: Person)-->(b)` was a syntax error, and `(a: Person)--(b)` was read as
/// `a:Person` less the negation of `b`.
#[test]
fn whitespace_in_the_first_hop_keeps_a_pattern_a_pattern() {
    assert_reads_as(&[
        ("(a: Person)-->(b)", "(a:Person)-->(b)"),
        ("(a: Person)--(b)", "(a:Person)--(b)"),
        ("(a : A : B)--( : C | D)", "(a:A:B)--(:C|D)"),
        ("(a: A | B {k: 1})--(b)", "(a:A|B {k: 1})--(b)"),
        ("(a)-[r: T]->(b)", "(a)-[r:T]->(b)"),
        ("(a)-[r: T | : U]-(b)", "(a)-[r:T|:U]-(b)"),
        ("(a)-[* 1..2]->(b)", "(a)-[*1..2]->(b)"),
        (
            "(a)-[r : T * 1 .. 2 {k: 1}]-(b)",
            "(a)-[r:T*1..2 {k: 1}]-(b)",
        ),
        ("(a: /* who */ Person)--(b)", "(a:Person)--(b)"),
        ("[(a: A)-[: T]->(b) | b.x]", "[(a:A)-[:T]->(b) | b.x]"),
    ]);
    for text in [
        "(a:Person)-->(b)",
        "(a:Person)--(b)",
        "(a: Person)-->(b)",
        "(a: Person)--(b)",
        "(a)-[r: T]->(b)",
        "(a)-[* 1..2]->(b)",
    ] {
        match parse_expression(text) {
            Ok(Expr::Exists { .. }) => {}
            other => panic!("{text} must be a pattern: {other:?}"),
        }
    }
    // Still not patterns.
    assert_reads_as(&[
        ("(a: Person) - 1", "((a:Person)) - 1"),
        ("(a: Person) - (b)", "((a:Person)) - (b)"),
        ("(a: Person) - [1]", "((a:Person)) - ([1])"),
    ]);
}

/// Argument lists the special forms of these names do not take are ordinary
/// calls, and names that merely contain a keyword commit to nothing.
#[test]
fn names_with_special_forms_are_still_functions() {
    for text in [
        "count()",
        "count(DISTINCT)",
        "count(DISTINCT x)",
        "count( /* all */ * )",
        "exists()",
        "exists(DISTINCT x)",
        "any(x IN xs)",
        "all(x IN n.where)",
        "all(x IN $where)",
        "all(x IN n:Where)",
        "all(x IN n:A|Where)",
        "none(x IN [y IN l WHERE y])",
        "single(x IN xs, 2)",
        "reduce(a = 1)",
        "reduce(a = 1, x IN xs)",
        "reduce(a = 1, x IN l:A|B)",
    ] {
        match parse_expression(text) {
            Ok(Expr::FunctionCall { .. }) => {}
            other => panic!("{text} must be a function call: {other:?}"),
        }
    }
    for text in ["any(x IN xs WHERE x)", "all(x IN n.where WHERE x)"] {
        match parse_expression(text) {
            Ok(Expr::Quantifier { .. }) => {}
            other => panic!("{text} must be a quantifier: {other:?}"),
        }
    }
    for text in [
        "any(x IN xs WHERE)",
        "any(x IN xs WHERE x, 1)",
        "reduce(a = 1, x IN xs |)",
        "count(1 1)",
        "count(* 2)",
        "exists(1 1)",
    ] {
        assert!(parse_expression(text).is_err(), "{text} must be refused");
    }
}

/// `VALID_AT` binds like the other comparison operators.
#[test]
fn valid_at_binds_tighter_than_the_boolean_operators() {
    assert_reads_as(&[
        ("e VALID_AT t AND x", "(e VALID_AT t) AND x"),
        ("e VALID_AT t OR x", "(e VALID_AT t) OR x"),
        ("NOT e VALID_AT t XOR x", "(NOT (e VALID_AT t)) XOR x"),
        ("x AND e VALID_AT t", "x AND (e VALID_AT t)"),
        ("e VALID_AT t + d", "e VALID_AT (t + d)"),
        ("e VALID_AT (t) + d", "e VALID_AT (t + d)"),
        ("e VALID_AT (t AND x)", "e VALID_AT ((t AND x))"),
        (
            "e VALID_AT (t, 'from', 'to') AND x",
            "(e VALID_AT (t, 'from', 'to')) AND x",
        ),
        ("e VALID_AT (f(t, 'a', 'b'))", "e VALID_AT f(t, 'a', 'b')"),
    ]);
    match parse_expression("e VALID_AT (f(1, 'x'), 'from', 'to')") {
        Ok(Expr::ValidAt {
            start_prop: Some(from),
            end_prop: Some(to),
            ..
        }) => assert_eq!((from.as_str(), to.as_str()), ("from", "to")),
        other => panic!("{other:?}"),
    }
}

/// Every arrow, with and without a detail, keeps its direction.
#[test]
fn arrows_keep_their_directions() {
    use uni_cypher::ast::{Clause, Direction, PatternElement, Query};
    for (arrow, want) in [
        ("-->", Direction::Outgoing),
        ("<--", Direction::Incoming),
        ("--", Direction::Both),
        ("<-->", Direction::Both),
        ("- ->", Direction::Outgoing),
        ("<- -", Direction::Incoming),
        ("-[r]->", Direction::Outgoing),
        ("<-[r]-", Direction::Incoming),
        ("-[r]-", Direction::Both),
        ("<-[r]->", Direction::Both),
        ("<- [r {k: 1}] -", Direction::Incoming),
    ] {
        let text = format!("MATCH (a){arrow}(b) RETURN a");
        let Query::Single(statement) = parse(&text).unwrap_or_else(|e| panic!("{text}: {e}"))
        else {
            panic!("{text}: not a single query");
        };
        let Clause::Match(clause) = &statement.clauses[0] else {
            panic!("{text}: not a MATCH");
        };
        let PatternElement::Relationship(relationship) = &clause.pattern.paths[0].elements[1]
        else {
            panic!("{text}: no relationship");
        };
        assert_eq!(relationship.direction, want, "{text}");
    }
}
