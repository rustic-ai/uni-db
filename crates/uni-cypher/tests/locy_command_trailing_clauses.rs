// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team
//
// Inputs the Locy front-end accepts must be honoured or refused at parse time.
//
// `ABDUCE ... RETURN` and `EXPLAIN RULE ... RETURN` used to parse into an AST
// field nothing read: ABDUCE returns the list of candidate modifications and
// EXPLAIN RULE a derivation tree, so neither result has rows to project. The
// walker now refuses the clause with a message that names what to do instead.
// The same applies to model annotations other than `@independent`, which the
// walker used to drop.

use uni_cypher::locy_ast::LocyStatement;
use uni_cypher::parse_locy;

fn parse_error(program: &str) -> String {
    match parse_locy(program) {
        Ok(parsed) => panic!("expected a parse error for {program:?}, got {parsed:?}"),
        Err(e) => e.to_string(),
    }
}

#[test]
fn abduce_return_is_refused_at_parse() {
    let msg = parse_error("ABDUCE NOT r WHERE a.name = 'A' RETURN b");
    assert!(
        msg.contains("ABDUCE does not take a RETURN clause"),
        "unexpected message: {msg}"
    );
    assert!(msg.contains("max_abduce_results"), "no remedy named: {msg}");
}

#[test]
fn explain_rule_return_is_refused_at_parse() {
    let msg = parse_error("EXPLAIN RULE r WHERE a.name = 'A' RETURN b");
    assert!(
        msg.contains("EXPLAIN RULE does not take a RETURN clause"),
        "unexpected message: {msg}"
    );
    assert!(msg.contains("top_k_proofs"), "no remedy named: {msg}");
}

/// The trailing ORDER BY / LIMIT must not be split off and re-read as a
/// separate Cypher statement, nor surface as an opaque grammar error.
#[test]
fn abduce_return_with_order_limit_is_refused_not_reparsed() {
    let msg = parse_error("ABDUCE r RETURN b ORDER BY b LIMIT 1");
    assert!(
        msg.contains("ABDUCE does not take a RETURN clause"),
        "unexpected message: {msg}"
    );
    let msg = parse_error("EXPLAIN RULE r RETURN DISTINCT b SKIP 1 LIMIT 2");
    assert!(
        msg.contains("EXPLAIN RULE does not take a RETURN clause"),
        "unexpected message: {msg}"
    );
}

/// Inside an ASSUME body the same walker refuses it.
#[test]
fn abduce_return_inside_assume_body_is_refused() {
    let msg = parse_error("ASSUME { CREATE (:N {name: 'x'}) } THEN { ABDUCE r RETURN b }");
    assert!(
        msg.contains("ABDUCE does not take a RETURN clause"),
        "unexpected message: {msg}"
    );
}

#[test]
fn abduce_without_return_parses() {
    let program = parse_locy("ABDUCE NOT r WHERE a.name = 'A'").expect("parse");
    assert!(matches!(
        &program.statements[0],
        LocyStatement::AbduceQuery(aq) if aq.negated
    ));
}

#[test]
fn explain_without_return_parses() {
    let program = parse_locy("EXPLAIN RULE r WHERE a.name = 'A'").expect("parse");
    assert!(matches!(
        &program.statements[0],
        LocyStatement::ExplainRule(_)
    ));
}

#[test]
fn query_return_order_skip_limit_still_parses() {
    let program =
        parse_locy("QUERY r WHERE a.name = 'A' RETURN DISTINCT b ORDER BY b SKIP 1 LIMIT 2")
            .expect("parse");
    match &program.statements[0] {
        LocyStatement::GoalQuery(gq) => {
            let rc = gq.return_clause.as_ref().expect("QUERY keeps its RETURN");
            assert!(rc.distinct);
            assert!(rc.order_by.is_some());
            assert!(rc.skip.is_some());
            assert!(rc.limit.is_some());
        }
        other => panic!("expected GoalQuery, got {other:?}"),
    }
}

const MODEL_TAIL: &str = "CREATE MODEL m AS INPUT (s) OUTPUT PROB p USING xervo('classify/m')";

#[test]
fn unknown_model_annotation_is_refused_at_parse() {
    let msg = parse_error(&format!("@cached {MODEL_TAIL}"));
    assert!(
        msg.contains("unknown model annotation '@cached'"),
        "unexpected message: {msg}"
    );
    assert!(msg.contains("@independent"), "no remedy named: {msg}");
}

#[test]
fn independent_annotation_still_parses() {
    let program = parse_locy(&format!("@independent {MODEL_TAIL}")).expect("parse");
    match &program.statements[0] {
        LocyStatement::Model(m) => assert!(m.annotations.independent),
        other => panic!("expected Model, got {other:?}"),
    }
}
