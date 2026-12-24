//! A pattern comprehension whose pattern variables are all fresh.
//!
//! `[(a:P)-[:KNOWS]->(b:P) | a.name]` binds nothing from the outer scope. The
//! vectorized operator anchors on the first pattern node that already has a
//! `{var}._vid` column in the input schema, so with everything fresh it had no
//! anchor and the query failed outright:
//!
//! ```text
//! No anchor node found in pattern comprehension. None of the pattern variables
//! have a corresponding `_vid` column in the input schema.
//! ```
//!
//! All the forms below are legal openCypher. The openCypher TCK's eleven
//! pattern-comprehension scenarios
//! (`crates/uni-tck/tck/features/expressions/pattern/Pattern2.feature`) *all*
//! anchor on a variable bound by an outer `MATCH`, so passing them establishes
//! "anchored pattern comprehensions work" — not "pattern comprehensions work".
//! These tests cover what the suite structurally cannot see.
//!
//! Note the contrast with pattern *predicates*, which already worked:
//! `MATCH (n:P) WHERE (:P)-[:KNOWS]->(:P) RETURN n.name` returns all rows,
//! because `compile_pattern_exists` falls back to a general subquery path when
//! anchoring fails. Comprehensions had no such fallback.

use uni_db::{Uni, Value};

/// `a` knows `b`; `c` knows nobody. One KNOWS edge in total.
async fn fixture() -> Uni {
    let db = Uni::in_memory().build().await.unwrap();
    let tx = db.session().tx().await.unwrap();
    tx.execute("CREATE LABEL P (name STRING)").await.unwrap();
    tx.execute("CREATE EDGE TYPE KNOWS FROM P TO P")
        .await
        .unwrap();
    tx.execute("CREATE (:P {name:'a'}), (:P {name:'b'}), (:P {name:'c'})")
        .await
        .unwrap();
    tx.execute("MATCH (x:P {name:'a'}), (y:P {name:'b'}) CREATE (x)-[:KNOWS]->(y)")
        .await
        .unwrap();
    tx.commit().await.unwrap();
    db
}

fn as_list(v: &Value) -> Vec<Value> {
    match v {
        Value::List(items) => items.clone(),
        other => panic!("expected a list, got {other:?}"),
    }
}

/// The anchored form, which has always worked. Guards against a regression in
/// the vectorized path while the unanchored one is added beside it.
#[tokio::test]
async fn anchored_comprehension_still_works() {
    let db = fixture().await;
    let r = db
        .session()
        .query("MATCH (n:P) RETURN n.name AS name, [(n)-[:KNOWS]->(b) | b.name] AS l")
        .await
        .unwrap();
    let mut got: Vec<(String, usize)> = r
        .rows()
        .iter()
        .map(|row| match &row.values()[0] {
            Value::String(s) => (s.clone(), as_list(&row.values()[1]).len()),
            other => panic!("expected a name, got {other:?}"),
        })
        .collect();
    got.sort();
    assert_eq!(
        got,
        vec![
            ("a".to_string(), 1),
            ("b".to_string(), 0),
            ("c".to_string(), 0)
        ]
    );
}

/// No outer scope at all.
#[tokio::test]
async fn unanchored_with_no_outer_match() {
    let db = fixture().await;
    let r = db
        .session()
        .query("RETURN [(a:P)-[:KNOWS]->(b:P) | a.name] AS l")
        .await
        .unwrap();
    assert_eq!(
        as_list(&r.rows()[0].values()[0]),
        vec![Value::String("a".to_string())]
    );
}

/// An outer scope exists, but the comprehension references none of it — so the
/// same list must come back for every outer row. This is also the invariant a
/// later "evaluate once and broadcast" rewrite has to preserve.
#[tokio::test]
async fn uncorrelated_yields_the_same_list_for_every_row() {
    let db = fixture().await;
    let r = db
        .session()
        .query("MATCH (n:P) RETURN [(a:P)-[:KNOWS]->(b:P) | a.name] AS l")
        .await
        .unwrap();
    assert_eq!(r.rows().len(), 3, "one row per :P node");
    for row in r.rows() {
        assert_eq!(
            as_list(&row.values()[0]),
            vec![Value::String("a".to_string())]
        );
    }
}

/// The IC10-adjacent shape: an unanchored comprehension measured by `size()`.
#[tokio::test]
async fn unanchored_inside_size() {
    let db = fixture().await;
    let r = db
        .session()
        .query("MATCH (n:P) RETURN size([(a:P)-[:KNOWS]->(b:P) | 1]) AS c")
        .await
        .unwrap();
    for row in r.rows() {
        assert_eq!(row.values()[0], Value::Int(1));
    }
}

/// Correlated, but not by an equality that could pin an anchor. The result must
/// differ per outer row, which is what distinguishes this from the uncorrelated
/// case above.
#[tokio::test]
async fn correlated_by_a_non_equality_predicate() {
    let db = fixture().await;
    let r = db
        .session()
        .query(
            "MATCH (n:P) RETURN n.name AS name, \
             [(a:P)-[:KNOWS]->(b:P) WHERE a.name >= n.name | a.name] AS l",
        )
        .await
        .unwrap();
    let mut got: Vec<(String, usize)> = r
        .rows()
        .iter()
        .map(|row| match &row.values()[0] {
            Value::String(s) => (s.clone(), as_list(&row.values()[1]).len()),
            other => panic!("expected a name, got {other:?}"),
        })
        .collect();
    got.sort();
    // The only match has a.name = 'a', so it survives only for n.name <= 'a'.
    assert_eq!(
        got,
        vec![
            ("a".to_string(), 1),
            ("b".to_string(), 0),
            ("c".to_string(), 0)
        ]
    );
}

/// An unanchored comprehension that matches nothing yields an empty list, not a
/// dropped row and not null.
#[tokio::test]
async fn unanchored_with_no_matches_is_an_empty_list() {
    let db = fixture().await;
    let r = db
        .session()
        .query("MATCH (n:P) RETURN n.name AS name, [(a:P)-[:KNOWS]->(b:P) WHERE a.name = 'zz' | a.name] AS l")
        .await
        .unwrap();
    assert_eq!(r.rows().len(), 3);
    for row in r.rows() {
        assert!(as_list(&row.values()[1]).is_empty());
    }
}

/// Unanchored pattern *predicates* already worked via the EXISTS fallback. Kept
/// as the control that establishes the asymmetry this work removes.
#[tokio::test]
async fn unanchored_pattern_predicate_control() {
    let db = fixture().await;
    let r = db
        .session()
        .query("MATCH (n:P) WHERE (:P)-[:KNOWS]->(:P) RETURN n.name AS name")
        .await
        .unwrap();
    assert_eq!(r.rows().len(), 3);
}

/// A pattern variable is the outer variable of its name, which must be a node.
///
/// The pattern was matched afresh over an outer string, against openCypher
/// (`VariableTypeConflict`), so a check that took `a` for bound judged a scan
/// of every label as none. Under a name of its own the pattern is a fresh one.
#[tokio::test]
async fn a_pattern_variable_is_not_an_outer_string() {
    let db = fixture().await;
    let refused = db
        .session()
        .query(
            "MATCH (p:P {name:'c'}) WITH p.name AS a \
             RETURN a, [(a:P)-[:KNOWS]->(b:P) | a.name] AS l",
        )
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("VariableTypeConflict"),
        "{refused}"
    );
    let r = db
        .session()
        .query(
            "MATCH (p:P {name:'c'}) WITH p.name AS a \
             RETURN a, [(x:P)-[:KNOWS]->(b:P) | x.name] AS l",
        )
        .await
        .unwrap();
    assert_eq!(r.rows().len(), 1);
    assert_eq!(r.rows()[0].values()[0], Value::String("c".to_string()));
    // `x` is the KNOWS source, not the outer string 'c'.
    assert_eq!(
        as_list(&r.rows()[1 - 1].values()[1]),
        vec![Value::String("a".to_string())]
    );
}

/// Correlating through an outer variable, which the fallback must resolve by
/// declaring the outer row's bare columns in the subquery's scope.
///
/// LDBC SNB IC14 correlates the same way but reaches its outer relationship via
/// `startNode(r).id`. That form cannot be tested here because `startNode(e).name`
/// does not plan at all — `MATCH ()-[e:KNOWS]->() RETURN startNode(e).name` fails
/// with `Schema error: No field named e`, with no comprehension involved. It is
/// an independent defect, reported separately.
#[tokio::test]
async fn correlates_through_an_outer_variable() {
    let db = fixture().await;
    let r = db
        .session()
        .query(
            "MATCH (n:P) RETURN n.name AS name, \
             [(a:P)-[:KNOWS]->(b:P) WHERE a.name = n.name | a.name] AS l",
        )
        .await
        .unwrap();
    let mut got: Vec<(String, usize)> = r
        .rows()
        .iter()
        .map(|row| match &row.values()[0] {
            Value::String(s) => (s.clone(), as_list(&row.values()[1]).len()),
            other => panic!("expected a name, got {other:?}"),
        })
        .collect();
    got.sort();
    // Only 'a' is a KNOWS source, so only that outer row correlates.
    assert_eq!(
        got,
        vec![
            ("a".to_string(), 1),
            ("b".to_string(), 0),
            ("c".to_string(), 0)
        ]
    );
}

/// An uncorrelated comprehension is evaluated once, not once per row (#206).
///
/// Asserted as a *count* rather than a duration. The defect's shape is "N
/// executions where one would do", and a count states that exactly: it is
/// exact under load, needs no fixture large enough for a stopwatch to resolve,
/// and expresses the issue's own acceptance criterion ("the ratio stops growing
/// with N") without a clock. Timing was a poor instrument here — the wall-clock
/// probe for this shape does not finish at N=50 in fifteen minutes.
///
/// This test previously asserted `executions == rows`, pinning the cost with a
/// note to invert it when the hoist landed. This is that inversion.
#[tokio::test]
async fn an_uncorrelated_comprehension_is_evaluated_once() {
    let db = fixture().await;
    let r = db
        .session()
        .query("MATCH (n:P) RETURN [(a:P)-[:KNOWS]->(b:P) | a.name] AS l")
        .await
        .unwrap();
    let rows = r.rows().len();
    let executions = r.metrics().subquery_executions;

    assert_eq!(rows, 3, "one row per :P node");
    assert!(
        executions > 0,
        "no sub-plan execution was counted, so this test measured nothing and \
         would pass with the fallback removed entirely"
    );
    assert_eq!(
        executions, 1,
        "an uncorrelated comprehension must be evaluated once and broadcast, \
         not re-evaluated per outer row"
    );
}

/// A correlated comprehension genuinely needs one execution per outer row.
///
/// The control for the test above: it is the *uncorrelated* case where the
/// repeated work is redundant. Keeping both means a hoist that fired too
/// eagerly — collapsing a correlated comprehension to one evaluation — fails
/// here rather than silently returning one row's answer for every row.
#[tokio::test]
async fn a_correlated_comprehension_runs_once_per_row_by_necessity() {
    let db = fixture().await;
    // The predicate is `<`, not `>`, and that is load-bearing. The only matching
    // pair is (a)-[:KNOWS]->(b) with `a.name = 'a'`, which is not greater than
    // any name in the fixture -- so under `>` every row's list came back empty
    // and a comprehension wrongly hoisted to one evaluation produced the same
    // all-empty answer. The metric caught that; the values could not. Under `<`
    // the rows genuinely differ, so both observables have teeth (#205).
    let r = db
        .session()
        .query("MATCH (n:P) RETURN n.name AS who, [(a:P)-[:KNOWS]->(b:P) WHERE a.name < n.name | a.name] AS l")
        .await
        .unwrap();
    assert_eq!(
        r.metrics().subquery_executions,
        r.rows().len() as u64,
        "a correlated comprehension must keep its per-row execution"
    );
    for row in r.rows() {
        let who: String = row.get("who").unwrap();
        let want = if who == "a" {
            // 'a' < 'a' is false.
            vec![]
        } else {
            vec![Value::String("a".into())]
        };
        assert_eq!(
            as_list(row.value("l").unwrap()),
            want,
            "row {who}: a hoisted comprehension would broadcast one row's answer"
        );
    }
}

/// A binding form in the body does not by itself make a comprehension correlated.
///
/// `reduce` names an accumulator and an element variable of its own. Counting
/// those as references to the outer row made every comprehension containing one
/// fall to the per-row path, which is a false negative: the body here reads
/// nothing but its own bindings and the pattern's.
#[tokio::test]
async fn a_reduce_over_its_own_bindings_is_still_uncorrelated() {
    let db = fixture().await;
    let r = db
        .session()
        .query(
            "MATCH (n:P) RETURN [(a:P)-[:KNOWS]->(b:P) | \
             reduce(s = 0, x IN [1, 2, 3] | s + x)] AS l",
        )
        .await
        .unwrap();
    assert_eq!(
        r.metrics().subquery_executions,
        1,
        "a `reduce` over its own bindings must not force the per-row path"
    );
    for row in r.rows() {
        assert_eq!(as_list(&row.values()[0]), vec![Value::Int(6)]);
    }
}

/// A list comprehension in the body, likewise.
#[tokio::test]
async fn a_list_comprehension_over_its_own_binding_is_still_uncorrelated() {
    let db = fixture().await;
    let r = db
        .session()
        .query("MATCH (n:P) RETURN [(a:P)-[:KNOWS]->(b:P) | [x IN [1, 2] | x + 1]] AS l")
        .await
        .unwrap();
    assert_eq!(r.metrics().subquery_executions, 1);
    // The execution count says the comprehension was evaluated once; only the
    // value says its body ran at all. One matching pair yields one element,
    // itself the inner list `[2, 3]` (#205).
    for row in r.rows() {
        assert_eq!(
            as_list(row.value("l").unwrap()),
            vec![Value::List(vec![Value::Int(2), Value::Int(3)])]
        );
    }
}

/// The safety case: a binding form whose body *does* reach the outer row.
///
/// The whole risk of teaching `free_variables` about binding forms is removing
/// one name too many and calling a correlated comprehension uncorrelated —
/// which would broadcast one row's answer over every row, silently. Here the
/// `reduce` body reads `n`, so subtracting its own bindings must still leave
/// `n` free and the comprehension must stay per-row.
#[tokio::test]
async fn a_reduce_that_reads_the_outer_row_stays_correlated() {
    let db = fixture().await;
    let r = db
        .session()
        .query(
            "MATCH (n:P) RETURN [(a:P)-[:KNOWS]->(b:P) | \
             reduce(s = 0, x IN [1] | s + size(n.name))] AS l",
        )
        .await
        .unwrap();
    let rows = r.rows().len();
    assert_eq!(rows, 3);
    assert_eq!(
        r.metrics().subquery_executions,
        rows as u64,
        "a body that reads the outer row must keep its per-row execution"
    );
    // Every fixture name is one character, so `size(n.name)` is 1 for every
    // row and the value cannot separate correlated from hoisted here -- the
    // metric above is what does that. It still separates "the body ran" from
    // "the pattern matched nothing", which an empty list would signal (#205).
    for row in r.rows() {
        assert_eq!(as_list(row.value("l").unwrap()), vec![Value::Int(1)]);
    }
}

/// A subquery in the body is still declined.
///
/// `Exists` hides a whole `Query`, which the expression walker does not model.
/// Declining costs a per-row evaluation that was already being paid; guessing
/// would not be recoverable. Pinned so the decline stays deliberate.
#[tokio::test]
async fn a_subquery_in_the_body_still_takes_the_per_row_path() {
    let db = fixture().await;
    let r = db
        .session()
        .query(
            "MATCH (n:P) RETURN [(a:P)-[:KNOWS]->(b:P) \
             WHERE EXISTS { MATCH (z:P) RETURN z } | a.name] AS l",
        )
        .await
        .unwrap();
    // `subquery_executions` counts every per-row execution: the comprehension
    // once per outer row, and the uncorrelated `EXISTS` in its body once per
    // execution of that body (one `(a, b)` pair each). Hoisting the
    // comprehension would make both counts 1.
    assert_eq!(
        r.metrics().subquery_executions,
        2 * r.rows().len() as u64,
        "a body containing a subquery must not be hoisted on a guess"
    );
    // The `EXISTS` holds, so the one matching pair contributes `a.name`. An
    // empty list here would mean the decline was measured on a comprehension
    // that never produced anything (#205).
    for row in r.rows() {
        assert_eq!(
            as_list(row.value("l").unwrap()),
            vec![Value::String("a".into())]
        );
    }
}

/// A comprehension that no node ties to the row may be tied to it by a
/// relationship, by a value read inside the pattern, or by a name of a body
/// further out. Each row then has an answer of its own; the first row's was
/// given to all of them.
#[tokio::test]
async fn what_ties_a_comprehension_to_its_row_need_not_be_a_node() {
    let db = Uni::temporary().build().await.unwrap();
    db.session()
        .run(
            "CREATE (a:D {n: 1}), (b:D {n: 2}), (c:D {n: 3}), \
             (a)-[:L {n: 1}]->(b), (b)-[:L {n: 2}]->(c), (c)-[:L {n: 3}]->(a)",
        )
        .await
        .unwrap();
    // The comprehension, and the subquery that says the same.
    let cases = [
        (
            "MATCH ()-[x:L]->() RETURN x.n AS k, [()-[x]->(t) | t.n] AS l ORDER BY k",
            "MATCH ()-[x:L]->() RETURN x.n AS k, COLLECT { MATCH ()-[x]->(t) RETURN t.n } AS l ORDER BY k",
        ),
        (
            "MATCH (a:D) RETURN a.n AS k, [(:D {n: a.n})-[:L]->(t) | t.n] AS l ORDER BY k",
            "MATCH (a:D) RETURN a.n AS k, COLLECT { MATCH (:D {n: a.n})-[:L]->(t) RETURN t.n } AS l ORDER BY k",
        ),
        (
            "UNWIND [1, 2, 3] AS k RETURN k, [()-[:L {n: k}]->(t) | t.n] AS l ORDER BY k",
            "UNWIND [1, 2, 3] AS k RETURN k, COLLECT { MATCH ()-[:L {n: k}]->(t) RETURN t.n } AS l ORDER BY k",
        ),
        (
            "UNWIND [1, 2, 3] AS k RETURN k, [(p:D WHERE p.n = k)-[:L]->(t) | t.n] AS l ORDER BY k",
            "UNWIND [1, 2, 3] AS k RETURN k, COLLECT { MATCH (p:D WHERE p.n = k)-[:L]->(t) RETURN t.n } AS l ORDER BY k",
        ),
        (
            "MATCH ()-[x:L]->() RETURN x.n AS k, \
             COLLECT { UNWIND [1, 2] AS i RETURN size([()-[x]->(t) | t.n]) + head([()-[x]->(t) | t.n]) } AS l \
             ORDER BY k",
            "MATCH ()-[x:L]->() RETURN x.n AS k, \
             COLLECT { UNWIND [1, 2] AS i MATCH ()-[x]->(t) RETURN 1 + t.n } AS l ORDER BY k",
        ),
    ];
    let mut wrong = Vec::new();
    for (comprehension, subquery) in cases {
        let rows = |r: uni_db::QueryResult| {
            r.rows()
                .iter()
                .map(|row| format!("{:?}", row.values()))
                .collect::<Vec<_>>()
        };
        let expected = rows(db.session().query(subquery).await.unwrap());
        assert_eq!(expected.len(), 3, "{subquery}");
        assert_ne!(expected[0], expected[1], "{subquery}");
        let got = rows(db.session().query(comprehension).await.unwrap());
        if got != expected {
            wrong.push(format!("{comprehension}\n  {got:?}\n  {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
