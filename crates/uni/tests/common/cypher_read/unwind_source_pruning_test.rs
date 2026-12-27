//! `UNWIND` must not carry the list it consumed past itself — #184.
//!
//! `UNWIND xs AS x` expands the list into rows, but every operator above copies
//! its input columns forward, and a traversal copies them once *per fan-out
//! row*. So a collected list of `n` entities, unwound and then traversed, was
//! re-materialised `rows × n` times inside `GraphUnwindStream::build_output_batch`'s
//! `take` over the input columns. On LDBC SNB IC6 at SF1 that arithmetic comes
//! to roughly 14 TB and the allocation aborts the process; inserting a bare
//! `WITH f` after the `UNWIND` makes the identical query answer correctly,
//! because the projection drops the list.
//!
//! The planner now proves the source dead and the operator drops it, so the
//! user does not have to know. These tests are about the half that is easy to
//! get wrong: the cases where the list is **not** dead and pruning it would
//! turn a memory fix into a wrong answer. The pruning itself is pinned by
//! `dead_unwind_source_tests` in the planner, which asserts on the analysis
//! rather than on a memory figure no test can afford to reproduce.

use uni_db::{Uni, Value};

/// `a` knows `b` and `c`; `b` wrote `p1`, `c` wrote `p2`.
async fn fixture() -> Uni {
    let db = Uni::in_memory().build().await.unwrap();
    let tx = db.session().tx().await.unwrap();
    tx.execute("CREATE LABEL P (name STRING)").await.unwrap();
    tx.execute("CREATE LABEL Post (title STRING)")
        .await
        .unwrap();
    tx.execute("CREATE EDGE TYPE KNOWS FROM P TO P")
        .await
        .unwrap();
    tx.execute("CREATE EDGE TYPE HAS_CREATOR FROM Post TO P")
        .await
        .unwrap();
    tx.execute("CREATE (:P {name:'a'}), (:P {name:'b'}), (:P {name:'c'})")
        .await
        .unwrap();
    tx.execute("CREATE (:Post {title:'p1'}), (:Post {title:'p2'})")
        .await
        .unwrap();
    for (from, to) in [("a", "b"), ("a", "c")] {
        tx.execute(&format!(
            "MATCH (x:P {{name:'{from}'}}), (y:P {{name:'{to}'}}) CREATE (x)-[:KNOWS]->(y)"
        ))
        .await
        .unwrap();
    }
    for (person, post) in [("b", "p1"), ("c", "p2")] {
        tx.execute(&format!(
            "MATCH (x:P {{name:'{person}'}}), (p:Post {{title:'{post}'}}) \
             CREATE (p)-[:HAS_CREATOR]->(x)"
        ))
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();
    db
}

async fn strings(db: &Uni, q: &str) -> Vec<String> {
    let mut out: Vec<String> = db
        .session()
        .query(q)
        .await
        .unwrap_or_else(|e| panic!("{q}\n  failed: {e}"))
        .rows()
        .iter()
        .map(|r| match &r.values()[0] {
            Value::String(s) => s.clone(),
            other => format!("{other:?}"),
        })
        .collect();
    out.sort();
    out
}

/// LDBC IC6's shape: collect, UNWIND, traverse from the unwound entity. The
/// list is dead after the UNWIND, so it is dropped — and the answer must be
/// exactly what it was when the list rode along.
#[tokio::test]
async fn collect_unwind_traverse_still_answers() {
    let db = fixture().await;
    let got = strings(
        &db,
        "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
         WITH collect(DISTINCT friend) AS friends \
         UNWIND friends AS f \
         MATCH (f)<-[:HAS_CREATOR]-(post:Post) \
         RETURN post.title AS t",
    )
    .await;
    assert_eq!(got, vec!["p1".to_string(), "p2".to_string()]);
}

/// The list is returned, so it is live and must survive the UNWIND.
#[tokio::test]
async fn a_list_returned_after_unwind_survives() {
    let db = fixture().await;
    let r = db
        .session()
        .query(
            "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
             WITH collect(DISTINCT friend.name) AS names \
             UNWIND names AS n \
             RETURN n AS one, names AS all_of_them",
        )
        .await
        .unwrap();
    assert_eq!(r.rows().len(), 2);
    for row in r.rows() {
        match &row.values()[1] {
            Value::List(items) => assert_eq!(items.len(), 2, "the whole list must still be there"),
            other => panic!("expected the collected list, got {other:?}"),
        }
    }
}

/// `size(names)` reads the list without returning it — still live.
#[tokio::test]
async fn a_list_read_by_a_function_after_unwind_survives() {
    let db = fixture().await;
    let r = db
        .session()
        .query(
            "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
             WITH collect(DISTINCT friend.name) AS names \
             UNWIND names AS n \
             RETURN n AS one, size(names) AS howmany",
        )
        .await
        .unwrap();
    assert_eq!(r.rows().len(), 2);
    assert_eq!(r.rows()[0].values()[1], Value::Int(2));
}

/// `RETURN *` names nothing, so the analysis has to stand down rather than
/// conclude the list is unread.
#[tokio::test]
async fn a_wildcard_return_after_unwind_keeps_the_list() {
    let db = fixture().await;
    let r = db
        .session()
        .query(
            "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
             WITH collect(DISTINCT friend.name) AS names \
             UNWIND names AS n \
             RETURN *",
        )
        .await
        .unwrap();
    assert_eq!(r.rows().len(), 2);
    assert!(
        r.columns().iter().any(|c| c == "names"),
        "RETURN * must still carry the list; got columns {:?}",
        r.columns()
    );
}

/// The same list unwound twice: blanking hides each UNWIND from the other, so
/// neither may be treated as the only reader.
#[tokio::test]
async fn a_list_unwound_twice_still_expands_twice() {
    let db = fixture().await;
    let r = db
        .session()
        .query(
            "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
             WITH collect(DISTINCT friend.name) AS names \
             UNWIND names AS n1 \
             UNWIND names AS n2 \
             RETURN count(*) AS c",
        )
        .await
        .unwrap();
    // 2 × 2 — if the first UNWIND had dropped `names`, the second could not run.
    assert_eq!(r.rows()[0].values()[0], Value::Int(4));
}

/// An UNWIND whose source is not a variable has no column to drop.
#[tokio::test]
async fn unwind_over_a_computed_list_is_unaffected() {
    let db = fixture().await;
    let r = db
        .session()
        .query("UNWIND range(1, 4) AS i RETURN count(i) AS c")
        .await
        .unwrap();
    assert_eq!(r.rows()[0].values()[0], Value::Int(4));
}

/// `count(*)` carries an `Expr::Wildcard` argument. It names nothing extra, so
/// it must not be mistaken for `RETURN *` and stand the analysis down — that
/// would disable pruning for essentially every aggregate query, which is most
/// of the shapes this exists for. LDBC IC6 ends in exactly this form.
#[tokio::test]
async fn count_star_does_not_disable_pruning() {
    let db = fixture().await;
    let r = db
        .session()
        .query(
            "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
             WITH collect(DISTINCT friend) AS friends \
             UNWIND friends AS f \
             MATCH (f)<-[:HAS_CREATOR]-(post:Post) \
             RETURN count(*) AS c",
        )
        .await
        .unwrap();
    assert_eq!(r.rows()[0].values()[0], Value::Int(2));
}

// ---- #197: a read the planner could not see, so the column was dropped ----
//
// `mark_dead_unwind_sources` proves the source dead by absence. A read the AST
// walker skipped therefore looked like no read at all, and the column was
// pruned out from under its reader. Measured before the fix, each of these
// failed with a hard schema error ("No field named names") and answered
// correctly the moment pruning was disabled — so the pruning, not the subquery
// support, was the cause.

/// `EXISTS { MATCH (r:P {name: …}) }` — the read lives in the pattern's inline
/// property map, which the `Match` arm walked straight past.
#[tokio::test]
async fn a_list_read_in_an_exists_pattern_survives_the_unwind() {
    let db = fixture().await;
    let got = strings(
        &db,
        "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
         WITH collect(DISTINCT friend.name) AS names \
         UNWIND names AS n \
         MATCH (q:P) WHERE q.name = n AND EXISTS { MATCH (r:P {name: head(names)}) } \
         RETURN q.name AS t",
    )
    .await;
    assert_eq!(got, vec!["b".to_string(), "c".to_string()]);
}

/// The same read from a `RETURN` projection rather than a `WHERE`.
#[tokio::test]
async fn a_list_read_in_a_projected_exists_survives_the_unwind() {
    let db = fixture().await;
    let rows = db
        .session()
        .query(
            "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
             WITH collect(DISTINCT friend.name) AS names \
             UNWIND names AS n \
             MATCH (q:P) WHERE q.name = n \
             RETURN q.name AS t, EXISTS { MATCH (r:P {name: head(names)}) } AS e",
        )
        .await
        .expect("the list is read inside the EXISTS body");
    assert_eq!(rows.rows().len(), 2);
    for row in rows.rows() {
        assert_eq!(row.values()[1], Value::Bool(true));
    }
}

/// `COLLECT { … }` reaches the same walker as `EXISTS`.
#[tokio::test]
async fn a_list_read_in_a_collect_subquery_survives_the_unwind() {
    let db = fixture().await;
    let rows = db
        .session()
        .query(
            "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
             WITH collect(DISTINCT friend.name) AS names \
             UNWIND names AS n \
             MATCH (q:P) WHERE q.name = n \
             RETURN q.name AS t, \
                    COLLECT { MATCH (r:P {name: head(names)}) RETURN r.name } AS l",
        )
        .await
        .expect("the list is read inside the COLLECT body");
    assert_eq!(rows.rows().len(), 2);
    for row in rows.rows() {
        // head(names) is a single name, so exactly one P matches it.
        match &row.values()[1] {
            Value::List(items) => assert_eq!(items.len(), 1, "one match for head(names)"),
            other => panic!("expected a list, got {other:?}"),
        }
    }
}

/// A pattern comprehension carries a pattern too, and had the identical gap.
#[tokio::test]
async fn a_list_read_in_a_pattern_comprehension_survives_the_unwind() {
    let db = fixture().await;

    // `names` is `collect(DISTINCT ...)` over a's friends, so `head(names)` is
    // 'b' or 'c' with no guaranteed order. On the bare fixture neither has an
    // outgoing :KNOWS, so the comprehension returns an empty list either way --
    // deterministic, but indistinguishable from a comprehension that never ran
    // (#205). Giving b and c the *same* outgoing neighbour makes the result
    // non-empty and still order-independent: 'd' whichever head is picked.
    let tx = db.session().tx().await.unwrap();
    tx.execute("CREATE (:P {name:'d'})").await.unwrap();
    for from in ["b", "c"] {
        tx.execute(&format!(
            "MATCH (x:P {{name:'{from}'}}), (y:P {{name:'d'}}) CREATE (x)-[:KNOWS]->(y)"
        ))
        .await
        .unwrap();
    }
    tx.commit().await.unwrap();

    let rows = db
        .session()
        .query(
            "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
             WITH collect(DISTINCT friend.name) AS names \
             UNWIND names AS n \
             MATCH (q:P) WHERE q.name = n \
             RETURN q.name AS t, [(x:P {name: head(names)})-[:KNOWS]->(y) | y.name] AS l",
        )
        .await
        .expect("the list is read inside the comprehension's pattern");
    assert_eq!(rows.rows().len(), 2);
    for row in rows.rows() {
        let l: Vec<String> = row.get("l").unwrap();
        assert_eq!(
            l,
            vec!["d".to_string()],
            "the comprehension must read `names` inside its own pattern, not \
             come back empty because the list was pruned away"
        );
    }
}

/// A `RETURN *` inside a subquery body is a wildcard the plan-level survey
/// cannot see, and it does export outer-scope variables — so the analysis must
/// stand down rather than reason from absence.
#[tokio::test]
async fn a_wildcard_in_a_subquery_body_does_not_break_the_query() {
    let db = fixture().await;
    let got = strings(
        &db,
        "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
         WITH collect(DISTINCT friend.name) AS names \
         UNWIND names AS n \
         MATCH (q:P) WHERE q.name = n AND EXISTS { MATCH (r:P) RETURN * } \
         RETURN q.name AS t",
    )
    .await;
    assert_eq!(got, vec!["b".to_string(), "c".to_string()]);
}

/// The operator emits its expansion in `batch_size` chunks rather than one
/// batch per input batch (#198), so an expansion larger than a chunk crosses
/// boundaries the cursor has to carry. The count is the cheap assertion that
/// no row was dropped or duplicated there.
#[tokio::test]
async fn an_expansion_larger_than_one_chunk_keeps_every_row() {
    let db = fixture().await;
    let r = db
        .session()
        .query("UNWIND range(1, 20000) AS x RETURN count(x) AS c")
        .await
        .expect("unwind a list spanning several output chunks");
    assert_eq!(r.rows()[0].values()[0], Value::Int(20000));
}

/// Chunking moves the batch boundary and nothing else: order across the
/// boundary must still be the list's own order.
#[tokio::test]
async fn order_survives_the_chunk_boundary() {
    let db = fixture().await;
    let r = db
        .session()
        .query("UNWIND range(1, 20000) AS x RETURN collect(x) AS xs")
        .await
        .expect("collect an expansion spanning several output chunks");
    let Value::List(xs) = &r.rows()[0].values()[0] else {
        panic!("expected a list, got {:?}", r.rows()[0].values()[0]);
    };
    let expected: Vec<Value> = (1..=20000).map(Value::Int).collect();
    assert_eq!(xs, &expected);
}

/// A row that expands to nothing sits between rows that do. It must not shift
/// the rows around it onto the wrong input row — the failure a per-row cursor
/// makes possible and the whole-batch form could not.
#[tokio::test]
async fn empty_and_null_rows_do_not_desynchronise_the_expansion() {
    let db = fixture().await;
    let got = strings(
        &db,
        "UNWIND [{k:'a', xs:[]}, {k:'b', xs:['b1','b2']}, {k:'c', xs:null}, \
                 {k:'d', xs:['d1']}] AS row \
         UNWIND row.xs AS x \
         RETURN row.k + ':' + x AS t",
    )
    .await;
    assert_eq!(
        got,
        vec!["b:b1".to_string(), "b:b2".to_string(), "d:d1".to_string()]
    );
}

/// A subquery body can read an outer-scope variable that is not an entity.
///
/// `ExistsExecExpr` derived the body's in-scope variables by sniffing the outer
/// batch schema for entity shapes — a `._vid` suffix, a struct column, or a bare
/// integer. A scalar or a list bound by the enclosing query matched none of
/// them, so the body could not see it at all. Two error modes, one cause: a
/// direct read failed at planning with `UndefinedVariable`, and an `UNWIND` over
/// it failed later with `Column '<name>' not found for UNWIND` (#199, which
/// reported only the second).
///
/// The values matter more than the row counts here. Every shape below returns
/// two rows either way once it stops erroring, so asserting the count alone
/// would pass without the body ever reading the outer variable.
#[tokio::test]
async fn a_subquery_body_reads_an_outer_scalar_and_list() {
    let db = fixture().await;
    let head = "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
                WITH collect(DISTINCT friend.name) AS names UNWIND names AS n ";

    // `names` is ['b','c'], so `n` takes each in turn and there are three P nodes.
    for (q, want) in [
        // The outer scalar, read in a predicate.
        (
            "RETURN n, COUNT { MATCH (z:P) WHERE z.name = n RETURN z } AS c",
            1,
        ),
        // The outer scalar, read in the body's RETURN: the count is of P nodes.
        ("RETURN n, COUNT { MATCH (z:P) RETURN n } AS c", 3),
        // The outer list, unwound inside the body.
        ("RETURN n, COUNT { UNWIND names AS y RETURN y } AS c", 2),
        (
            "RETURN n, COUNT { UNWIND names AS y MATCH (z:P) WHERE z.name = y RETURN z } AS c",
            2,
        ),
        // The outer list, read without unwinding.
        (
            "RETURN n, COUNT { MATCH (z:P) WHERE z.name IN names RETURN z } AS c",
            2,
        ),
    ] {
        let r = db.session().query(&format!("{head}{q}")).await.unwrap();
        let mut got: Vec<i64> = r
            .rows()
            .iter()
            .map(|row| match row.values()[1] {
                Value::Int(i) => i,
                ref other => panic!("expected an integer count, got {other:?} for {q}"),
            })
            .collect();
        got.sort_unstable();
        assert_eq!(got, vec![want, want], "wrong counts for {q}");
    }

    // The same body under EXISTS rather than COUNT.
    let r = db
        .session()
        .query(&format!(
            "{head}RETURN n, EXISTS {{ UNWIND names AS y MATCH (z:P) WHERE z.name = y RETURN z }} AS e"
        ))
        .await
        .unwrap();
    assert_eq!(r.rows().len(), 2);
    for row in r.rows() {
        assert_eq!(row.values()[1], Value::Bool(true));
    }
}

/// A pattern of a subquery's body cannot reuse the name of an outer string.
///
/// The body sees the outer variables, so `n` is the string 'b' or 'c' there
/// and no node (openCypher: `VariableTypeConflict`). It was matched afresh,
/// which hid a scan of every label from an authorization policy that took `n`
/// for bound. Under a name of its own the body ranges over all nodes, with the
/// outer columns in scope.
#[tokio::test]
async fn a_body_pattern_is_not_an_outer_string() {
    let db = fixture().await;
    let refused = db
        .session()
        .query(
            "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
             WITH collect(DISTINCT friend.name) AS names UNWIND names AS n \
             RETURN n, COUNT { MATCH (n:P) RETURN n } AS c",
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
            "MATCH (person:P {name:'a'})-[:KNOWS]->(friend:P) \
             WITH collect(DISTINCT friend.name) AS names UNWIND names AS n \
             RETURN n, COUNT { MATCH (m:P) RETURN m } AS c",
        )
        .await
        .unwrap();
    let mut got: Vec<i64> = r
        .rows()
        .iter()
        .map(|row| match row.values()[1] {
            Value::Int(i) => i,
            ref other => panic!("expected an integer count, got {other:?}"),
        })
        .collect();
    got.sort_unstable();
    // `m` ranges over all three P nodes, independent of the outer `n`.
    assert_eq!(got, vec![3, 3]);
}
