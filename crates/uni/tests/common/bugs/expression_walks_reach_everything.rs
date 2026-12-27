// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An expression means the same wherever a query may hold one.
//!
//! Several passes walked expressions or clauses with a hand-written list of
//! variants, and what the list missed was refused: temporal functions in
//! `MERGE`, `FOREACH`, a `YIELD`'s `WHERE` and `WITH RECURSIVE`; a variable read
//! only inside a comprehension; a comprehension inside an index.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{Uni, Value};

async fn fixture() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema().label("Declared").apply().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:E {k: 1, xs: [4, 5]}), (:E {k: 2, xs: [6], end: datetime('2020-01-01')})")
        .await?;
    tx.commit().await?;
    Ok(db)
}

async fn rows(db: &Uni, query: &str) -> Result<Vec<Vec<Value>>> {
    let result = db.session().query(query).await?;
    let mut rows: Vec<Vec<Value>> = result.rows().iter().map(|r| r.values().to_vec()).collect();
    rows.sort_by_key(|r| format!("{r:?}"));
    Ok(rows)
}

async fn check(cases: &[(&str, &[&[i64]])]) -> Result<()> {
    let db = fixture().await?;
    let mut wrong = Vec::new();
    for (query, want) in cases {
        let want: Vec<Vec<Value>> = want
            .iter()
            .map(|r| r.iter().map(|i| Value::Int(*i)).collect())
            .collect();
        match rows(&db, query).await {
            Ok(got) if got == want => {}
            got => wrong.push(format!("{query}\n  got {got:?}, want {want:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Temporal functions are rewritten in every clause.
#[tokio::test]
async fn temporal_functions_work_in_every_clause() -> Result<()> {
    check(&[
        (
            "MATCH (e:E) WHERE uni.temporal.isOngoing(e, 'end') RETURN e.k",
            &[&[1]],
        ),
        (
            "MATCH (e:E) CALL uni.schema.labels() YIELD label \
             WHERE uni.temporal.isOngoing(e, 'end') RETURN DISTINCT e.k",
            &[&[1]],
        ),
        (
            "MATCH (e:E) CALL { WITH e MATCH (f:E) WHERE uni.temporal.isOngoing(f, 'end') \
             RETURN f.k AS fk } RETURN e.k, fk",
            &[&[1, 1], &[2, 1]],
        ),
    ])
    .await?;
    let db = fixture().await?;
    let tx = db.session().tx().await?;
    tx.execute("MATCH (e:E) FOREACH (i IN [1] | SET e.open = uni.temporal.isOngoing(e, 'end'))")
        .await?;
    tx.execute(
        "MATCH (e:E {k: 2}) MERGE (m:M {k: 1}) \
         ON CREATE SET m.open = uni.temporal.isOngoing(e, 'end')",
    )
    .await?;
    tx.commit().await?;
    let open = |b: bool| vec![Value::Bool(b)];
    assert_eq!(
        rows(&db, "MATCH (e:E) RETURN e.open ORDER BY e.k").await?,
        [open(false), open(true)]
    );
    assert_eq!(rows(&db, "MATCH (m:M) RETURN m.open").await?, [open(false)]);
    Ok(())
}

/// A variable read only inside a comprehension, quantifier or `reduce` is read.
#[tokio::test]
async fn variables_read_inside_a_comprehension_are_kept() -> Result<()> {
    check(&[
        (
            "MATCH (e:E) WITH e.k AS k WHERE any(x IN [1] WHERE x = e.k) RETURN k",
            &[&[1]],
        ),
        (
            "MATCH (e:E) WITH e.k AS k ORDER BY [x IN [0] | x - e.k][0] LIMIT 1 RETURN k",
            &[&[2]],
        ),
        (
            "MATCH (e:E) WITH e.k AS k WHERE reduce(s = 0, x IN [1] | s + x + e.k) = 3 RETURN k",
            &[&[2]],
        ),
        (
            "MATCH (a:E), (b:E) WHERE a.k = b.k AND all(x IN [1] WHERE x = a.k) RETURN b.k",
            &[&[1]],
        ),
        (
            "MATCH (a:E) MATCH (b:E {k: [x IN [1] | x + a.k][0]}) RETURN a.k, b.k",
            &[&[1, 2]],
        ),
    ])
    .await?;
    // And one that does not exist is refused by name.
    let db = fixture().await?;
    let err = rows(
        &db,
        "MATCH (e:E) WHERE any(x IN [1] WHERE x = nope.k) RETURN e.k",
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("'nope' not defined"), "{err}");
    Ok(())
}

/// A comprehension may stand anywhere an expression may.
#[tokio::test]
async fn a_comprehension_may_be_nested_in_any_expression() -> Result<()> {
    check(&[
        ("MATCH (e:E {k: 1}) RETURN [x IN e.xs | x + 1][0]", &[&[5]]),
        (
            "MATCH (e:E {k: 1}) RETURN size([x IN e.xs | x + 1][0..1])",
            &[&[1]],
        ),
        (
            "MATCH (e:E {k: 1}) RETURN CASE [x IN e.xs | x][0] WHEN 4 THEN 1 ELSE 0 END",
            &[&[1]],
        ),
        ("MATCH (e:E {k: 1}) RETURN head([x IN [e] | x]).k", &[&[1]]),
        (
            "MATCH (e:E) WHERE [x IN e.xs | x][0] = 6 RETURN e.k",
            &[&[2]],
        ),
    ])
    .await
}
