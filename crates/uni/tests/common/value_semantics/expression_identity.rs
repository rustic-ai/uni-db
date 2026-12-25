// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Two expressions of one clause are one only if they are the same expression.
//!
//! The oracle is each expression alone: what a clause answers for `x` and `y`
//! together is what it answers for `x` and for `y`. The names of the columns
//! are the text as written, as in the TCK.

// Rust guideline compliant

use std::collections::BTreeMap;

use anyhow::{Context as _, Result, ensure};
use uni_db::{Session, Uni, Value};

use super::*;

/// Pairs of expressions over `n` that look alike and differ in value.
const PAIRS: &[(&str, &str)] = &[
    // Parentheses.
    ("(n.a + n.b) * n.c", "n.a + n.b * n.c"),
    ("n.a - (n.b - n.c)", "n.a - n.b - n.c"),
    ("-(n.a + n.b)", "-n.a + n.b"),
    ("NOT (n.a > 1 AND n.b > 1)", "(NOT n.a > 1) AND n.b > 1"),
    // The type of a literal.
    ("n.a / 2", "n.a / 2.0"),
    ("n.a + 1", "n.a + 1.0"),
    ("[n.a, 1]", "[n.a, '1']"),
    ("[n.a, null]", "[n.a, 'null']"),
    // Quoting.
    (r#"[n.s, 'a", "b']"#, "[n.s, 'a', 'b']"),
    ("[n.s, $p]", "[n.s, '$p']"),
    // The operator.
    ("n.a < n.b", "n.a <= n.b"),
    // The body of a comprehension.
    (
        "size([x IN n.l WHERE x > 1])",
        "size([x IN n.l WHERE x > 2])",
    ),
];

/// Pairs that need the graph.
const SUBQUERIES: &[(&str, &str)] = &[
    (
        "COUNT { MATCH (n)-[:E]->(m) }",
        "COUNT { MATCH (n)<-[:E]-(m) }",
    ),
    (
        "size(COLLECT { MATCH (n)-[:E]->(m) WHERE m.a > 2 RETURN m.i })",
        "size(COLLECT { MATCH (n)-[:E]->(m) WHERE m.a > 1 RETURN m.i })",
    ),
];

const ROWS: &str = "UNWIND [{i: 1, a: 1, b: 2, c: 3, s: 'x', l: [1, 2]}, \
                            {i: 2, a: 2, b: 1, c: 2, s: 'y', l: [3]}, \
                            {i: 3, a: 1, b: 2, c: 3, s: 'x', l: [1, 2]}, \
                            {i: 4, a: 5, b: 5, c: 3, s: 'x', l: []}] AS n";

/// A way to the rows, and the engine that evaluates the clause over them.
#[derive(Clone, Copy, Debug)]
enum Route {
    Graph,
    Maps,
    /// After a procedure that changes the schema, which the row executor runs.
    RowExecutor,
}

impl Route {
    fn query(self, clause: &str) -> String {
        match self {
            Route::Graph => format!("MATCH (n:T) {clause}"),
            Route::Maps => format!("{ROWS} {clause}"),
            Route::RowExecutor => {
                format!("CALL uni.schema.createLabel('Unused', {{}}) YIELD success {ROWS} {clause}")
            }
        }
    }

    /// The names of the columns and the rows of `clause`.
    async fn ask(self, session: &Session, clause: &str) -> Result<(Vec<String>, Vec<Vec<Value>>)> {
        run(session, &self.query(clause)).await
    }

    async fn rows(self, session: &Session, clause: &str) -> Result<Vec<Vec<Value>>> {
        Ok(self.ask(session, clause).await?.1)
    }

    /// The first column of `clause`.
    async fn first(self, session: &Session, clause: &str) -> Result<Vec<Value>> {
        let rows = self.rows(session, clause).await?;
        Ok(rows.into_iter().map(|mut row| row.remove(0)).collect())
    }
}

async fn run(session: &Session, query: &str) -> Result<(Vec<String>, Vec<Vec<Value>>)> {
    let tx = session.tx().await?;
    let result = tx
        .query_with(query)
        .param("p", Value::String("q".to_owned()))
        .fetch_all()
        .await
        .with_context(|| query.to_owned())?;
    let names = result.columns().to_vec();
    let rows = result.rows().iter().map(|r| r.values().to_vec()).collect();
    tx.rollback();
    Ok((names, rows))
}

async fn stored() -> Result<Uni> {
    let db = Uni::temporary().build().await?;
    commit(
        &db,
        &format!("{ROWS} CREATE (:T {{i: n.i, a: n.a, b: n.b, c: n.c, s: n.s, l: n.l}})"),
        &Params::new(),
    )
    .await?;
    commit(
        &db,
        "UNWIND [[1, 2], [1, 4], [3, 1]] AS e \
         MATCH (x:T {i: e[0]}), (y:T {i: e[1]}) CREATE (x)-[:E]->(y)",
        &Params::new(),
    )
    .await?;
    Ok(db)
}

/// Every pair with every way to its rows.
fn cases() -> Vec<(Route, &'static str, &'static str)> {
    let mut cases = Vec::new();
    for &(x, y) in PAIRS {
        for route in [Route::Graph, Route::Maps, Route::RowExecutor] {
            cases.extend([(route, x, y), (route, y, x)]);
        }
    }
    for &(x, y) in SUBQUERIES {
        cases.extend([(Route::Graph, x, y), (Route::Graph, y, x)]);
    }
    cases
}

/// The rows of a bag, in an order of their own.
fn bag(rows: &[Vec<Value>]) -> Vec<String> {
    let mut rows: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
    rows.sort();
    rows
}

/// Fails with every disagreement found.
fn none_wrong(wrong: &[String]) {
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_aggregates_are_each_their_own() -> Result<()> {
    let db = stored().await?;
    let session = db.session();
    let mut wrong = Vec::new();
    for (route, x, y) in cases() {
        for aggregate in ["min(<e>)", "max(<e>)", "count(DISTINCT <e>)"] {
            let (f, g) = (aggregate.replace("<e>", x), aggregate.replace("<e>", y));
            let want = vec![vec![
                route.first(&session, &format!("RETURN {f} AS v")).await?[0].clone(),
                route.first(&session, &format!("RETURN {g} AS v")).await?[0].clone(),
            ]];
            for clause in [
                format!("RETURN {f}, {g}"),
                format!("RETURN {f} AS p, {g} AS q ORDER BY {g}"),
                format!("WITH {f} AS p, {g} AS q RETURN p, q"),
                format!("WITH [{f}, {g}] AS both RETURN both[0] AS p, both[1] AS q"),
            ] {
                match route.ask(&session, &clause).await {
                    Ok((names, rows)) if rows == want => {
                        if clause.starts_with(&format!("RETURN {f}, ")) {
                            assert_eq!(names, [f.clone(), g.clone()], "{clause}");
                        }
                    }
                    got => wrong.push(format!("{route:?} {clause}: {got:?}, not {want:?}")),
                }
            }
        }
    }
    none_wrong(&wrong);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_keys_of_a_group_are_each_their_own() -> Result<()> {
    let db = stored().await?;
    let session = db.session();
    let mut wrong = Vec::new();
    for (route, x, y) in cases() {
        let xs = route
            .first(&session, &format!("RETURN {x} AS v, n.i AS i ORDER BY i"))
            .await?;
        let ys = route
            .first(&session, &format!("RETURN {y} AS v, n.i AS i ORDER BY i"))
            .await?;
        ensure!(xs != ys, "{x} and {y} have one answer: {xs:?}");
        let pairs: Vec<Vec<Value>> = xs.into_iter().zip(ys).map(|(p, q)| vec![p, q]).collect();
        let mut groups: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        for pair in &pairs {
            let row = groups
                .entry(format!("{pair:?}"))
                .or_insert_with(|| [pair.as_slice(), &[Value::Int(0)]].concat());
            if let Some(Value::Int(count)) = row.last_mut() {
                *count += 1;
            }
        }
        let grouped: Vec<Vec<Value>> = groups.into_values().collect();
        let distinct: Vec<Vec<Value>> = grouped.iter().map(|row| row[..2].to_vec()).collect();
        for (clause, want) in [
            (format!("RETURN {x}, {y}, count(*)"), &grouped),
            (
                format!("RETURN {x} AS p, {y} AS q, count(*) AS c ORDER BY {y}, {x}"),
                &grouped,
            ),
            (
                format!("WITH {x} AS p, {y} AS q, count(*) AS c RETURN p, q, c"),
                &grouped,
            ),
            (format!("RETURN DISTINCT {x}, {y}"), &distinct),
            (
                format!("WITH DISTINCT {x} AS p, {y} AS q RETURN p, q"),
                &distinct,
            ),
            (format!("RETURN {x}, {y}"), &pairs),
        ] {
            match route.ask(&session, &clause).await {
                Ok((names, rows)) if bag(&rows) == bag(want) => {
                    if !clause.contains(" AS ") {
                        assert_eq!(names[..2], [x.to_owned(), y.to_owned()], "{clause}");
                    }
                }
                got => wrong.push(format!("{route:?} {clause}: {got:?}, not {want:?}")),
            }
        }
    }
    none_wrong(&wrong);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_windows_are_each_their_own() -> Result<()> {
    let db = stored().await?;
    let session = db.session();
    let mut wrong = Vec::new();
    for (route, x, y) in cases() {
        for window in [
            "max(<e>) OVER (PARTITION BY n.i)",
            "count(*) OVER (PARTITION BY <e>)",
            "row_number() OVER (ORDER BY <e>, n.i)",
        ] {
            let (f, g) = (window.replace("<e>", x), window.replace("<e>", y));
            let mut want = Vec::new();
            for w in [&f, &g] {
                let alone = format!("RETURN {w} AS v, n.i AS i ORDER BY i");
                want.push(route.first(&session, &alone).await?);
            }
            for clause in [
                format!("RETURN {f} AS p, {g} AS q, n.i AS i ORDER BY i"),
                format!("WITH {f} AS p, {g} AS q, n.i AS i RETURN p, q ORDER BY i"),
            ] {
                match route.rows(&session, &clause).await {
                    Ok(rows)
                        if (0..2).all(|at| rows.iter().map(|r| &r[at]).eq(want[at].iter())) => {}
                    got => wrong.push(format!("{route:?} {clause}: {got:?}, not {want:?}")),
                }
            }
        }
    }
    none_wrong(&wrong);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sort_key_is_not_the_item_it_looks_like() -> Result<()> {
    let db = stored().await?;
    let session = db.session();
    let mut wrong = Vec::new();
    for (route, x, y) in cases() {
        for order in ["", " DESC"] {
            let alone = format!("RETURN n.i AS i ORDER BY {y}{order}, i");
            let want = route.first(&session, &alone).await?;
            for clause in [
                format!("RETURN n.i AS i, {x} AS p ORDER BY {y}{order}, i"),
                format!("RETURN n.i AS i, {x} AS p, {y} AS q ORDER BY {y}{order}, i"),
                format!("RETURN n.i AS i, {x}, {y}, count(*) ORDER BY {y}{order}, i"),
                format!("RETURN DISTINCT n.i AS i, {x}, {y} ORDER BY {y}{order}, i"),
                format!("WITH n, n.i AS i, {x} AS p ORDER BY {y}{order}, i RETURN i, p"),
            ] {
                match route.first(&session, &clause).await {
                    Ok(got) if got == want => {}
                    got => wrong.push(format!("{route:?} {clause}: {got:?}, not {want:?}")),
                }
            }
        }
    }
    none_wrong(&wrong);
    Ok(())
}

/// Spaces and the case of a function name make no other expression.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_spellings_are_one_expression() -> Result<()> {
    let db = stored().await?;
    let session = db.session();
    let ints = |rows: &[&[i64]]| -> Vec<Vec<Value>> {
        rows.iter()
            .map(|row| row.iter().copied().map(Value::Int).collect())
            .collect()
    };
    for route in [Route::Graph, Route::Maps, Route::RowExecutor] {
        for (clause, want) in [
            (
                "RETURN n.a + 1, count(*) ORDER BY n.a+1",
                ints(&[&[2, 2], &[3, 1], &[6, 1]]),
            ),
            (
                "RETURN n.a + 1, n.a+1, count(*) ORDER BY n . a  +  1 DESC",
                ints(&[&[6, 6, 1], &[3, 3, 1], &[2, 2, 2]]),
            ),
            // The key inside a larger sort key.
            (
                "RETURN n.a + 1, count(*) ORDER BY (n.a+1) * -1",
                ints(&[&[6, 1], &[3, 1], &[2, 2]]),
            ),
            (
                "RETURN DISTINCT n.a + 1 ORDER BY n.a+1",
                ints(&[&[2], &[3], &[6]]),
            ),
            (
                "RETURN abs(n.a), COUNT(*) ORDER BY count( * ) DESC, ABS( n.a )",
                ints(&[&[1, 2], &[2, 1], &[5, 1]]),
            ),
            (
                "WITH abs(n.a) AS p, sum(n.b) AS q ORDER BY SUM( n.b ) DESC RETURN p, q",
                ints(&[&[5, 5], &[1, 4], &[2, 1]]),
            ),
        ] {
            assert_eq!(
                route.rows(&session, clause).await?,
                want,
                "{route:?} {clause}"
            );
        }
        // The names are the text as written, whichever spelling computes them.
        let (names, _) = route
            .ask(&session, "RETURN n.a + 1, n.a+1, COUNT(*), count( * )")
            .await?;
        assert_eq!(names, ["n.a + 1", "n.a+1", "COUNT(*)", "count( * )"]);
    }
    Ok(())
}

/// A variable can be called like an expression.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_is_not_the_expression_it_spells() -> Result<()> {
    let db = stored().await?;
    let session = db.session();
    for route in [Route::Graph, Route::Maps, Route::RowExecutor] {
        for (clause, want) in [
            (
                "WITH n, 10 AS `count(*)` RETURN `count(*)` AS p, count(*) AS q",
                vec![[10, 4]],
            ),
            (
                "WITH n.i AS i, n.i * 10 AS `i + 1` RETURN i + 1 AS p, `i + 1` AS q ORDER BY p",
                vec![[2, 10], [3, 20], [4, 30], [5, 40]],
            ),
            (
                "WITH n.i AS i, n.i * 10 AS `i + 1` RETURN sum(i + 1) AS p, sum(`i + 1`) AS q",
                vec![[14, 100]],
            ),
            (
                "WITH n.i AS i, n.i * 10 AS `i + 1` \
                 WITH i + 1 AS p, `i + 1` AS q, count(*) AS c RETURN p, q ORDER BY q",
                vec![[2, 10], [3, 20], [4, 30], [5, 40]],
            ),
            (
                "WITH n.i AS i, 7 AS `max(i)` \
                 RETURN max(i) OVER () AS p, max(`max(i)`) OVER () AS q LIMIT 1",
                vec![[4, 7]],
            ),
        ] {
            let want: Vec<Vec<Value>> = want
                .into_iter()
                .map(|row| row.map(Value::Int).to_vec())
                .collect();
            assert_eq!(
                route.rows(&session, clause).await?,
                want,
                "{route:?} {clause}"
            );
        }
    }
    Ok(())
}

/// The endpoints of a relationship are resolved after the columns are named.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rewritten_call_is_still_found() -> Result<()> {
    let db = stored().await?;
    let session = db.session();
    let edges = "MATCH (a:T)-[r:E]->(b:T)";
    for (clause, want) in [
        (
            "WITH startNode(r).i AS i, count(endNode(r).i) AS c RETURN i, c ORDER BY i",
            [[1, 2], [3, 1]],
        ),
        (
            "WITH startNode(r).i AS i, sum(count(endNode(r).i)) OVER () AS s \
             RETURN i, s ORDER BY i",
            [[1, 3], [3, 3]],
        ),
        (
            "RETURN startNode(r).i AS i, max(endNode(r).i) AS m ORDER BY max(endNode(r).i) DESC",
            [[1, 4], [3, 1]],
        ),
    ] {
        let want: Vec<Vec<Value>> = want
            .into_iter()
            .map(|row| row.map(Value::Int).to_vec())
            .collect();
        let query = format!("{edges} {clause}");
        assert_eq!(run(&session, &query).await?.1, want, "{query}");
    }
    let nested = "UNWIND [{m: {a: 1}}, {m: {a: 1}}] AS n RETURN n.m.a, count(*)";
    assert_eq!(
        run(&session, nested).await?.1,
        [[Value::Int(1), Value::Int(2)]]
    );
    Ok(())
}
