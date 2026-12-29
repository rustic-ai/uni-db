// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `n.m.x` is the key `x` of the map `n.m`, never the property `x` of `n`.
//!
//! In a grouping key, the argument of an aggregate and an `ORDER BY`, the
//! middle name was dropped: `sum(n.m.x)` summed `n.x`, `sum(n.d.year)` summed
//! `n.year`, and without a use of `n.x` beside it the query failed with "No
//! field named". `e.k` and `e['k']` are the same access of a map (TCK Map1 and
//! Map2), which gives the law checked last.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(nested_property_access)'

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, Value};

/// Three nodes whose own `x` and `year` differ from those of `m` and `d`.
async fn database(flushed: bool) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("J")
        .property("k", DataType::Int64)
        .property_nullable("x", DataType::Int64)
        .property_nullable("year", DataType::Int64)
        .property_nullable("m", DataType::CypherValue)
        .property_nullable("d", DataType::Date)
        .label("Deep")
        .property_nullable("year", DataType::Int64)
        .property_nullable("m", DataType::CypherValue)
        .edge_type("E", &["J"], &["J"])
        .property_nullable("x", DataType::Int64)
        .apply()
        .await?;
    let session = db.session();
    session
        .run(
            "CREATE (a:J {k: 1, x: 50, year: 3, m: {x: 2}, d: date('2020-01-01')}), \
             (b:J {k: 2, x: 40, year: 4, m: {x: 1}, d: date('2019-01-01')}), \
             (:J {k: 3, x: 40, year: 4, m: {x: 2}, d: date('2019-01-01')}), \
             (a)-[:E {x: 7}]->(b), \
             (:Deep {year: 1, m: {year: 5, a: {year: 6}}})",
        )
        .await?;
    if flushed {
        db.flush().await?;
    }
    Ok(db)
}

async fn rows(db: &Uni, query: &str) -> Result<Vec<Vec<Value>>> {
    let result = db.session().query(query).await?;
    Ok(result.rows().iter().map(|r| r.values().to_vec()).collect())
}

fn ints(rows: &[&[i64]]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|r| r.iter().copied().map(Value::Int).collect())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nested_access_reads_the_map() -> Result<()> {
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        let db = database(flushed).await?;
        for (query, want) in [
            // 2 + 1 + 2 beside the node's own 50, 40, 40.
            (
                "MATCH (n:J) RETURN sum(n.m.x) AS s, max(n.x) AS t",
                ints(&[&[5, 50]]),
            ),
            ("MATCH (n:J) RETURN sum(n.m.x) AS s", ints(&[&[5]])),
            // 2020 + 2019 + 2019.
            (
                "MATCH (n:J) RETURN sum(n.d.year) AS s, max(n.year) AS t",
                ints(&[&[6058, 4]]),
            ),
            ("MATCH (n:J) RETURN sum(n.d.year) AS s", ints(&[&[6058]])),
            (
                "MATCH (n:J) RETURN n.x AS x, avg(n.m.x) AS a ORDER BY x",
                vec![
                    vec![Value::Int(40), Value::Float(1.5)],
                    vec![Value::Int(50), Value::Float(2.0)],
                ],
            ),
            (
                "MATCH (n:J) RETURN n.x AS x, n.m.x AS y, count(*) AS c ORDER BY x, y",
                ints(&[&[40, 1, 1], &[40, 2, 1], &[50, 2, 1]]),
            ),
            (
                "MATCH (n:J) RETURN n.m.x AS y, count(*) AS c ORDER BY y",
                ints(&[&[1, 1], &[2, 2]]),
            ),
            (
                "MATCH (n:J) RETURN n.x AS x, n.k AS k ORDER BY n.m.x, n.k",
                ints(&[&[40, 2], &[50, 1], &[40, 3]]),
            ),
            (
                "MATCH (n:J) RETURN n.k AS k ORDER BY n.m.x, n.k",
                ints(&[&[2], &[1], &[3]]),
            ),
            (
                "MATCH (n:J) RETURN n.year AS y, n.k AS k ORDER BY n.d.year, n.k",
                ints(&[&[4, 2], &[4, 3], &[3, 1]]),
            ),
            (
                "MATCH (n:J) RETURN sum(CASE WHEN n.m.x = 2 THEN n.x ELSE 0 END) AS s",
                ints(&[&[90]]),
            ),
            ("MATCH (n:Deep) RETURN n.m.a.year AS y", ints(&[&[6]])),
            ("MATCH (n:Deep) RETURN sum(n.m.a.year) AS y", ints(&[&[6]])),
            (
                "MATCH (n:Deep) RETURN sum(n.m.year) AS y, max(n.year) AS t",
                ints(&[&[5, 1]]),
            ),
            (
                "WITH {year: 5, a: {year: 6}} AS m RETURN m.a.year AS y",
                ints(&[&[6]]),
            ),
            (
                "WITH {a: date('2020-01-01'), b: 1} AS m RETURN m.a.year AS y",
                ints(&[&[2020]]),
            ),
        ] {
            match rows(&db, query).await {
                Ok(got) if got == want => {}
                got => wrong.push(format!(
                    "flushed {flushed}: {query}: {got:?}, want {want:?}"
                )),
            }
        }

        // The projection keeps the key of the map, in whatever order the rows
        // are collected.
        let query = "MATCH (n:J) RETURN collect(n.m{.x}) AS l, max(n.x) AS t";
        let mut projected: Vec<Option<i64>> = match rows(&db, query).await?.as_slice() {
            [row] => match row.first() {
                Some(Value::List(maps)) => maps
                    .iter()
                    .map(|m| m.as_object()?.get("x")?.as_i64())
                    .collect(),
                other => anyhow::bail!("{query}: {other:?}"),
            },
            other => anyhow::bail!("{query}: {other:?}"),
        };
        projected.sort_unstable();
        if projected != [Some(1), Some(2), Some(2)] {
            wrong.push(format!("flushed {flushed}: {query}: {projected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

/// `e.k` answers as `e['k']`, wherever it stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dot_answers_as_the_key_in_brackets() -> Result<()> {
    // `@n` and `@o` stand for the access of the map of `n` and of `o`.
    let templates = [
        "MATCH (n:J) WITH n, n.x AS q RETURN sum(@n) AS r",
        "MATCH (n:J) RETURN n.x, @n AS r ORDER BY n.k",
        "MATCH (n:J) WHERE n.x > 1 AND @n = 2 RETURN n.k ORDER BY n.k",
        "MATCH (n:J), (o:J) WHERE @n = @o AND n.x > 0 AND o.x > 0 \
         RETURN n.k, o.k ORDER BY n.k, o.k",
        "MATCH (n:J) WHERE EXISTS { MATCH (o:J) WHERE @o = @n AND o.k <> n.k \
         AND o.x > 0 AND n.x > 0 } RETURN n.k ORDER BY n.k",
        "MATCH (n:J) RETURN n.k, COUNT { MATCH (o:J) WHERE @o = @n AND o.x > 0 AND n.x > 0 } AS c \
         ORDER BY n.k",
        "MATCH (n:J) UNWIND [@n] AS q RETURN n.x, q ORDER BY n.k",
        "MATCH (n:J) RETURN n.k, max(@n) OVER (PARTITION BY n.x) AS r ORDER BY n.k",
        "MATCH (n:J) RETURN n.k, sum(n.k) OVER (PARTITION BY @n ORDER BY n.x, n.k) AS r \
         ORDER BY n.k",
        "MATCH (n:J) RETURN n.x, n.k ORDER BY @n, n.k",
        "MATCH (n:J) WITH n ORDER BY @n, n.k, n.x RETURN n.k",
        "MATCH (n:J) WITH n, @n AS g, n.x AS x RETURN g, sum(x) AS s ORDER BY g",
        "MATCH (n:J) RETURN @n AS g, min(n.x) AS s ORDER BY g",
        "MATCH (n:J) RETURN n.x, CASE WHEN @n = 2 THEN 1 ELSE 0 END AS c ORDER BY n.k",
        "MATCH (n:J) RETURN sum(CASE WHEN @n = 2 THEN n.x ELSE 0 END) AS s",
        "MATCH (n:J) CALL { WITH n RETURN @n + n.x AS z } RETURN n.k, z ORDER BY n.k",
        "MATCH (n:J) OPTIONAL MATCH (n)-[e:E]->(o) WHERE @o = 1 AND o.x > 0 \
         RETURN n.k, o.k ORDER BY n.k",
        "MATCH (n:J)-[e:E]->(o) RETURN sum(@o) AS s, max(o.x) AS t, max(e.x) AS u",
        "MATCH (n:J) RETURN n.x, [q IN [1] | @n + q] AS l ORDER BY n.k",
        "MATCH (n:J) RETURN count(DISTINCT @n) AS c, max(n.x) AS t",
        "MATCH (n:J) RETURN n.x, toString(@n) AS t ORDER BY n.k",
        "MATCH (n:J) RETURN n.x IS NULL AS a, @n IS NULL AS b ORDER BY n.k",
        "MATCH (n:J) RETURN DISTINCT @n AS v ORDER BY v",
    ];
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        let db = database(flushed).await?;
        for template in templates {
            let form = |n: &str, o: &str| template.replace("@n", n).replace("@o", o);
            let bracket = rows(&db, &form("n.m['x']", "o.m['x']")).await?;
            assert!(!bracket.is_empty(), "{template}");
            match rows(&db, &form("n.m.x", "o.m.x")).await {
                Ok(dot) if dot == bracket => {}
                dot => wrong.push(format!(
                    "flushed {flushed}: {template}: {dot:?}, in brackets {bracket:?}"
                )),
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}
