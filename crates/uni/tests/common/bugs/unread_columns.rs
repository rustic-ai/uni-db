//! Dropping unread columns never shows (#373).
//!
//! `planner::required` takes columns out of a plan where rows are about to be
//! multiplied. Each statement here has a construct that reads a column without
//! naming it where the operator stands, or reads all of them. It runs with the
//! pass on and off, a write over a graph of its own, and must return the same rows
//! and leave the same graph.
//!
//! `metamorphic::placement` does the same for generated queries.

// Rust guideline compliant

use uni_db::Uni;
use uni_query::query::planner::{set_unread_column_dropping, unread_column_drops};

async fn graph() -> anyhow::Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("P")
        .property_nullable("k", uni_db::DataType::Int64)
        .property_nullable("body", uni_db::DataType::String)
        .edge_type("KNOWS", &["P"], &["P"])
        .property_nullable("since", uni_db::DataType::Int64)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (a:P {k: 1, body: 'one'}), (b:P {k: 2, body: 'two'}), (c:P {k: 3, body: 'three'}),
                (d:Loose {k: 4, body: 'four'}),
                (a)-[:KNOWS {since: 10}]->(b), (b)-[:KNOWS {since: 20}]->(c),
                (a)-[:KNOWS {since: 30}]->(c), (c)-[:LIKES {since: 40}]->(d),
                (a)-[:LIKES {since: 50}]->(d)",
    )
    .await?;
    tx.commit().await?;
    db.flush().await?;
    let tx = db.session().tx().await?;
    tx.execute("MATCH (a:P {k: 1}) CREATE (a)-[:KNOWS {since: 60}]->(:P {k: 5, body: 'five'})")
        .await?;
    tx.commit().await?;
    Ok(db)
}

async fn rows(db: &Uni, query: &str) -> anyhow::Result<Vec<String>> {
    let result = db.session().query(query).await?;
    Ok(result
        .rows()
        .iter()
        .map(|row| {
            let values: Vec<String> = row.values().iter().map(|v| v.canonical_string()).collect();
            format!("{:?} {}", row.columns(), values.join(" | "))
        })
        .collect())
}

/// The rows of `statement` and the graph it leaves, sorted unless it sorts.
///
/// A write gets a graph of its own, a read runs on `shared`.
async fn outcome(
    shared: &Uni,
    statement: &str,
    dropping: bool,
) -> anyhow::Result<(Vec<String>, u64)> {
    let writes = ["CREATE", "MERGE", "SET ", "DELETE", "REMOVE"]
        .iter()
        .any(|word| statement.contains(word));
    let own = if writes { Some(graph().await?) } else { None };
    let db = own.as_ref().unwrap_or(shared);
    set_unread_column_dropping(dropping);
    let before = unread_column_drops();
    let mut out = if writes {
        let tx = db.session().tx().await?;
        let result = tx.query(statement).await;
        let rows = match result {
            Ok(result) => result
                .rows()
                .iter()
                .map(|row| {
                    let values: Vec<String> =
                        row.values().iter().map(|v| v.canonical_string()).collect();
                    values.join(" | ")
                })
                .collect(),
            Err(e) => vec![format!("error: {e}")],
        };
        tx.commit().await?;
        rows
    } else {
        rows(db, statement)
            .await
            .unwrap_or_else(|e| vec![format!("error: {e}")])
    };
    if !statement.contains("ORDER BY") {
        out.sort();
    }
    if writes {
        for query in [
            "MATCH (n) RETURN labels(n) AS l, properties(n) AS p",
            "MATCH (a)-[r]->(b) RETURN a.k AS a, type(r) AS t, properties(r) AS p, b.k AS b",
        ] {
            let mut left = rows(db, query).await?;
            left.sort();
            out.extend(left);
        }
    }
    let drops = unread_column_drops() - before;
    set_unread_column_dropping(true);
    Ok((out, drops))
}

const STATEMENTS: &[&str] = &[
    // Everything is read.
    "UNWIND [1, 2] AS p MATCH (n:P) RETURN *",
    "UNWIND [1, 2] AS p MATCH (n:P) WITH * WHERE n.k > 1 RETURN p, n.k AS k",
    "UNWIND [1, 1] AS p UNWIND [1, 2] AS i WITH DISTINCT p, i RETURN count(*) AS n",
    "UNWIND [1, 1, 2] AS p UNWIND [5, 6] AS i RETURN DISTINCT i",
    "UNWIND [1, 1, 2] AS p WITH DISTINCT p AS q UNWIND [5, 6] AS i RETURN i",
    // Counting rows whose every column is unread.
    "UNWIND [1, 2, 3] AS p UNWIND [5, 6] AS i RETURN count(*) AS n",
    "UNWIND [1, 2, 3] AS p MATCH (n:P) RETURN count(*) AS n",
    "UNWIND [1, 2, 3] AS p WITH p MATCH (n:P), (m:Loose) RETURN count(*) AS n",
    "UNWIND [1, 2, 3] AS p WITH p AS q, p AS r UNWIND [5, 6] AS i RETURN i",
    // Order and limits.
    "UNWIND [3, 1, 2] AS p UNWIND [5, 6] AS i RETURN i ORDER BY p, i",
    "UNWIND [3, 1, 2] AS p WITH p ORDER BY p DESC LIMIT 2 UNWIND [5, 6] AS i RETURN i ORDER BY i",
    "UNWIND [3, 1, 2] AS p UNWIND [5, 6] AS i WITH p, i ORDER BY p SKIP 1 RETURN i ORDER BY i",
    // Names that end and are bound again.
    "UNWIND [1, 2] AS p UNWIND [p, p * 10] AS p2 WITH p2 AS p UNWIND [7, 8] AS i RETURN p, i",
    "MATCH (n:P) WITH n.k AS n UNWIND [1, 2] AS i RETURN n, i",
    "UNWIND [[1, 2], [3]] AS xs UNWIND xs AS xs2 UNWIND xs AS x RETURN xs2, x",
    // Entities: whole, by property, by id, by label.
    "MATCH (n:P) UNWIND [1, 2] AS i RETURN n, i",
    "MATCH (n:P) WHERE size(n.body) > 3 UNWIND [1, 2] AS i RETURN n.k AS k, i",
    "MATCH (n:P) WHERE size(n.body) > 3 MATCH (n)-->(m) RETURN n.k AS k, m.body AS b",
    "MATCH (n:P) WHERE size(n.body) > 3 MATCH (n)-->(m) RETURN properties(n) AS p, m.k AS k",
    "MATCH (n:P) WHERE size(n.body) > 3 UNWIND [1, 2] AS i RETURN labels(n) AS l, i",
    "MATCH (n) WHERE size(n.body) > 3 MATCH (n)-->(m) RETURN n.k AS k, m.k AS m",
    // Relationships carry their ends, and look for them.
    "MATCH (a:P)-[r:KNOWS]->(b) UNWIND [1, 2] AS i RETURN r, i",
    "MATCH (a:P)-[r]->(b) UNWIND [1, 2] AS i RETURN startNode(r).k AS s, endNode(r).k AS e, i",
    "MATCH (a:P)-[r]->(b) WITH r UNWIND [1, 2] AS i RETURN startNode(r).body AS s, i",
    "MATCH (a:P)-[r]-(b) MATCH (c:Loose) RETURN r, c.k AS k",
    "MATCH (a:P)-[r1]->(b)-[r2]->(c) RETURN a.k AS a, c.k AS c",
    "MATCH (a:P)-[]-(b)-[]-(c) RETURN count(*) AS n",
    // Paths.
    "MATCH p = (a:P)-[:KNOWS]->(b) UNWIND [1, 2] AS i RETURN length(p) AS l, nodes(p) AS ns, i",
    "MATCH p = (a:P)-[:KNOWS*1..2]->(b) RETURN [n IN nodes(p) | n.body] AS bodies",
    "UNWIND [1, 2] AS u MATCH (a:P {k: 1}), (b:P {k: 3}) MATCH p = shortestPath((a)-[:KNOWS*..3]->(b)) RETURN length(p) AS l",
    // Optional clauses decide per entering row.
    "UNWIND [1, 1, 2] AS p OPTIONAL MATCH (n:P) WHERE n.k > 100 RETURN n.k AS k",
    "UNWIND [1, 2] AS p MATCH (a:P) OPTIONAL MATCH (a)-[:LIKES]->(b) RETURN a.k AS a, b.k AS b",
    "UNWIND [1, 1] AS p MATCH (a:P) OPTIONAL MATCH (a)-[r:KNOWS]->(b) WHERE b.k > 2 RETURN a.k AS a, b.k AS b",
    "UNWIND [1, 2] AS p OPTIONAL MATCH (a:P)-[:LIKES]->(b), (c:Loose) WHERE c.k = b.k + p RETURN a.k AS a, c.k AS c",
    "MATCH (a:P) WHERE size(a.body) > 2 OPTIONAL MATCH (a)-->(b)-->(c) WHERE c.k > a.k RETURN a.k AS a, c.k AS c",
    // Subqueries read the row by name.
    "UNWIND [1, 2] AS p MATCH (n:P) RETURN n.k AS k, EXISTS { MATCH (n)-->(m) WHERE m.k > p } AS e",
    "UNWIND [1, 2] AS p MATCH (n:P) WHERE EXISTS { MATCH (n)-->(m) WHERE m.k > p } RETURN n.k AS k",
    "UNWIND [1, 2] AS p MATCH (n:P) RETURN COUNT { MATCH (n)-->(m) WHERE m.k > p } AS c",
    "UNWIND [1, 2] AS p MATCH (n:P) RETURN COLLECT { MATCH (n)-->(m) WHERE m.k > p RETURN m.k } AS c",
    "UNWIND [1, 2] AS p MATCH (n:P) RETURN [(n)-->(m) WHERE m.k > p | m.k + p] AS c",
    "UNWIND [1, 2] AS p UNWIND [3, 4] AS q RETURN [x IN [1, 2] WHERE EXISTS { MATCH (m:P) WHERE m.k = x + p } | x] AS c",
    "UNWIND [1, 2] AS p CALL { WITH p MATCH (n:P) WHERE n.k > p RETURN n.k AS k } RETURN k",
    "UNWIND [1, 2] AS p CALL { WITH p MATCH (n:P) WHERE n.k > p RETURN n.k AS k } RETURN p, k",
    "UNWIND [1, 2] AS p CALL { MATCH (n:P) RETURN count(n) AS k } RETURN k",
    "UNWIND [1, 2] AS p CALL { WITH p RETURN p * 2 AS q UNION ALL WITH p RETURN p * 3 AS q } RETURN q",
    "MATCH (n:P) CALL { WITH n MATCH (n)-->(m) RETURN m.k AS k } RETURN n.body AS b, k",
    "UNWIND [1, 2] AS p CALL uni.schema.labels() YIELD label RETURN label",
    "UNWIND [1, 2] AS p CALL uni.schema.labels() YIELD label WITH p, label WHERE p = 1 RETURN p, label",
    // Branches are matched by position.
    "UNWIND [1, 2] AS p UNWIND [3, 4] AS i RETURN i AS x UNION ALL MATCH (n:P) WITH n, n.k AS x RETURN x",
    "UNWIND [1, 2] AS p UNWIND [3, 4] AS i RETURN i AS x, p AS y UNION UNWIND [3] AS x UNWIND [1] AS y RETURN x, y",
    // Aggregation.
    "UNWIND [1, 2] AS p UNWIND [3, 4] AS i RETURN p, sum(i) AS s",
    "MATCH (n:P) UNWIND [1, 2] AS i WITH n, count(i) AS c RETURN n.k AS k, c",
    "MATCH (n:P)-->(m) WITH n, collect(m.k) AS ks UNWIND ks AS k RETURN n.k AS n, k, size(ks) AS s",
    "MATCH (n:P)-->(m) WITH collect(n) AS ns, collect(m) AS ms UNWIND ns AS x RETURN x.k AS k, size(ms) AS s",
    // Row-by-row evaluation of a list's elements.
    "UNWIND [1, 2] AS p UNWIND [[1, 2], [3]] AS xs RETURN [x IN xs | x + p] AS r, any(x IN xs WHERE x > p) AS a, reduce(s = p, x IN xs | s + x * p) AS t",
    "MATCH (n:P) RETURN CASE WHEN n.k > 1 THEN [x IN [1, 2] | [y IN [x] | y + n.k]] ELSE [] END AS r",
    // Writes.
    "UNWIND [1, 2] AS p UNWIND [3, 4] AS i CREATE (x:New {i: i})",
    "UNWIND [1, 2] AS p UNWIND [3, 4] AS i CREATE (x:New {i: i, p: p}) RETURN x.i AS i",
    "UNWIND [1, 2] AS p MATCH (n:P) SET n.k = n.k + 1",
    "UNWIND [1, 2] AS p MATCH (n:P) SET n.k = n.k + p RETURN n.k AS k",
    "MATCH (n:P) WHERE size(n.body) > 3 UNWIND [1, 2] AS i SET n.copy = n.body RETURN n.copy AS c",
    "UNWIND [1, 2] AS p MATCH (a:P {k: 1}), (b:P {k: 3}) MERGE (a)-[r:NEW {p: p}]->(b) ON CREATE SET r.b = b.body",
    "UNWIND [1, 1, 2] AS p MERGE (x:New {p: p}) ON CREATE SET x.n = 1 ON MATCH SET x.n = x.n + 1",
    "UNWIND [1, 2] AS p MATCH (a:P)-[r:KNOWS]->(b) DELETE r",
    "UNWIND [1, 2] AS p MATCH (a:P) DETACH DELETE a",
    "UNWIND [1, 2] AS p MATCH (a:P) REMOVE a.body RETURN a.body AS b",
    "UNWIND [1, 2] AS p MATCH (a:P) FOREACH (x IN [p, 9] | CREATE (:New {k: a.k, x: x}))",
    "UNWIND [1, 2] AS p MATCH (a:P) CALL { WITH a SET a.k = a.k + 1 } RETURN a.k AS k",
    "UNWIND [1, 2] AS p MATCH (a:P) CALL { WITH a, p CREATE (n:New {k: a.k * p}) RETURN n } RETURN n.k AS k",
    "UNWIND [1, 1] AS p CREATE (x:New {p: p}) WITH x UNWIND [1, 2] AS i SET x.i = i RETURN x.i AS i",
];

#[tokio::test]
async fn dropping_unread_columns_changes_no_result() -> anyhow::Result<()> {
    let mut failures = Vec::new();
    let mut narrowed = 0;
    let shared = graph().await?;
    for statement in STATEMENTS {
        let (with, drops) = outcome(&shared, statement, true).await?;
        let (without, none) = outcome(&shared, statement, false).await?;
        assert_eq!(none, 0, "switched off, the pass still ran: {statement}");
        narrowed += usize::from(drops > 0);
        if with != without {
            failures.push(format!(
                "{statement}\n  dropped {with:?}\n  kept    {without:?}"
            ));
        }
        if with.iter().any(|row| row.starts_with("error")) {
            failures.push(format!("{statement}\n  {with:?}"));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
    assert!(
        narrowed * 3 >= STATEMENTS.len(),
        "only {narrowed} of {} statements had a column dropped",
        STATEMENTS.len()
    );
    Ok(())
}

/// Rows that differ only in what nothing reads are still different rows: each
/// gets its own `rand()`.
#[tokio::test]
async fn a_subquery_with_rand_runs_once_per_row() -> anyhow::Result<()> {
    let db = graph().await?;
    for query in [
        "UNWIND range(1, 20) AS p CALL { RETURN rand() AS r } RETURN count(DISTINCT r) AS n",
        "UNWIND [1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1] AS p CALL { WITH p RETURN rand() + p AS r } RETURN count(DISTINCT r) AS n",
    ] {
        let result = db.session().query(query).await?;
        assert_eq!(result.rows()[0].get::<i64>("n")?, 20, "{query}");
    }
    Ok(())
}

/// Locy tells two derivations apart by columns no yield names.
#[tokio::test]
async fn locy_rule_bodies_keep_their_rows_apart() -> anyhow::Result<()> {
    let program = "CREATE RULE reach AS MATCH (a:P)-[r:KNOWS]->(b) FOLD n = COUNT(*), s = SUM(r.since) YIELD KEY a, n, s
                   CREATE RULE pairs AS MATCH (a:P), (b:P) WHERE a.k < b.k FOLD n = COUNT(*) YIELD KEY a, n";
    let mut answers = Vec::new();
    for dropping in [true, false] {
        set_unread_column_dropping(dropping);
        let db = graph().await?;
        let result = db.session().locy(program).await?;
        let mut facts: Vec<String> = Vec::new();
        for (rule, rows) in result.derived_rules().await? {
            for row in rows {
                let mut fields: Vec<String> = row
                    .iter()
                    .map(|(name, value)| match value.entity_property("k") {
                        uni_db::Value::Null => format!("{name}={}", value.canonical_string()),
                        k => format!("{name}={}", k.canonical_string()),
                    })
                    .collect();
                fields.sort();
                facts.push(format!("{rule} {}", fields.join(" ")));
            }
        }
        facts.sort();
        answers.push(facts);
    }
    set_unread_column_dropping(true);
    assert!(!answers[0].is_empty());
    assert_eq!(answers[0], answers[1]);
    Ok(())
}
