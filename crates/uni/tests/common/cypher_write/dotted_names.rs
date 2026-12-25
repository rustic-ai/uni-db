// Rust guideline compliant
//! A name written in backticks may hold a dot: `` `d.e` `` is one variable,
//! not the property `e` of `d`.
//!
//! The engine names the columns of a variable `{name}._vid`, `{name}.k` and
//! so on, and reads such a column back into its variable. Taking the first dot
//! for the end of the name lost the variable: a relationship matched again was
//! then a free one in a subquery and matched every relationship, a hidden one
//! included. Each statement here must mean the same under a plain name and
//! under a dotted one.

use uni_db::{DataType, Uni};

/// Statements over the variable `x`, and what is read afterwards.
const STATEMENTS: &[&str] = &[
    // Read again, then used in a subquery.
    "MATCH (s:D)<-[x:L]-(:D) MATCH (r:D)-[x]-(:D) RETURN COUNT { ()-[x]->() } AS o",
    "MATCH (s:D)<-[x:L]-(:D) MATCH (r:D)-[x]-(:D) RETURN EXISTS { MATCH (r)-[x]-(r) } AS o",
    "MATCH (s:D)<-[x:L]-(:D) MATCH (r:D)-[x]-(:D) RETURN COLLECT { MATCH ()-[x]->(t) RETURN t.n } AS o",
    "MATCH (s:D)<-[x:L]-(:D) MATCH (r:D)-[x]-(:D) RETURN [()-[x]->(t) | t.n] AS o",
    "MATCH (s:D)<-[x:L]-(:D) MATCH (r:D)-[x]-(:D) CALL { WITH x MATCH ()-[x]->(t) RETURN t.n AS o } RETURN o",
    "MATCH (s:D)-[:L]->(x:D) MATCH (r:D)-[:L]->(x) RETURN COUNT { ()-[:L]->(x) } AS o",
    "MATCH (s:D)-[:L]->(x:D) MATCH (r:D)-[:L]->(x) RETURN COLLECT { MATCH (x)-->(t) RETURN t.n } AS o",
    // Read whole and in parts.
    "MATCH (x:D) RETURN x.n AS o",
    "MATCH (x:D) RETURN x AS o",
    "MATCH ()-[x:L]->() RETURN x AS o",
    "MATCH (x:D) RETURN properties(x) AS o, keys(x) AS k, labels(x) AS l",
    "MATCH ()-[x:L]->() RETURN type(x) AS o, startNode(x).n AS s, endNode(x).n AS e, x.n AS n",
    "MATCH (x:D) WHERE x.n > 1 RETURN x['n'] AS o ORDER BY x.n DESC LIMIT 1",
    "MATCH (x:D) WITH x ORDER BY x.n LIMIT 2 MATCH (x)-[:L]->(y) RETURN x.n AS o, y.n AS p",
    "MATCH (x:D) WITH x, x.n AS m WHERE m > 1 RETURN x.n AS o, m",
    "MATCH (x:D) RETURN collect(x.n) AS o",
    "MATCH (x:D) RETURN count(DISTINCT x) AS o, sum(x.n) AS s",
    "MATCH (x:D) RETURN x.n AS o, row_number() OVER (ORDER BY x.n) AS w",
    "MATCH (x:D) RETURN x{.n, .t} AS o",
    "MATCH (s:D) OPTIONAL MATCH (s)-[x:L {n: 2}]->(t) RETURN s.n AS o, x.n AS p, x IS NULL AS q",
    "MATCH (s:D) OPTIONAL MATCH (s)-[:L]->(x:D {n: 2}) OPTIONAL MATCH (x)-[:L]->(t) RETURN s.n AS o, x.n AS p, t.n AS q",
    "MATCH x = (a:D)-[:L]->(b:D) RETURN length(x) AS o, [m IN nodes(x) | m.n] AS p",
    "MATCH (a:D {n: 1})-[x:L*1..2]->(b) RETURN size(x) AS o, b.n AS p",
    "MATCH (a:D)-[p:L]->()-[q:L]->(b) WITH [p, q] AS x, a MATCH (a)-[x*]->(c) RETURN c.n AS o",
    "UNWIND [1, 2] AS x RETURN x + 1 AS o",
    "UNWIND [{k: 1}] AS x RETURN x.k AS o, x AS m",
    "WITH {k: 7, _vid: 1} AS x RETURN x.k AS o, COUNT { MATCH (y:D) WHERE y.n = x.k } AS c",
    "WITH date('2024-03-04') AS x RETURN x.year AS o",
    "RETURN [x IN [1, 2, 3] WHERE x > 1 | x * 2] AS o",
    "RETURN reduce(x = 0, y IN [1, 2] | x + y) AS o, all(x IN [1] WHERE x = 1) AS a",
    "MATCH ()-[x:L]->() WITH x RETURN startNode(x).n AS o, endNode(x).n AS e",
    "MATCH ()-[x:L]->() WITH x AS y RETURN startNode(y).n AS o, y.n AS e",
    "MATCH (y:D) WITH y AS x MATCH (x)-[:L]->(z) RETURN x.n AS o, z.n AS e",
    "MATCH (x:D) WITH x, count(*) AS c RETURN x AS o, c",
    "MATCH (x:D) WITH x, count(*) AS c RETURN x.t AS o, c",
    "MATCH (x:D)-[r:L]->(y:D) WITH DISTINCT x OPTIONAL MATCH (x)-[:L]->(z {n: 2}) RETURN x.n AS o, z.n AS p",
    "MATCH (x:D) WITH collect(x) AS xs UNWIND xs AS x OPTIONAL MATCH (x)-[:L]->(z {n: 2}) RETURN x.n AS o, z.n AS p",
    "UNWIND [1, 2] AS y WITH y, [y] AS x UNWIND x AS z RETURN z AS o",
    // Written.
    "MATCH (x:D {n: 1}) SET x.t = 'set' RETURN x.t AS o",
    "MATCH (x:D {n: 1}) SET x += {t: 'set', m: 4} RETURN x.t AS o, x.m AS m",
    "MATCH (x:D {n: 1}) SET x = {n: 1} RETURN x.t AS o",
    "MATCH (x:D {n: 1}) REMOVE x.t RETURN x.t AS o, x.n AS n",
    "MATCH ()-[x:L {n: 1}]->() SET x.n = 9 RETURN x.n AS o, type(x) AS t",
    "MATCH ()-[x:L {n: 1}]->() DELETE x",
    "MATCH (x:D {n: 1}) DETACH DELETE x",
    "CREATE (x:D {n: 5}) RETURN x.n AS o, labels(x) AS l",
    "CREATE (x:D {n: 5})-[y:L {n: 6}]->(z:D {n: 7}) RETURN x.n AS o, y.n AS p",
    "MATCH (a:D {n: 1}), (b:D {n: 3}) CREATE (a)-[x:L {n: 6}]->(b) RETURN x.n AS o, startNode(x).n AS s",
    "MATCH (x:D {n: 1}) CREATE (x)-[:L {n: 6}]->(:D {n: 7}) RETURN x.n AS o",
    "MERGE (x:D {n: 5}) ON CREATE SET x.t = 'new' RETURN x.t AS o",
    "MERGE (x:D {n: 1}) ON MATCH SET x.t = 'old' RETURN x.t AS o",
    "MATCH (x:D {n: 1}) MERGE (x)-[y:L]->(z:D {n: 2}) ON MATCH SET y.n = 8 RETURN y.n AS o, x.n AS p",
    "MATCH (a:D {n: 1}), (b:D {n: 2}) MERGE (a)-[x:L]->(b) ON MATCH SET x.n = 8 RETURN x.n AS o",
    "MATCH (a:D {n: 1}), (b:D {n: 2}) MERGE (b)-[x:L]->(a) ON CREATE SET x.n = 8 RETURN x.n AS o",
    "MATCH (x:D) CALL { WITH x SET x.t = 'in' } RETURN x.t AS o",
    "MATCH (x:D) CALL { WITH x SET x.t = 'in' RETURN x.n AS m } RETURN x.t AS o, m",
    "MATCH ()-[x:L]->() CALL { WITH x SET x.n = x.n + 10 } RETURN x.n AS o",
    "MATCH (x:D) CALL { WITH x MATCH (x)-[:L]->(y) RETURN y.n AS m } RETURN x.n AS o, m",
    "MATCH (a:D {n: 1}) FOREACH (x IN [21, 22] | CREATE (:D {n: x}))",
    "MATCH (x:D) WITH collect(x) AS xs FOREACH (x IN xs | SET x.t = 'each')",
];

/// Reads the whole graph, to see what a statement left.
const STATE: &[&str] = &[
    "MATCH (v:D) RETURN v.n, v.t, v.m",
    "MATCH (a)-[e]->(b) RETURN a.n, type(e), e.n, b.n",
];

/// `statement` with every use of the variable `x` renamed to `name`.
fn renamed(statement: &str, name: &str) -> String {
    let bytes = statement.as_bytes();
    let word = |i: usize| {
        bytes
            .get(i)
            .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
    };
    let mut out = String::new();
    for (i, c) in statement.char_indices() {
        if c == 'x' && !(i > 0 && word(i - 1)) && !word(i + 1) {
            out.push_str(name);
        } else {
            out.push(c);
        }
    }
    out
}

/// Runs `statement` on a graph of its own; the rows and what it left, or the
/// error. Element ids are the same on every such graph.
async fn outcome(statement: &str, declared: bool, flushed: bool) -> anyhow::Result<String> {
    let db = Uni::temporary().build().await?;
    if declared {
        db.schema()
            .label("D")
            .property_nullable("n", DataType::Int64)
            .property_nullable("t", DataType::String)
            .property_nullable("m", DataType::Int64)
            .edge_type("L", &["D"], &["D"])
            .property_nullable("n", DataType::Int64)
            .apply()
            .await?;
    }
    db.session()
        .run(
            "CREATE (a:D {n: 1, t: 'a'}), (b:D {n: 2, t: 'b'}), (c:D {n: 3, t: 'c'}), \
             (a)-[:L {n: 1}]->(b), (b)-[:L {n: 2}]->(c), (c)-[:L {n: 3}]->(a), \
             (b)-[:L {n: 4}]->(b)",
        )
        .await?;
    if flushed {
        db.flush().await?;
    }
    let rows = |result: uni_db::QueryResult| {
        let mut rows: Vec<String> = result
            .rows()
            .iter()
            .map(|row| {
                row.values()
                    .iter()
                    .map(|value| canonical(value).to_string())
                    .collect::<Vec<_>>()
                    .join(" | ")
            })
            .collect();
        rows.sort();
        rows
    };
    let mut out = match db.session().run(statement).await {
        Ok(result) => format!("{:?}", rows(result)),
        Err(error) => format!("failed: {error}"),
    };
    for query in STATE {
        out.push_str(&format!("\n  {:?}", rows(db.session().query(query).await?)));
    }
    Ok(out)
}

/// `value` as JSON, whose maps are in the order of their keys.
fn canonical(value: &uni_db::Value) -> serde_json::Value {
    serde_json::Value::from(value.clone())
}

/// Runs every statement under a plain name and under dotted ones.
///
/// Each run has a graph of its own, hence one test for each kind of store.
async fn check_statements(declared: bool, flushed: bool) -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for statement in STATEMENTS {
        let plain = outcome(statement, declared, flushed).await?;
        if plain.starts_with("failed") {
            wrong.push(format!("{statement} is refused: {plain}"));
            continue;
        }
        for name in ["`d.e`", "`d.e.n`"] {
            let dotted = renamed(statement, name);
            let got = outcome(&dotted, declared, flushed).await?;
            if got != plain {
                wrong.push(format!("{dotted}\n  {got}\n  instead of\n  {plain}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} statements depend on a dot in a name (declared: {declared}, flushed: {flushed}):\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dotted_name_is_one_name_declared_flushed() -> anyhow::Result<()> {
    check_statements(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dotted_name_is_one_name_declared_unflushed() -> anyhow::Result<()> {
    check_statements(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dotted_name_is_one_name_undeclared_flushed() -> anyhow::Result<()> {
    check_statements(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dotted_name_is_one_name_undeclared_unflushed() -> anyhow::Result<()> {
    check_statements(false, false).await
}

/// Programs over the variable `x`.
const PROGRAMS: &[&str] = &[
    "CREATE RULE r AS MATCH (x:D)-[e:L]->(y:D) YIELD KEY x, KEY y, e.n AS w \
     QUERY r RETURN x.n AS a, y.n AS b, w AS c",
    "CREATE RULE r AS MATCH (a:D)-[x:L]->(b:D) YIELD KEY a, KEY b, x.n AS w \
     QUERY r RETURN a.n AS a, b.n AS b, w AS c",
    "CREATE RULE r AS MATCH (x:D)-[e:L]->(y:D) YIELD KEY x, KEY y \
     CREATE RULE r AS MATCH (x:D)-[e:L]->(z:D) WHERE z IS r TO y YIELD KEY x, KEY y \
     QUERY r RETURN x.n AS a, y.n AS b",
    "CREATE RULE r AS MATCH (a:D)-[e:L]->(b:D) YIELD KEY a, KEY b, e.n AS x \
     QUERY r WHERE x > 1 RETURN a.n AS a, x AS c",
    "CREATE RULE r AS MATCH (a:D)-[x:L]->(b:D) BEST BY x.n DESC YIELD KEY a, x.n AS n \
     QUERY r RETURN a.n AS a, n AS c",
];

/// The rows of the last command of `program`, by column.
async fn answer(db: &Uni, program: &str) -> anyhow::Result<Vec<String>> {
    let result = db.session().locy(program).await?;
    let mut rows: Vec<String> = result
        .rows()
        .into_iter()
        .flatten()
        .map(|row| {
            ["a", "b", "c"]
                .map(|column| format!("{:?}", row.get(column)))
                .join(" | ")
        })
        .collect();
    rows.sort();
    Ok(rows)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dotted_name_is_one_name_in_a_rule() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    db.session()
        .run(
            "CREATE (a:D {n: 1}), (b:D {n: 2}), (c:D {n: 3}), \
             (a)-[:L {n: 1}]->(b), (b)-[:L {n: 2}]->(c), (a)-[:L {n: 5}]->(c)",
        )
        .await?;
    for program in PROGRAMS {
        let plain = answer(&db, program).await?;
        assert!(!plain.is_empty(), "{program}");
        for name in ["`d.e`", "`d.e.n`"] {
            let dotted = renamed(program, name);
            let got = answer(&db, &dotted)
                .await
                .map_err(|error| error.context(dotted.clone()))?;
            assert_eq!(got, plain, "{dotted}");
        }
    }
    Ok(())
}
