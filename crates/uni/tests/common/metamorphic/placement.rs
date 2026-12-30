//! Predicate placement across clauses.
//!
//! [`norec`](super::norec) compares a predicate pushed into the scan with one a
//! `WITH` hides from the optimizer, over a single `MATCH`. Here the variable a
//! `WHERE` names may have been bound by an earlier clause: by an `OPTIONAL
//! MATCH`, below a `LIMIT`, or under a name a `WITH` has since given to another
//! variable. Moving the predicate to "the scan of that name" is wrong in each.
//!
//! Every generated [`Pipeline`] is run as written and with its predicates
//! hidden, and both answers are compared with a brute-force evaluation. Both
//! run again with unread columns carried along instead of dropped
//! (`planner::required`): the generator's `WITH`s, `CALL`s and `UNWIND`s leave
//! many, and what is dropped must never show.
//!
//! A failure prints the query; `PLACEMENT_REPORT=n` instead collects up to `n`
//! distinct failures over the whole run, shortest first.

// Rust guideline compliant

use std::sync::{Arc, Mutex};

use proptest::prelude::*;
use uni_db::{DataType, Uni, Value};
use uni_query::query::planner::{set_unread_column_dropping, unread_column_drops};

use super::{drive_on, smoke_cases, soak_cases};
use crate::querygen::pipeline::{GRAPH, Pipeline, Val, World};

/// The two databases a case may run on, holding the same graph.
struct Fixture {
    /// P, Q and R, A and B declared; S and C not.
    declared: Uni,
    schemaless: Uni,
    declared_world: World,
    schemaless_world: World,
}

/// Writes [`GRAPH`], the first half flushed and the rest in memory.
async fn build(declare: bool) -> anyhow::Result<Uni> {
    let db = Uni::in_memory().build().await?;
    if declare {
        db.schema()
            .label("P")
            .property_nullable("uid", DataType::Int64)
            .property_nullable("v", DataType::Int64)
            .property_nullable("w", DataType::Int64)
            .label("Q")
            .property_nullable("uid", DataType::Int64)
            .property_nullable("v", DataType::Int64)
            .property_nullable("w", DataType::Int64)
            .label("R")
            .property_nullable("uid", DataType::Int64)
            .property_nullable("v", DataType::Int64)
            .property_nullable("w", DataType::Int64)
            .property_nullable("extra", DataType::String)
            .edge_type("A", &[], &[])
            .property_nullable("uid", DataType::Int64)
            .property_nullable("k", DataType::Int64)
            .edge_type("B", &["P"], &["Q"])
            .property_nullable("uid", DataType::Int64)
            .property_nullable("k", DataType::Int64)
            .apply()
            .await?;
    }
    let map = |uid: usize, props: &[(&str, Option<i64>)]| {
        let mut out = format!("{{uid: {uid}");
        for (name, value) in props {
            if let Some(v) = value {
                out += &format!(", {name}: {v}");
            }
        }
        out + "}"
    };
    for half in 0..2 {
        let tx = db.session().tx().await?;
        for (i, (labels, v, w)) in GRAPH.nodes.iter().enumerate() {
            if usize::from(i >= 5) == half {
                let labels: String = labels.iter().map(|l| format!(":{l}")).collect();
                let props = map(i, &[("v", *v), ("w", *w)]);
                tx.execute(&format!("CREATE ({labels} {props})")).await?;
            }
        }
        for (i, (ty, from, to, k)) in GRAPH.edges.iter().enumerate() {
            let late = i >= 6 || *from >= 5 || *to >= 5;
            if usize::from(late) == half {
                let props = map(100 + i, &[("k", *k)]);
                tx.execute(&format!(
                    "MATCH (s {{uid: {from}}}), (t {{uid: {to}}}) CREATE (s)-[:{ty} {props}]->(t)"
                ))
                .await?;
            }
        }
        tx.commit().await?;
        if half == 0 {
            db.flush().await?;
        }
    }
    Ok(db)
}

fn to_val(v: &Value) -> Val {
    match v {
        Value::Null => Val::Null,
        Value::Int(i) => Val::Int(*i),
        Value::String(s) => Val::Text(s.clone()),
        other => Val::Text(format!("{other:?}")),
    }
}

async fn run(db: &Uni, query: &str) -> anyhow::Result<Vec<Vec<Val>>> {
    let result = db.session().query(query).await?;
    let mut rows: Vec<Vec<Val>> = result
        .rows()
        .iter()
        .map(|r| r.values().iter().map(to_val).collect())
        .collect();
    rows.sort();
    Ok(rows)
}

async fn world(db: &Uni) -> anyhow::Result<World> {
    let labels = run(db, "CALL uni.schema.labels() YIELD label RETURN label").await?;
    Ok(World {
        labels: labels
            .into_iter()
            .map(|mut r| match r.remove(0) {
                Val::Text(s) => s,
                other => panic!("label {other:?}"),
            })
            .collect(),
    })
}

async fn fixture() -> anyhow::Result<Fixture> {
    let declared = build(true).await?;
    let schemaless = build(false).await?;
    Ok(Fixture {
        declared_world: world(&declared).await?,
        schemaless_world: world(&schemaless).await?,
        declared,
        schemaless,
    })
}

/// What a run exercised, so it cannot pass by exercising nothing.
#[derive(Default, Debug)]
struct Coverage {
    cases: usize,
    /// Cases a predicate removed or null-extended a row in.
    rejecting: usize,
    /// Cases whose plan has a filter in more scans and hops as written than
    /// with the predicates hidden.
    placed: usize,
    /// Cases that ran without a column their plan would otherwise carry.
    narrowed: usize,
    failures: Vec<String>,
}

/// Filters held by scans and traversals in `query`'s plan.
async fn placed_filters(db: &Uni, query: &str) -> anyhow::Result<usize> {
    let plan = db.session().query_with(query).explain().await?.plan_text;
    Ok(plan.matches("filter: Some(").count())
}

async fn check(
    fixture: &Fixture,
    tape: &(bool, Vec<u16>),
    coverage: &Mutex<Coverage>,
) -> anyhow::Result<()> {
    let (db, world) = if tape.0 {
        (&fixture.schemaless, &fixture.schemaless_world)
    } else {
        (&fixture.declared, &fixture.declared_world)
    };
    let pipeline = Pipeline::decode(&tape.1);
    let mut rejected = 0;
    let Some(mut want) = pipeline.eval(world, &mut rejected) else {
        return Ok(());
    };
    want.sort();
    let (written, hidden) = (pipeline.optimized(), pipeline.reference());
    let report = |form: &str, query: &str, got: &str| {
        let kind = if tape.0 { "schemaless" } else { "declared" };
        format!("{kind}, {form}: {query}\n  want {want:?}\n  got  {got}")
    };
    let mut queries = vec![("as written", &written)];
    if hidden != written {
        queries.push(("hidden", &hidden));
    }
    let drops = unread_column_drops();
    for (form, query) in queries {
        for (columns, dropping) in [("", true), (", unread columns kept", false)] {
            set_unread_column_dropping(dropping);
            let got = run(db, query).await;
            set_unread_column_dropping(true);
            let form = format!("{form}{columns}");
            match got {
                Ok(got) if got == want => {}
                Ok(got) => anyhow::bail!(report(&form, query, &format!("{got:?}"))),
                Err(e) => anyhow::bail!(report(&form, query, &format!("error: {e:#}"))),
            }
        }
    }
    let narrowed = unread_column_drops() > drops;
    let placed = hidden != written
        && placed_filters(db, &written).await? > placed_filters(db, &hidden).await?;
    let mut c = coverage.lock().unwrap();
    c.cases += 1;
    c.rejecting += usize::from(rejected > 0);
    c.placed += usize::from(placed);
    c.narrowed += usize::from(narrowed);
    Ok(())
}

/// Runs `cases` pipelines and returns what they exercised.
fn sweep(cases: u32) -> Coverage {
    let coverage = Arc::new(Mutex::new(Coverage::default()));
    let keep: usize = std::env::var("PLACEMENT_REPORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let tape = (any::<bool>(), prop::collection::vec(any::<u16>(), 1..120));
    drive_on(fixture(), cases, tape, |fixture, tape| {
        let coverage = Arc::clone(&coverage);
        Box::pin(async move {
            let result = check(fixture, tape, &coverage).await;
            if keep > 0
                && let Err(e) = &result
            {
                coverage.lock().unwrap().failures.push(e.to_string());
                return Ok(());
            }
            result
        })
    });
    let mut coverage = std::mem::take(&mut *coverage.lock().unwrap());
    coverage.failures.sort_by_key(String::len);
    if !coverage.failures.is_empty() {
        let n = coverage.failures.len();
        coverage.failures.truncate(keep);
        panic!("{n} failures\n{}", coverage.failures.join("\n\n"));
    }
    coverage
}

/// Some cases must place a predicate, and a quarter must reject a row.
///
/// Measured over 1,000 cases: 19 % and 57 %. The floors sit far enough below
/// for a smoke run of 64 cases not to fail by chance.
fn assert_exercised(c: &Coverage) {
    println!(
        "{} cases: {} placed a predicate, {} rejected a row, {} dropped a column",
        c.cases, c.placed, c.rejecting, c.narrowed
    );
    assert!(
        c.narrowed * 8 >= c.cases,
        "only {} of {} cases ran without a column nothing reads",
        c.narrowed,
        c.cases
    );
    assert!(
        c.placed * 32 >= c.cases && c.rejecting * 4 >= c.cases,
        "the generator exercises too little: {} of {} cases place a predicate, {} reject a row",
        c.placed,
        c.cases,
        c.rejecting
    );
}

/// PR smoke gate.
#[test]
fn placement_law_smoke() {
    assert_exercised(&sweep(smoke_cases()));
}

/// Nightly soak. Ignored in regular runs; case count via `METAMORPHIC_CASES`.
///
/// A fifth of it: a case here is three queries and two plans over several
/// clauses, about 75 ms in a debug build, and at 50,000 cases would pass the
/// 40-minute ceiling of the `soak` profile.
#[test]
#[ignore = "soak: long-running, high case count; run in nightly via --run-ignored"]
fn placement_law_soak() {
    assert_exercised(&sweep((soak_cases() / 5).max(smoke_cases())));
}

/// Expressions of `a` that are 2, 1 and 0 for `a1`, `a2` and `a3`.
///
/// The first reads a property that holds the number and is the control. The
/// others read `a` from inside a subquery or a comprehension, where a pass that
/// looks at the names of properties alone does not see it.
const READS_OF_A: [&str; 5] = [
    "a.d",
    "COUNT { (a)-[:R]->() }",
    "size([(a)-[:R]->(q) | q.k])",
    "size(COLLECT { MATCH (a)-[:R]->(q) RETURN q.k })",
    "CASE WHEN EXISTS { (a)-[:R {w: 2}]->() } THEN 2 \
     WHEN EXISTS { (a)-[:R]->() } THEN 1 ELSE 0 END",
];

/// Out-degrees of `R`: `a1` two, `a2` one, `a3` none.
async fn opaque_reads_graph(declare: bool, flush: bool) -> anyhow::Result<Uni> {
    let db = Uni::in_memory().build().await?;
    if declare {
        db.schema()
            .label("A")
            .property_nullable("n", DataType::String)
            .property_nullable("k", DataType::Int64)
            .property_nullable("d", DataType::Int64)
            .label("B")
            .property_nullable("n", DataType::String)
            .property_nullable("k", DataType::Int64)
            .edge_type("R", &["A"], &["B"])
            .property_nullable("w", DataType::Int64)
            .apply()
            .await?;
    }
    db.session()
        .run(
            "CREATE (a1:A {n: 'a1', k: 1, d: 2}), (a2:A {n: 'a2', k: 2, d: 1}), \
             (:A {n: 'a3', k: 0, d: 0}), (:B {n: 'b0', k: 0}), (b1:B {n: 'b1', k: 1}), \
             (b2:B {n: 'b2', k: 2}), \
             (a1)-[:R {w: 1}]->(b1), (a1)-[:R {w: 2}]->(b2), (a2)-[:R {w: 1}]->(b2)",
        )
        .await?;
    if flush {
        db.flush().await?;
    }
    Ok(db)
}

/// Runs each template with `{f}` replaced by each of [`READS_OF_A`] and
/// compares column `v` of its rows, sorted unless the template orders them.
async fn opaque_reads(templates: &[(&str, &[&str])]) -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for (declare, flush) in [(false, false), (false, true), (true, false), (true, true)] {
        let db = opaque_reads_graph(declare, flush).await?;
        let session = db.session();
        for (template, want) in templates {
            for read in READS_OF_A {
                let query = template.replace("{f}", read);
                let context = format!("declared {declare}, flushed {flush}: {query}");
                let result = match session.query(&query).await {
                    Ok(result) => result,
                    Err(e) => {
                        wrong.push(format!("{context}: {e:#}"));
                        continue;
                    }
                };
                let mut got = Vec::new();
                for row in result.rows() {
                    got.push(row.get::<String>("v")?);
                }
                if !template.contains("ORDER BY") {
                    got.sort();
                }
                if got != *want {
                    wrong.push(format!("{context}: {got:?}, want {want:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

/// A predicate runs where every variable it reads is bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opaque_reads_in_a_where() -> anyhow::Result<()> {
    opaque_reads(&[
        ("MATCH (a:A) WHERE {f} = 1 RETURN a.n AS v", &["a2"]),
        (
            "MATCH (a:A), (b:B) WHERE b.k + {f} = a.k + 1 RETURN a.n + b.n AS v",
            &["a1b0", "a2b2", "a3b1"],
        ),
        (
            "MATCH (a:A), (b:B) WHERE a.k = b.k AND (b.k = 5 OR {f} = 1) RETURN a.n + b.n AS v",
            &["a2b2"],
        ),
        (
            "MATCH (a:A) MATCH (b:B) WHERE b.k + {f} = a.k + 1 RETURN a.n + b.n AS v",
            &["a1b0", "a2b2", "a3b1"],
        ),
        (
            "MATCH (a:A) WHERE EXISTS { MATCH (b:B) WHERE a.k = b.k AND (b.k = 5 OR {f} = 1) } \
             RETURN a.n AS v",
            &["a2"],
        ),
        (
            "MATCH (a:A) WHERE NOT EXISTS { MATCH (b:B) WHERE a.k = b.k AND (b.k = 5 OR {f} = 1) } \
             RETURN a.n AS v",
            &["a1", "a3"],
        ),
        (
            "MATCH (a:A) OPTIONAL MATCH (b:B) WHERE a.k = b.k AND (b.k = 5 OR {f} = 1) \
             RETURN a.n + coalesce(b.n, '-') AS v",
            &["a1-", "a2b2", "a3-"],
        ),
        // The value computed first and compared by name.
        (
            "MATCH (a:A) WITH a, {f} AS g MATCH (b:B) WHERE b.k + g = a.k + 1 \
             RETURN a.n + b.n AS v",
            &["a1b0", "a2b2", "a3b1"],
        ),
    ])
    .await
}

/// WithWhere7 \[1\]: the `WHERE` and the `ORDER BY` of a `WITH` see the
/// variables before it, and a name it gives anew is the new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opaque_reads_after_a_projection() -> anyhow::Result<()> {
    opaque_reads(&[
        (
            "MATCH (a:A) WITH a.n AS n WHERE {f} = 1 RETURN n AS v",
            &["a2"],
        ),
        (
            "MATCH (a:A) WITH a.n AS n ORDER BY {f} RETURN n AS v",
            &["a3", "a2", "a1"],
        ),
        (
            "MATCH (a:A) WITH a.n AS n ORDER BY {f} DESC LIMIT 2 RETURN n AS v",
            &["a1", "a2"],
        ),
        (
            "MATCH (a:A) RETURN a.n AS v ORDER BY {f}",
            &["a3", "a2", "a1"],
        ),
        // `a` after the `WITH` is `b`: `a1` with two, `a2` with one.
        (
            "MATCH (a:A), (b:A) WHERE a.k = 0 AND b.k > 0 WITH b AS a, {f} AS g ORDER BY {f} \
             RETURN a.n AS v",
            &["a2", "a1"],
        ),
        (
            "MATCH (a:A), (b:A) WHERE a.k = 0 AND b.k > 0 WITH b AS a, {f} AS g ORDER BY {f} DESC \
             RETURN a.n AS v",
            &["a1", "a2"],
        ),
    ])
    .await
}

/// The map of a pattern reads the variables bound before the pattern.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opaque_reads_in_the_map_of_a_pattern() -> anyhow::Result<()> {
    opaque_reads(&[
        (
            "MATCH (a:A) MATCH (b:B {k: {f}}) RETURN a.n + b.n AS v",
            &["a1b2", "a2b1", "a3b0"],
        ),
        (
            "MATCH (a:A) MATCH (a)-[:R]->(b:B {k: {f}}) RETURN a.n + b.n AS v",
            &["a1b2"],
        ),
        (
            "MATCH (a:A)-[:R]->(b:B {k: {f}}) RETURN a.n + b.n AS v",
            &["a1b2"],
        ),
        (
            "MATCH (a:A)-[:R {w: {f}}]->(b:B) RETURN a.n + b.n AS v",
            &["a1b2", "a2b2"],
        ),
    ])
    .await
}

/// A `DISTINCT` ends the variables before it for every expression after it.
#[tokio::test]
async fn opaque_reads_of_what_a_distinct_ended_are_refused() -> anyhow::Result<()> {
    let db = opaque_reads_graph(false, false).await?;
    let session = db.session();
    let mut accepted = Vec::new();
    for read in READS_OF_A {
        let query = format!(
            "MATCH (a:A) WITH DISTINCT a.n AS n ORDER BY n LIMIT 3 WHERE {read} = 1 RETURN n AS v"
        );
        if let Ok(result) = session.query(&query).await {
            accepted.push(format!("{query}: {} rows", result.rows().len()));
        }
    }
    assert!(accepted.is_empty(), "{accepted:#?}");
    Ok(())
}

/// Delete5 \[1\]: `DELETE` takes an element out of a list, one a comprehension
/// makes included.
#[tokio::test]
async fn opaque_reads_name_what_a_delete_takes() -> anyhow::Result<()> {
    for flush in [false, true] {
        let db = opaque_reads_graph(true, flush).await?;
        for target in [
            "[(a)-[:R]->(q) | q][0]",
            "COLLECT { MATCH (a)-[:R]->(q) RETURN q }[0]",
        ] {
            let query = format!("MATCH (a:A {{n: 'a1'}}) DETACH DELETE {target}");
            let tx = db.session().tx().await?;
            tx.execute(&query).await?;
            let left = tx.query("MATCH (b:B) RETURN count(b) AS c").await?;
            // One of `b1` and `b2`; no order is given.
            assert_eq!(left.rows()[0].get::<i64>("c")?, 2, "{query}");
            tx.rollback();
        }
    }
    Ok(())
}
