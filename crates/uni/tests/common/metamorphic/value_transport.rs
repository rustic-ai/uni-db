// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Every value survives every route through the engine, unchanged in value and
//! type.
//!
//! A value crosses many representations on its way through a statement: a
//! parameter, a tagged column, a mutation row, a property buffer, a stored
//! column. Several of those steps used to guess what a cell held from what it
//! looked like. A string that reads as JSON (`'123'`, `'true'`, `'[1,2]'`)
//! came out as a number, a boolean or a list, and a list of small integers
//! that happens to spell a tagged value (`[2, 5]`) came out as an integer.
//!
//! The oracle needs no reference engine: it is the value that went in. Each
//! test sends the awkward values of [`awkward`] through a table of routes and
//! reports every route that changed one, so a new member of the class shows
//! up as one line of the failure rather than as a separate test.

// Rust guideline compliant

use std::collections::{BTreeMap, HashMap};

use anyhow::{Context as _, Result};
use uni_db::common::TemporalValue;
use uni_db::{DataType, Uni, Value};

/// Strings that read as something else when parsed.
pub(crate) const AWKWARD_STRINGS: &[&str] = &[
    "123",
    "007",
    "-1",
    "1e5",
    "1.50",
    "true",
    "false",
    "null",
    "NaN",
    "[1,2]",
    "[]",
    "{\"a\":1}",
    "{}",
    "\"x\"",
    "\"\"",
    "",
    " 1 ",
    "123456789012345678901234567890",
    "{\"Date\":{\"days_since_epoch\":1}}",
    "2024-01-01",
    "P1D",
    "caf\u{e9} \u{1f600} \u{202e}x",
    "abc",
    "it's",
    "line\nbreak\t\\",
];

pub(crate) fn map<const N: usize>(entries: [(&str, Value); N]) -> Value {
    Value::Map(
        entries
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect(),
    )
}

pub(crate) fn ints(xs: &[i64]) -> Value {
    Value::List(xs.iter().copied().map(Value::Int).collect())
}

pub(crate) fn text(s: &str) -> Value {
    Value::String(s.to_owned())
}

/// Every awkward value: the strings above and the non-string ones.
pub(crate) fn awkward() -> Vec<Value> {
    let mut out: Vec<Value> = AWKWARD_STRINGS.iter().map(|s| text(s)).collect();
    out.extend([
        Value::Bool(true),
        Value::Int(0),
        Value::Int(i64::MIN),
        Value::Int(i64::MAX),
        Value::Int((1 << 53) + 1),
        Value::Float(1.0),
        Value::Float(-0.0),
        Value::Float(f64::NAN),
        Value::Float(f64::INFINITY),
        // Lists of small integers whose bytes spell a tagged value.
        ints(&[0, 1]),
        ints(&[2, 5]),
        ints(&[3, 7]),
        ints(&[11, 5]),
        ints(&[256, 5]),
        ints(&[42, 43]),
        ints(&[-1, 5]),
        Value::List(vec![]),
        Value::List(vec![text("1"), text("true"), text("[1]"), text("null")]),
        Value::List(vec![text("1"), Value::Int(1), Value::Null]),
        Value::List(vec![ints(&[2, 5]), Value::List(vec![text("007")])]),
        Value::Map(HashMap::new()),
        map([("a", text("1")), ("b", map([("c", text("[1]"))]))]),
        map([("l", ints(&[2, 5])), ("n", Value::Null)]),
        Value::Bytes(vec![2, 5]),
        Value::Bytes(vec![0]),
        Value::Bytes(b"{\"a\":1}".to_vec()),
        // The two shapes a reference to an interned value has had.
        Value::Bytes(vec![15, 3, 0, 0, 0, 0, 0, 0, 0]),
        Value::Bytes(vec![15; 17]),
        Value::Temporal(TemporalValue::Date {
            days_since_epoch: -1,
        }),
        Value::Temporal(TemporalValue::LocalTime {
            nanos_since_midnight: 43_200_000_000_001,
        }),
        Value::Temporal(TemporalValue::Time {
            nanos_since_midnight: 1,
            offset_seconds: 3600,
        }),
        Value::Temporal(TemporalValue::LocalDateTime {
            nanos_since_epoch: -1,
        }),
        Value::Temporal(TemporalValue::DateTime {
            nanos_since_epoch: 1_700_000_000_000_000_001,
            offset_seconds: 3600,
            timezone_name: Some("Europe/Paris".to_owned()),
        }),
        Value::Temporal(TemporalValue::Duration {
            months: 1,
            days: 2,
            nanos: 3,
        }),
        Value::List(vec![Value::Temporal(TemporalValue::Date {
            days_since_epoch: 1,
        })]),
        map([(
            "t",
            Value::Temporal(TemporalValue::LocalTime {
                nanos_since_midnight: 5,
            }),
        )]),
        Value::Vector(vec![0.5, -1.0]),
        Value::BinaryVector(vec![2, 5]),
    ]);
    out
}

/// Whether an undeclared property accepts `v`: Cypher refuses a map, and a
/// list holding a list or a map, unless the property is declared to take any
/// value.
pub(crate) fn storable(v: &Value) -> bool {
    match v {
        Value::Map(_) => false,
        Value::List(items) => !items
            .iter()
            .any(|i| matches!(i, Value::List(_) | Value::Map(_))),
        _ => true,
    }
}

/// Whether `a` and `b` are the same value of the same type, to the bit.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Float(x), Value::Float(y)) => {
            x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan())
        }
        (Value::List(x), Value::List(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(x, y)| same(x, y))
        }
        (Value::Map(x), Value::Map(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w)))
        }
        _ => std::mem::discriminant(a) == std::mem::discriminant(b) && a == b,
    }
}

/// The routes that changed a value, one line each.
#[derive(Default)]
pub(crate) struct Changed(pub(crate) Vec<String>);

impl Changed {
    pub(crate) fn check(&mut self, route: &str, want: &Value, got: Option<&Value>) {
        if !got.is_some_and(|g| same(g, want)) {
            self.0
                .push(format!("{route}: {want:?} came back as {got:?}"));
        }
    }

    pub(crate) fn finish(self) {
        assert!(
            self.0.is_empty(),
            "{} route/value pairs changed the value:\n{}",
            self.0.len(),
            self.0.join("\n")
        );
    }
}

// ---------------------------------------------------------------------------
// Within a statement
// ---------------------------------------------------------------------------

/// Queries over `$v`, `$vs = [$v]` and `$rows = [{p: $v}]` that hand the value
/// back as `r`.
const READ_ROUTES: &[&str] = &[
    "RETURN $v AS r",
    "WITH $v AS x RETURN x AS r",
    "UNWIND $vs AS x RETURN x AS r",
    "UNWIND [$v, 2] AS x WITH x LIMIT 1 RETURN x AS r",
    "UNWIND [2, $v] AS x WITH x SKIP 1 RETURN x AS r",
    "UNWIND $rows AS row RETURN row.p AS r",
    "UNWIND $rows AS row WITH row.p AS x RETURN x AS r",
    "UNWIND $vs AS x WITH x WHERE true RETURN x AS r",
    "UNWIND [y IN $vs | y] AS x RETURN x AS r",
    "UNWIND $vs AS y UNWIND [z IN [y] WHERE true | z] AS x RETURN x AS r",
    "UNWIND $vs AS y WITH collect(y) AS ys RETURN ys[0] AS r",
    "UNWIND $vs AS y WITH collect(y) AS ys UNWIND ys AS x RETURN x AS r",
    "UNWIND $vs AS y WITH collect(DISTINCT y) AS ys UNWIND ys AS x RETURN x AS r",
    "UNWIND $vs AS x RETURN DISTINCT x AS r",
    "UNWIND $vs AS x RETURN x AS r, count(*) AS c",
    "UNWIND $vs AS x RETURN x AS r ORDER BY x",
    "UNWIND $vs AS x WITH x ORDER BY x LIMIT 1 RETURN x AS r",
    "UNWIND $vs AS x RETURN head([x]) AS r",
    "UNWIND $vs AS x RETURN last([1, x]) AS r",
    "UNWIND $vs AS x RETURN [x][0] AS r",
    "UNWIND $vs AS x RETURN {a: x}.a AS r",
    "UNWIND $vs AS x RETURN {a: x}['a'] AS r",
    "UNWIND $vs AS x RETURN coalesce(null, x) AS r",
    "UNWIND $vs AS x RETURN CASE WHEN true THEN x ELSE null END AS r",
    "UNWIND $vs AS x RETURN CASE WHEN true THEN x ELSE 'other' END AS r",
    "UNWIND $vs AS x RETURN CASE WHEN x IS NULL THEN 'other' ELSE x END AS r",
    "UNWIND $vs AS x RETURN coalesce(x, 'other') AS r",
    "UNWIND $vs AS x RETURN reduce(a = null, y IN [x] | y) AS r",
    "UNWIND $vs AS x RETURN head(reverse([x])) AS r",
    "UNWIND $vs AS x RETURN head(tail([1, x])) AS r",
    "UNWIND $vs AS x RETURN head([x] + [1]) AS r",
    "UNWIND $vs AS y CALL { WITH y RETURN y AS x } RETURN x AS r",
    "UNWIND $vs AS y CALL { WITH y UNWIND [y] AS z RETURN z AS x } RETURN x AS r",
    "CALL { UNWIND $vs AS y RETURN y AS x } RETURN x AS r",
    "UNWIND $vs AS y WITH COLLECT { UNWIND [y] AS z RETURN z } AS ys RETURN ys[0] AS r",
    "UNWIND $vs AS x RETURN x AS r UNION UNWIND $vs AS x RETURN x AS r",
    "RETURN head($vs) AS r",
    "RETURN $vs[0] AS r",
    "RETURN $rows[0].p AS r",
    "RETURN coalesce(null, $v) AS r",
    "RETURN CASE WHEN true THEN $v ELSE null END AS r",
];

fn route_params(v: &Value, k: &str) -> Vec<(String, Value)> {
    vec![
        ("v".to_owned(), v.clone()),
        ("k".to_owned(), text(k)),
        ("vs".to_owned(), Value::List(vec![v.clone()])),
        (
            "rows".to_owned(),
            Value::List(vec![map([("p", v.clone()), ("k", text(k))])]),
        ),
    ]
}

/// No clause, projection or list operation changes a value it passes on.
#[tokio::test]
async fn read_routes_keep_the_value() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    let mut changed = Changed::default();
    for route in READ_ROUTES {
        for v in awkward() {
            let mut q = s.query_with(route);
            for (name, p) in route_params(&v, "") {
                q = q.param(name, p);
            }
            match q.fetch_all().await {
                Ok(rows) => {
                    changed.check(route, &v, rows.rows().first().and_then(|r| r.value("r")));
                }
                Err(e) => changed.0.push(format!("{route}: {v:?} failed: {e}")),
            }
        }
    }
    changed.finish();
    Ok(())
}

/// Names an engine, a storage format or a document gives to the parts of a
/// graph element.
const ELEMENT_NAMES: &[&str] = &[
    "_id",
    "id",
    "_vid",
    "vid",
    "_eid",
    "eid",
    "_type",
    "type",
    "edge_type",
    "_type_name",
    "_labels",
    "labels",
    "_src",
    "src",
    "_dst",
    "dst",
    "properties",
    "_all_props",
    "nodes",
    "edges",
    "relationships",
];

/// Renaming the keys of a map changes no answer but for the names.
///
/// Every pair of [`ELEMENT_NAMES`] names two keys of a map that has a third.
/// Two such maps differ in the third one, and openCypher 9 compares maps by all
/// of their entries.
#[tokio::test]
async fn the_keys_of_a_map_do_not_say_what_it_is() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    let mut changed = Changed::default();
    let names = ELEMENT_NAMES.iter().enumerate();
    for (one, two) in
        names.flat_map(|(i, one)| ELEMENT_NAMES[i + 1..].iter().map(move |t| (one, t)))
    {
        // A relationship as the engine lays it out: its own names, in full.
        let engines = ["_type", "_type_name", "_src", "_dst"];
        if [one, two].contains(&&"_eid") && engines.iter().any(|n| [one, two].contains(&n)) {
            continue;
        }
        let of = |x: i64| {
            map([
                (*one, Value::Int(1)),
                (*two, Value::Int(2)),
                ("x", Value::Int(x)),
            ])
        };
        let (v, w) = (of(1), of(2));
        let mut keys = [*one, *two, "x"];
        keys.sort_unstable();
        let answers = [
            ("RETURN $v = $w AS r", Value::Bool(false)),
            ("RETURN $w IN [$v] AS r", Value::Bool(false)),
            (
                "UNWIND [$v, $w, $v] AS m WITH DISTINCT m RETURN count(*) AS r",
                Value::Int(2),
            ),
            (
                "UNWIND [$v, $w, $v] AS m RETURN count(DISTINCT m) AS r",
                Value::Int(2),
            ),
            (
                "UNWIND keys($v) AS k WITH k ORDER BY k RETURN collect(k) AS r",
                Value::List(keys.iter().map(|k| text(k)).collect()),
            ),
            ("RETURN properties($v) AS r", v.clone()),
        ];
        // `read_routes_keep_the_value` takes maps through all of them.
        let same_back = READ_ROUTES
            .iter()
            .step_by(4)
            .map(|route| (*route, v.clone()));
        for (query, want) in answers.into_iter().chain(same_back) {
            let mut q = s.query_with(query).param("w", w.clone());
            for (name, p) in route_params(&v, "") {
                q = q.param(name, p);
            }
            let route = format!("{query} with {one}, {two}");
            match q.fetch_all().await {
                Ok(rows) => {
                    changed.check(
                        &route,
                        &want,
                        rows.rows().first().and_then(|r| r.value("r")),
                    );
                }
                Err(e) => changed.0.push(format!("{route} failed: {e}")),
            }
        }
    }
    changed.finish();
    Ok(())
}

// ---------------------------------------------------------------------------
// Through storage
// ---------------------------------------------------------------------------

/// Statements that store `$v` as property `p` of a `:W` node keyed `$k`.
const NODE_WRITES: &[&str] = &[
    "CREATE (:W {k: $k, p: $v})",
    "UNWIND $vs AS x CREATE (:W {k: $k, p: x})",
    "UNWIND [$v] AS x CREATE (:W {k: $k, p: x})",
    "UNWIND $rows AS r CREATE (:W {k: r.k, p: r.p})",
    "UNWIND $rows AS r CREATE (n:W) SET n = r",
    "WITH $v AS x CREATE (:W {k: $k, p: x})",
    "UNWIND $vs AS x WITH x, 1 AS one CREATE (:W {k: $k, p: x})",
    "UNWIND [y IN $vs | y] AS x CREATE (:W {k: $k, p: x})",
    "UNWIND $vs AS y WITH collect(y) AS ys UNWIND ys AS x CREATE (:W {k: $k, p: x})",
    "UNWIND $vs AS y WITH DISTINCT y AS x CREATE (:W {k: $k, p: x})",
    "UNWIND $vs AS y CALL { WITH y RETURN y AS x } CREATE (:W {k: $k, p: x})",
    "UNWIND $vs AS x CALL { WITH x CREATE (:W {k: $k, p: x}) }",
    "FOREACH (x IN $vs | CREATE (:W {k: $k, p: x}))",
    "UNWIND $vs AS y FOREACH (x IN [y] | CREATE (:W {k: $k, p: x}))",
    "CREATE (n:W {k: $k}) SET n.p = $v",
    "CREATE (n:W {k: $k}) WITH n UNWIND $vs AS x SET n.p = x",
    "CREATE (n:W {k: $k}) WITH n UNWIND $vs AS x SET n += {p: x}",
    "UNWIND $rows AS r MERGE (n:W {k: r.k}) SET n += r",
    "UNWIND $vs AS x MERGE (n:W {k: $k}) ON CREATE SET n.p = x",
    "CREATE (:W {k: $k}) WITH 1 AS one UNWIND $vs AS x MERGE (n:W {k: $k}) ON MATCH SET n.p = x",
    "UNWIND $vs AS x CREATE (t:Tmp {p: x}) WITH t CREATE (:W {k: $k, p: t.p})",
    "UNWIND $vs AS x CREATE (t:Tmp {p: x}) WITH t.p AS y CREATE (:W {k: $k, p: y})",
];

/// Statements that store `$v` by naming it in a `MERGE` pattern.
const MERGE_WRITES: &[&str] = &[
    "MERGE (:W {k: $k, p: $v})",
    "UNWIND $vs AS x MERGE (:W {k: $k, p: x})",
    "UNWIND $rows AS r MERGE (:W {k: r.k, p: r.p})",
];

/// Statements that store `$v` as property `p` of an `:R` relationship.
const EDGE_WRITES: &[&str] = &[
    "MATCH (h:Hub) CREATE (h)-[:R {k: $k, p: $v}]->(:End)",
    "MATCH (h:Hub) UNWIND $vs AS x CREATE (h)-[:R {k: $k, p: x}]->(:End)",
    "MATCH (h:Hub) UNWIND $rows AS r CREATE (h)-[:R {k: r.k, p: r.p}]->(:End)",
    "MATCH (h:Hub) UNWIND $vs AS x CREATE (h)-[r:R {k: $k}]->(:End) SET r.p = x",
    "MATCH (h:Hub) UNWIND $vs AS x CREATE (h)-[r:R {k: $k}]->(:End) SET r += {p: x}",
    "MATCH (h:Hub) UNWIND $vs AS x MERGE (h)-[r:R {k: $k}]->(:End) ON CREATE SET r.p = x",
    "MATCH (h:Hub) FOREACH (x IN $vs | CREATE (h)-[:R {k: $k, p: x}]->(:End))",
];

/// Queries that read every stored `(k, p)` back from the nodes.
const NODE_READS: &[&str] = &[
    "MATCH (n:W) RETURN n.k AS k, n.p AS p",
    "MATCH (n) WHERE n.k IS NOT NULL RETURN n.k AS k, n.p AS p",
    "MATCH (n:W) RETURN properties(n).k AS k, properties(n).p AS p",
    "MATCH (n:W) WITH properties(n) AS m RETURN m.k AS k, m.p AS p",
    "MATCH (n:W) WITH n AS m RETURN m.k AS k, m.p AS p",
    "MATCH (n:W) RETURN DISTINCT n.k AS k, n.p AS p",
    "MATCH (n:W) WITH n.k AS k, n.p AS p ORDER BY p RETURN k, p",
    "MATCH (n:W) WITH n.k AS k, collect(n.p) AS ps UNWIND ps AS p RETURN k, p",
    "MATCH (n:W) WITH collect(n) AS ns UNWIND ns AS n RETURN n.k AS k, n.p AS p",
    "MATCH (n:W) CALL { WITH n RETURN n.p AS p } RETURN n.k AS k, p",
    "MATCH (n:W) RETURN n.k AS k, [n.p][0] AS p",
    "MATCH (n:W) RETURN n.k AS k, coalesce(n.p, 1) AS p",
    "MATCH (n:W) RETURN n {.k, .p}.k AS k, n {.k, .p}.p AS p",
    "MATCH (:Hub)-[:HAS]->(n:W) RETURN n.k AS k, n.p AS p",
    "MATCH (:Hub)-[:HAS]->(n) RETURN n.k AS k, n.p AS p",
    "MATCH (:Hub)-[:HAS]->(n) RETURN properties(n).k AS k, properties(n).p AS p",
    "MATCH (:Hub)-[:HAS*1..1]->(n) RETURN n.k AS k, n.p AS p",
    "MATCH (:Hub)-[]->(n) WHERE n.k IS NOT NULL RETURN n.k AS k, n.p AS p",
    "MATCH (h:Hub) OPTIONAL MATCH (h)-[:HAS]->(n) RETURN n.k AS k, n.p AS p",
    "MATCH (n)<-[:HAS]-(:Hub) RETURN n.k AS k, n.p AS p",
    "MATCH (h:Hub) WITH [(h)-[:HAS]->(n) | [n.k, n.p]] AS xs UNWIND xs AS x RETURN x[0] AS k, x[1] AS p",
    "MATCH q = (:Hub)-[:HAS]->(:W) WITH nodes(q)[1] AS n RETURN n.k AS k, n.p AS p",
];

/// Statements that write something else and return every stored `(k, p)`: the
/// rows go through the mutation operators and back. Each is rolled back.
const NODE_MUTATING_READS: &[&str] = &[
    "MATCH (n:W) SET n.z = 1 RETURN n.k AS k, n.p AS p",
    "MATCH (n:W) SET n.z = 1 WITH n RETURN properties(n).k AS k, properties(n).p AS p",
    "MATCH (n:W) WITH n, n.k AS k, n.p AS p SET n.z = 1 RETURN k, p",
    "MATCH (n:W) WITH n.k AS k, n.p AS p CREATE (:Other {z: 1}) RETURN k, p",
    "MATCH (n:W) WITH n.k AS k, n.p AS p CREATE (o:Other {p: p}) RETURN k, o.p AS p",
    // One write route's nodes only: these plan or run their body per row.
    "MATCH (n:W) WHERE n.k STARTS WITH 'n-1-' MERGE (o:Other {k: n.k}) \
     ON CREATE SET o.p = n.p RETURN n.k AS k, o.p AS p",
    "MATCH (n:W) WHERE n.k STARTS WITH 'n-1-' CALL { WITH n SET n.z = 1 } \
     RETURN n.k AS k, n.p AS p",
    "MATCH (n:W) WHERE n.k STARTS WITH 'n-1-' FOREACH (i IN [1] | SET n.z = i) \
     RETURN n.k AS k, n.p AS p",
    "MATCH (n:W) REMOVE n.z RETURN n.k AS k, n.p AS p",
];

/// The same for the relationships.
const EDGE_MUTATING_READS: &[&str] = &[
    "MATCH ()-[r:R]->() SET r.z = 1 RETURN r.k AS k, r.p AS p",
    "MATCH ()-[r:R]->() WITH r, r.k AS k, r.p AS p SET r.z = 1 RETURN k, p",
    "MATCH ()-[r:R]->() CREATE (o:Other {p: r.p}) RETURN r.k AS k, o.p AS p",
];

/// Queries that read every stored `(k, p)` back from the relationships.
const EDGE_READS: &[&str] = &[
    "MATCH ()-[r:R]->() RETURN r.k AS k, r.p AS p",
    "MATCH ()-[r]->() WHERE r.k IS NOT NULL RETURN r.k AS k, r.p AS p",
    "MATCH ()-[r:R]->() RETURN properties(r).k AS k, properties(r).p AS p",
    "MATCH ()-[r:R]->() WITH r AS e RETURN e.k AS k, e.p AS p",
    "MATCH ()-[r:R]->() WITH collect(r) AS rs UNWIND rs AS r RETURN r.k AS k, r.p AS p",
    "MATCH (:Hub)-[rs:R*1..1]->() WITH rs[0] AS r RETURN r.k AS k, r.p AS p",
    "MATCH (:Hub)-[r:R]->(b) RETURN r.k AS k, r.p AS p, b AS b",
    "MATCH q = (:Hub)-[:R]->() WITH relationships(q)[0] AS r RETURN r.k AS k, r.p AS p",
];

/// What each key must hold, and which statement put it there.
type Expected = BTreeMap<String, (String, Value)>;

/// Run every write route over every value.
async fn write_all(
    db: &Uni,
    tag: &str,
    routes: &[&str],
    values: &[Value],
    expected: &mut Expected,
    changed: &mut Changed,
) -> Result<()> {
    let s = db.session();
    for (ri, route) in routes.iter().enumerate() {
        // One transaction per route: a commit per value dominated the run.
        let tx = s.tx().await?;
        let mut stored = Vec::with_capacity(values.len());
        let mut refused = None;
        for (vi, v) in values.iter().enumerate() {
            let k = format!("{tag}-{ri}-{vi}");
            let mut q = tx.execute_with(route);
            for (name, p) in route_params(v, &k) {
                q = q.param(name, p);
            }
            if let Err(e) = q.run().await {
                refused = Some(format!("{route}: {v:?} refused: {e}"));
                break;
            }
            stored.push((k, ((*route).to_owned(), v.clone())));
        }
        if let Some(refused) = refused {
            changed.0.push(refused);
            tx.rollback();
            continue;
        }
        tx.commit().await?;
        expected.extend(stored);
    }
    Ok(())
}

/// Compare what every read route returns with what was stored.
async fn read_all(
    db: &Uni,
    stage: &str,
    routes: &[&str],
    expected: &Expected,
    changed: &mut Changed,
) -> Result<()> {
    let s = db.session();
    for route in routes {
        // A transaction, rolled back, so a route may write.
        let tx = s.tx().await?;
        let ran = tx.query(route).await;
        tx.rollback();
        let rows = match ran {
            Ok(rows) => rows,
            Err(e) => {
                changed.0.push(format!("[{stage}] {route} failed: {e}"));
                continue;
            }
        };
        let mut got: HashMap<String, Value> = HashMap::new();
        for r in rows.rows() {
            if let (Some(Value::String(k)), Some(p)) = (r.value("k"), r.value("p")) {
                got.insert(k.clone(), p.clone());
            }
        }
        let only_first = route.contains("STARTS WITH 'n-1-'");
        for (k, (write, want)) in expected {
            if only_first && !k.starts_with("n-1-") {
                continue;
            }
            changed.check(&format!("[{stage}] {write} / {route}"), want, got.get(k));
        }
    }
    Ok(())
}

/// Every read route, plain and mutating, over the nodes and relationships.
async fn read_stage(
    db: &Uni,
    stage: &str,
    nodes: &Expected,
    edges: &Expected,
    changed: &mut Changed,
) -> Result<()> {
    read_all(db, stage, NODE_READS, nodes, changed).await?;
    read_all(db, stage, NODE_MUTATING_READS, nodes, changed).await?;
    read_all(db, stage, EDGE_READS, edges, changed).await?;
    read_all(db, stage, EDGE_MUTATING_READS, edges, changed).await
}

/// Link the hub to every `:W` node, so the traversal read routes reach them.
async fn link(db: &Uni) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute("MATCH (h:Hub), (n:W) CREATE (h)-[:HAS]->(n)")
        .await?;
    tx.commit().await?;
    Ok(())
}

/// What a run declares before it writes.
enum Declared {
    /// Nothing: the label and the relationship type are schemaless.
    Nothing,
    /// The label and the type, not the property `p`.
    LabelOnly,
    /// The property `p` too.
    Property(DataType),
}

/// Write `values` by every route, then read them back by every route before a
/// flush, after it, and after reopening the store.
async fn through_storage(
    declared: Declared,
    values: &[Value],
    changed: &mut Changed,
) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().context("utf-8 path")?.to_owned();
    let db = Uni::open(&path).build().await?;
    let what = match &declared {
        Declared::Nothing => "schemaless".to_owned(),
        Declared::LabelOnly => "undeclared property".to_owned(),
        Declared::Property(ty) => format!("{ty:?}"),
    };
    if !matches!(declared, Declared::Nothing) {
        let mut label = db
            .schema()
            .label("W")
            .property_nullable("k", DataType::String);
        if let Declared::Property(ty) = &declared {
            label = label.property_nullable("p", ty.clone());
        }
        let mut edge = label
            .done()
            .edge_type("R", &["Hub"], &["End"])
            .property_nullable("k", DataType::String);
        if let Declared::Property(ty) = &declared {
            edge = edge.property_nullable("p", ty.clone());
        }
        let mut schema = edge.done();
        // The labels a route writes through, so they accept what `p` does.
        if let Declared::Property(ty) = &declared {
            for through in ["Tmp", "Other"] {
                schema = schema
                    .label(through)
                    .property_nullable("p", ty.clone())
                    .done();
            }
        }
        schema.label("Hub").done().label("End").apply().await?;
    }
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Hub)").await?;
    tx.commit().await?;

    let mut nodes = Expected::new();
    let mut edges = Expected::new();
    write_all(&db, "n", NODE_WRITES, values, &mut nodes, changed).await?;
    // A `MERGE` on NaN never matches, itself included, but still creates.
    write_all(&db, "m", MERGE_WRITES, values, &mut nodes, changed).await?;
    write_all(&db, "e", EDGE_WRITES, values, &mut edges, changed).await?;
    // The host's own batch insert, which takes a declared label.
    if !matches!(declared, Declared::Nothing) {
        let tx = db.session().tx().await?;
        let batch: Vec<_> = values
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let k = format!("bulk-{i}");
                nodes.insert(k.clone(), ("bulk_insert_vertices".to_owned(), v.clone()));
                HashMap::from([("k".to_owned(), text(&k)), ("p".to_owned(), v.clone())])
            })
            .collect();
        tx.bulk_insert_vertices("W", batch).await?;
        tx.commit().await?;
    }
    link(&db).await?;

    let stage = format!("{what}, unflushed");
    read_stage(&db, &stage, &nodes, &edges, changed).await?;
    db.flush().await?;
    let stage = format!("{what}, flushed");
    read_stage(&db, &stage, &nodes, &edges, changed).await?;
    db.shutdown().await?;
    let db = Uni::open(&path).build().await?;
    let stage = format!("{what}, reopened");
    read_stage(&db, &stage, &nodes, &edges, changed).await?;
    Ok(())
}

/// A property of a label nothing declares keeps every value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_property_keeps_the_value() -> Result<()> {
    let mut changed = Changed::default();
    let values: Vec<Value> = awkward().into_iter().filter(storable).collect();
    through_storage(Declared::Nothing, &values, &mut changed).await?;
    changed.finish();
    Ok(())
}

/// An undeclared property keeps every value, by every write and read route.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn undeclared_property_keeps_the_value() -> Result<()> {
    let mut changed = Changed::default();
    let values: Vec<Value> = awkward().into_iter().filter(storable).collect();
    through_storage(Declared::LabelOnly, &values, &mut changed).await?;
    changed.finish();
    Ok(())
}

/// A property declared to hold any value keeps every value, maps included.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn declared_any_property_keeps_the_value() -> Result<()> {
    let mut changed = Changed::default();
    through_storage(
        Declared::Property(DataType::CypherValue),
        &awkward(),
        &mut changed,
    )
    .await?;
    changed.finish();
    Ok(())
}

/// A declared property keeps every value its type admits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn declared_property_keeps_the_value() -> Result<()> {
    let strings: Vec<Value> = AWKWARD_STRINGS.iter().map(|s| text(s)).collect();
    let string_lists = vec![
        Value::List(strings.clone()),
        Value::List(vec![text("[1]")]),
        Value::List(vec![]),
    ];
    let mut changed = Changed::default();
    through_storage(Declared::Property(DataType::String), &strings, &mut changed).await?;
    through_storage(
        Declared::Property(DataType::List(Box::new(DataType::String))),
        &string_lists,
        &mut changed,
    )
    .await?;
    through_storage(
        Declared::Property(DataType::List(Box::new(DataType::Int64))),
        &[ints(&[2, 5]), ints(&[0, 1]), ints(&[256, 5]), ints(&[])],
        &mut changed,
    )
    .await?;
    through_storage(
        Declared::Property(DataType::Bytes),
        &[
            Value::Bytes(vec![2, 5]),
            Value::Bytes(vec![0]),
            Value::Bytes(b"[1]".to_vec()),
        ],
        &mut changed,
    )
    .await?;
    through_storage(
        Declared::Property(DataType::Time),
        &[
            Value::Temporal(TemporalValue::LocalTime {
                nanos_since_midnight: 43_200_000_000_001,
            }),
            Value::Temporal(TemporalValue::Time {
                nanos_since_midnight: 1,
                offset_seconds: -3600,
            }),
        ],
        &mut changed,
    )
    .await?;
    through_storage(
        Declared::Property(DataType::DateTime),
        &[
            Value::Temporal(TemporalValue::LocalDateTime {
                nanos_since_epoch: -1,
            }),
            Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: 1,
                offset_seconds: 3600,
                timezone_name: Some("Europe/Paris".to_owned()),
            }),
        ],
        &mut changed,
    )
    .await?;
    changed.finish();
    Ok(())
}

// ---------------------------------------------------------------------------
// Text that reads as JSON is text to every operator
// ---------------------------------------------------------------------------

/// `(value, expression over `x`, what it is)`.
fn text_expressions() -> Vec<(&'static str, &'static str, Value)> {
    let b = Value::Bool;
    vec![
        ("[1,2]", "reverse(x)", text("]2,1[")),
        ("[1,2]", "size(x)", Value::Int(5)),
        ("{\"a\":1}", "size(x)", Value::Int(7)),
        ("\"ab\"", "size(x)", Value::Int(4)),
        ("\"ab\"", "toUpper(x)", text("\"AB\"")),
        ("\"ab\"", "toLower(x)", text("\"ab\"")),
        ("\"ab\"", "toString(x)", text("\"ab\"")),
        ("\"ab\"", "trim(x)", text("\"ab\"")),
        ("\"ab\"", "left(x, 1)", text("\"")),
        ("[1,2]", "right(x, 1)", text("]")),
        ("[1,2]", "substring(x, 1, 1)", text("1")),
        ("[1,2]", "replace(x, ',', ';')", text("[1;2]")),
        (
            "[1,2]",
            "split(x, ',')",
            Value::List(vec![text("[1"), text("2]")]),
        ),
        ("[1,2]", "x + 'a'", text("[1,2]a")),
        ("[1,2]", "'a' + x", text("a[1,2]")),
        ("[1,2]", "x STARTS WITH '['", b(true)),
        ("[1,2]", "x ENDS WITH ']'", b(true)),
        ("[1,2]", "x CONTAINS ','", b(true)),
        ("[1,2]", "x = '[1,2]'", b(true)),
        ("[1,2]", "x = [1, 2]", b(false)),
        ("[1,2]", "x <> [1, 2]", b(true)),
        ("\"ab\"", "x = 'ab'", b(false)),
        ("\"ab\"", "x < 'ab'", b(true)),
        ("[10]", "x < '[9]'", b(true)),
        ("[1,2]", "x IN ['[1,2]']", b(true)),
        ("[1,2]", "x IN [[1, 2]]", b(false)),
        ("[1,2]", "x IN ['[1,2]', 7]", b(true)),
        ("\"ab\"", "x IN ['ab', 'cd']", b(false)),
        ("\"ab\"", "'ab' IN [x]", b(false)),
        ("{\"a\":1}", "x = {a: 1}", b(false)),
        ("123", "x = 123", b(false)),
        ("123", "x IN [123, 'z']", b(false)),
        ("123", "x + 1", text("1231")),
        ("123", "toInteger(x)", Value::Int(123)),
        ("true", "x = true", b(false)),
        ("null", "x IS NULL", b(false)),
        ("null", "coalesce(x, 1)", text("null")),
        ("{\"Date\":{\"days_since_epoch\":1}}", "x < 'a'", b(false)),
        (
            "{\"Date\":{\"days_since_epoch\":1}}",
            "x < date('2020-01-01')",
            Value::Null,
        ),
        (
            "\"b\"",
            "[y IN [x, 'a'] | y]",
            Value::List(vec![text("\"b\""), text("a")]),
        ),
        ("\"b\"", "head([x, 1])", text("\"b\"")),
        ("\"b\"", "CASE x WHEN 'b' THEN 1 ELSE 2 END", Value::Int(2)),
        ("\"b\"", "{k: x}", map([("k", text("\"b\""))])),
    ]
}

/// Every function and operator reads JSON-looking text as text, whichever way
/// the text reached it.
#[tokio::test]
async fn operators_read_json_looking_text_as_text() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("D")
        .property_nullable("p", DataType::String)
        .apply()
        .await?;
    let s = db.session();
    let mut changed = Changed::default();
    let sources = [
        "WITH $v AS x",
        "UNWIND $vs AS x WITH x",
        "UNWIND [$v, 1] AS x WITH x LIMIT 1",
        "MATCH (n:D {k: $v}) WITH n.p AS x",
        "MATCH (n:S {k: $v}) WITH n.p AS x",
        "MATCH ()-[r:T {k: $v}]->() WITH r.p AS x",
    ];
    let cases = text_expressions();
    let mut seen = std::collections::BTreeSet::new();
    for (v, _, _) in &cases {
        if !seen.insert(*v) {
            continue;
        }
        let tx = s.tx().await?;
        tx.execute_with("CREATE (:D {k: $v, p: $v})-[:T {k: $v, p: $v}]->(:S {k: $v, p: $v})")
            .param("v", text(v))
            .run()
            .await?;
        tx.commit().await?;
    }
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for source in sources {
            for (v, expr, want) in &cases {
                let q = format!("{source} RETURN {expr} AS r");
                let got = s
                    .query_with(&q)
                    .param("v", text(v))
                    .param("vs", Value::List(vec![text(v)]))
                    .fetch_all()
                    .await;
                let route = format!("{q} [x = {v}, flushed: {flushed}]");
                match got {
                    Ok(rows) => {
                        changed.check(&route, want, rows.rows().first().and_then(|r| r.value("r")));
                    }
                    Err(e) => changed.0.push(format!("{route} failed: {e}")),
                }
            }
        }
        // The same expressions with the text written as a literal, which the
        // planner may fold.
        for (v, expr, want) in &cases {
            // No expression names anything else with an `x` in it.
            let q = format!("RETURN {} AS r", expr.replace('x', &format!("'{v}'")));
            match s.query(&q).await {
                Ok(rows) => {
                    changed.check(&q, want, rows.rows().first().and_then(|r| r.value("r")));
                }
                Err(e) => changed.0.push(format!("{q} failed: {e}")),
            }
        }
    }
    changed.finish();
    Ok(())
}

/// Sorting, grouping, joining and aggregating keep `'"x"'` apart from `'x'`
/// and `'[1]'` apart from `[1]`.
#[tokio::test]
async fn keys_keep_json_looking_text_apart() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    let mut changed = Changed::default();
    let strings = |xs: &[&str]| Value::List(xs.iter().map(|x| text(x)).collect());
    let xs = Value::List(vec![
        text("\"x\""),
        text("x"),
        text("[1]"),
        ints(&[1]),
        text("1"),
        Value::Int(1),
        text("true"),
        Value::Bool(true),
    ]);
    let cases = [
        (
            "UNWIND $xs AS x WITH DISTINCT x RETURN count(*) AS r",
            Value::Int(8),
        ),
        (
            "UNWIND $xs AS x RETURN count(DISTINCT x) AS r",
            Value::Int(8),
        ),
        (
            "UNWIND $xs AS x WITH x, count(*) AS c RETURN count(*) AS r",
            Value::Int(8),
        ),
        (
            "UNWIND $xs AS x RETURN size(collect(DISTINCT x)) AS r",
            Value::Int(8),
        ),
        (
            "UNWIND $xs AS a UNWIND $xs AS b WITH a, b WHERE a = b RETURN count(*) AS r",
            Value::Int(8),
        ),
        (
            "UNWIND $xs AS x WITH x WHERE x IN $xs RETURN count(*) AS r",
            Value::Int(8),
        ),
        (
            "UNWIND ['[9]', '[10]', 'a', '\"b\"'] AS x WITH x ORDER BY x RETURN collect(x) AS r",
            strings(&["\"b\"", "[10]", "[9]", "a"]),
        ),
        (
            "UNWIND $ys AS x WITH x ORDER BY x DESC RETURN collect(x) AS r",
            strings(&["a", "[9]", "[10]", "\"b\""]),
        ),
        ("UNWIND $ys AS x RETURN min(x) AS r", text("\"b\"")),
        ("UNWIND $ys AS x RETURN max(x) AS r", text("a")),
        (
            "UNWIND ['[9]', '[10]'] AS x RETURN max(x) AS r",
            text("[9]"),
        ),
    ];
    for (q, want) in cases {
        let rows = s
            .query_with(q)
            .param("xs", xs.clone())
            .param("ys", strings(&["[9]", "[10]", "a", "\"b\""]))
            .fetch_all()
            .await;
        match rows {
            Ok(rows) => changed.check(q, &want, rows.rows().first().and_then(|r| r.value("r"))),
            Err(e) => changed.0.push(format!("{q} failed: {e}")),
        }
    }
    changed.finish();
    Ok(())
}

/// `MERGE` and `WHERE` find exactly the node that holds the value, and a
/// second `MERGE` creates nothing.
#[tokio::test]
async fn merge_and_match_find_the_stored_value() -> Result<()> {
    let mut changed = Changed::default();
    for declared in [None, Some(DataType::String), Some(DataType::CypherValue)] {
        for flushed in [false, true] {
            let db = Uni::in_memory().build().await?;
            if let Some(ty) = &declared {
                db.schema()
                    .label("M")
                    .property_nullable("p", ty.clone())
                    .apply()
                    .await?;
            }
            let s = db.session();
            // NaN equals nothing, and an empty map or list is covered above.
            let values: Vec<Value> = if declared == Some(DataType::String) {
                AWKWARD_STRINGS.iter().map(|x| text(x)).collect()
            } else {
                awkward()
                    .into_iter()
                    .filter(|v| declared.is_some() || storable(v))
                    .filter(|v| !matches!(v, Value::Float(f) if f.is_nan()))
                    // A list or map holding null never equals itself.
                    .filter(|v| !format!("{v:?}").contains("Null"))
                    // `1.0` equals no other value here, but `-0.0` equals 0.
                    .filter(|v| !matches!(v, Value::Float(f) if *f == 0.0))
                    .collect()
            };
            for (i, v) in values.iter().enumerate() {
                let tx = s.tx().await?;
                tx.execute_with("CREATE (:M {p: $v, k: $k})")
                    .param("v", v.clone())
                    .param("k", Value::Int(i as i64))
                    .run()
                    .await?;
                tx.commit().await?;
            }
            if flushed {
                db.flush().await?;
            }
            let what = format!("declared: {declared:?}, flushed: {flushed}");
            for (i, v) in values.iter().enumerate() {
                for q in [
                    "MATCH (n:M) WHERE n.p = $v RETURN collect(n.k) AS r",
                    "MATCH (n:M {p: $v}) RETURN collect(n.k) AS r",
                    "MATCH (n:M) WHERE n.p IN $vs RETURN collect(n.k) AS r",
                    "UNWIND $vs AS x MATCH (n:M) WHERE n.p = x RETURN collect(n.k) AS r",
                    "UNWIND $vs AS x MATCH (n:M {p: x}) RETURN collect(n.k) AS r",
                ] {
                    let rows = s
                        .query_with(q)
                        .param("v", v.clone())
                        .param("vs", Value::List(vec![v.clone()]))
                        .fetch_all()
                        .await;
                    let route = format!("[{what}] {q} with {v:?}");
                    match rows {
                        Ok(rows) => changed.check(
                            &route,
                            &ints(&[i as i64]),
                            rows.rows().first().and_then(|r| r.value("r")),
                        ),
                        Err(e) => changed.0.push(format!("{route} failed: {e}")),
                    }
                }
                for q in ["MERGE (n:M {p: $v})", "UNWIND $vs AS x MERGE (n:M {p: x})"] {
                    let tx = s.tx().await?;
                    let ran = tx
                        .execute_with(q)
                        .param("v", v.clone())
                        .param("vs", Value::List(vec![v.clone()]))
                        .run()
                        .await;
                    let route = format!("[{what}] {q} with {v:?}");
                    match ran {
                        Ok(_) => {
                            let n = tx.query("MATCH (n:M) RETURN count(n) AS r").await?;
                            changed.check(
                                &route,
                                &Value::Int(values.len() as i64),
                                n.rows().first().and_then(|r| r.value("r")),
                            );
                        }
                        Err(e) => changed.0.push(format!("{route} failed: {e}")),
                    }
                    tx.rollback();
                }
            }
        }
    }
    changed.finish();
    Ok(())
}

/// A temporal value that a subquery returned is stored as itself, so the
/// predicate that finds a directly stored one finds it. It was stored as a map
/// of its parts, which equals no datetime.
#[tokio::test]
async fn a_temporal_value_stored_through_a_subquery_is_found() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let literals = [
        "datetime('2020-01-02T03:04:05Z')",
        "datetime('2020-01-02T03:04:05[Europe/Paris]')",
        "localdatetime('2020-01-02T03:04:05')",
        "time('03:04:05+02:00')",
        "localtime('03:04:05')",
        "date('2020-01-02')",
        "duration('P1DT2H')",
    ];
    let tx = db.session().tx().await?;
    for (i, literal) in literals.iter().enumerate() {
        tx.execute(&format!(
            "WITH {literal} AS x CALL {{ WITH x RETURN x AS y }} \
             CREATE (:Via {{k: {i}, t: y}}), (:Direct {{k: {i}, t: x}})"
        ))
        .await?;
    }
    tx.commit().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for (i, literal) in literals.iter().enumerate() {
            for (q, want) in [
                (
                    format!("MATCH (d:Via {{k: {i}}}) WHERE d.t = {literal} RETURN count(d) AS r"),
                    1,
                ),
                (
                    format!(
                        "MATCH (d:Via {{k: {i}}}), (e:Direct {{k: {i}}}) \
                         WHERE d.t = e.t RETURN count(*) AS r"
                    ),
                    1,
                ),
            ] {
                let rows = db.session().query(&q).await?;
                assert_eq!(
                    rows.rows()[0].get::<i64>("r")?,
                    want,
                    "{q} (flushed: {flushed})"
                );
            }
        }
    }
    Ok(())
}
