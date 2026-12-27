// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The value-transport oracle for lists large enough to be interned.
//!
//! A `collect()` whose encoding reaches 1 KiB does not travel as its bytes: a
//! short reference into the running query's memory does. A subquery's memory
//! ended with the subquery, so a list that `CALL { }` returned came out as the
//! bytes of its reference, `size()` and `reduce()` read those, and `CREATE`
//! stored them in place of the list (#372).
//!
//! As in [`super::value_transport`], the oracle is the value that went in. Each
//! way of producing the list is crossed with each way of using it and each
//! write clause.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use arrow_array::{Array, ArrayRef, LargeBinaryArray, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use datafusion::scalar::ScalarValue;
use uni_common::cypher_value_codec as codec;
use uni_db::common::TemporalValue;
use uni_db::{DataType, Uni, Value};
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::aggregate::{AggSignature, AggregatePluginFn, PluginAccumulator};
use uni_plugin::traits::procedure::{
    NamedArgType, ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};
use uni_plugin::traits::window::{WindowFrame, WindowPluginFn, WindowSignature};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

use super::value_transport::{Changed, ints, map, storable, text};

/// Lists on both sides of the interning threshold, and every element type that
/// reaches it differently.
fn lists() -> Vec<Vec<Value>> {
    let long = |c: &str| text(&c.repeat(120));
    vec![
        // 8 encode below the threshold, 9 above it.
        vec![long("@"); 8],
        vec![long("@"); 9],
        (0..400).map(Value::Int).collect(),
        (0..300).map(|i| Value::Float(f64::from(i) + 0.5)).collect(),
        // One element is enough.
        vec![text(&"[1,2]".repeat(400))],
        vec![Value::Bytes(vec![15; 2000])],
        (0..200)
            .map(|i| {
                Value::Temporal(TemporalValue::Date {
                    days_since_epoch: i,
                })
            })
            .collect(),
        // No property holds these, but a query does.
        vec![
            map([("a", text(&"x".repeat(1100)))]),
            map([("b", ints(&[2, 5]))]),
        ],
        vec![ints(&(0..400).collect::<Vec<_>>()), ints(&[])],
    ]
}

/// Clauses that bind `xs` to the list `$data`, each in one row.
const PRODUCERS: &[&str] = &[
    "UNWIND $data AS x WITH collect(x) AS xs",
    "UNWIND $data AS x WITH 1 AS g, x WITH g, collect(x) AS xs",
    "UNWIND [1] AS p CALL { WITH p UNWIND $data AS x RETURN collect(x) AS xs }",
    "CALL { UNWIND $data AS x RETURN collect(x) AS xs }",
    "UNWIND [1] AS p CALL { WITH p CALL { WITH p UNWIND $data AS x RETURN collect(x) AS ys } \
     RETURN ys AS xs }",
    // Into the body and out again.
    "UNWIND $data AS x WITH collect(x) AS ys CALL { WITH ys RETURN ys AS xs }",
    "UNWIND $data AS x WITH collect(x) AS ys CALL { WITH ys UNWIND ys AS y RETURN collect(y) AS xs }",
    // Inside a map and inside a list.
    "UNWIND [1] AS p CALL { WITH p UNWIND $data AS x RETURN {l: collect(x)} AS m } WITH m.l AS xs",
    "UNWIND [1] AS p CALL { WITH p UNWIND $data AS x RETURN [collect(x)] AS l } WITH l[0] AS xs",
    "UNWIND [1] AS p WITH COLLECT { UNWIND $data AS x RETURN x } AS xs",
    "UNWIND [1] AS p WITH COLLECT { UNWIND $data AS x RETURN collect(x) } AS l WITH l[0] AS xs",
    "UNWIND [1] AS p CALL { WITH p UNWIND $data AS x RETURN collect(x) AS xs \
     UNION UNWIND $data AS x RETURN collect(x) AS xs }",
    "CALL { UNWIND $data AS x RETURN collect(x) AS xs UNION ALL \
     UNWIND $data AS x RETURN collect(x) AS xs } WITH xs LIMIT 1",
];

/// Uses of `xs`, each with what it must answer for the list `$data`.
fn uses(data: &[Value]) -> Vec<(&'static str, Value)> {
    let list = Value::List(data.to_vec());
    let n = Value::Int(data.len() as i64);
    vec![
        ("RETURN xs AS r", list.clone()),
        ("RETURN size(xs) AS r", n.clone()),
        ("RETURN reduce(a = 0, y IN xs | a + 1) AS r", n.clone()),
        ("RETURN [y IN xs | y] AS r", list.clone()),
        ("RETURN head(xs) AS r", data[0].clone()),
        ("RETURN xs[0] AS r", data[0].clone()),
        ("RETURN last(xs) AS r", data[data.len() - 1].clone()),
        ("RETURN size(tail(xs)) + 1 AS r", n.clone()),
        ("RETURN size(reverse(xs)) AS r", n.clone()),
        ("RETURN xs + [] AS r", list.clone()),
        ("RETURN coalesce(null, xs) AS r", list.clone()),
        (
            "RETURN CASE WHEN true THEN xs ELSE null END AS r",
            list.clone(),
        ),
        ("RETURN {m: xs}.m AS r", list.clone()),
        ("RETURN {m: xs} AS r", map([("m", list.clone())])),
        ("RETURN [xs] AS r", Value::List(vec![list.clone()])),
        ("RETURN [xs, 1][0] AS r", list.clone()),
        ("RETURN xs = $data AS r", Value::Bool(true)),
        ("RETURN xs <> $data AS r", Value::Bool(false)),
        ("RETURN xs IN [$data] AS r", Value::Bool(true)),
        ("RETURN $data[0] IN xs AS r", Value::Bool(true)),
        (
            "RETURN any(y IN xs WHERE y = $data[0]) AS r",
            Value::Bool(true),
        ),
        ("RETURN xs IS NULL AS r", Value::Bool(false)),
        ("UNWIND xs AS y RETURN collect(y) AS r", list.clone()),
        ("UNWIND xs AS y RETURN count(y) AS r", n.clone()),
        ("WITH xs WHERE size(xs) > 0 RETURN xs AS r", list.clone()),
        ("WITH xs ORDER BY xs RETURN xs AS r", list.clone()),
        ("RETURN DISTINCT xs AS r", list.clone()),
        ("RETURN xs AS r, count(*) AS c", list.clone()),
        ("RETURN max(xs) AS r", list.clone()),
        ("RETURN COUNT { UNWIND xs AS y RETURN y } AS r", n.clone()),
        (
            "RETURN EXISTS { UNWIND xs AS y RETURN y } AS r",
            Value::Bool(true),
        ),
        (
            "RETURN size(COLLECT { UNWIND xs AS y RETURN y }) AS r",
            n.clone(),
        ),
        ("CALL { WITH xs RETURN size(xs) AS s } RETURN s AS r", n),
        ("CALL { WITH xs RETURN xs AS ys } RETURN ys AS r", list),
        // Three copies of the row are one list to DISTINCT and grouping.
        (
            "UNWIND [1, 2, 3] AS i WITH DISTINCT xs RETURN count(*) AS r",
            Value::Int(1),
        ),
        (
            "UNWIND [1, 2, 3] AS i RETURN count(DISTINCT xs) AS r",
            Value::Int(1),
        ),
    ]
}

/// The value `r` of the first row of `q`.
async fn first(db: &Uni, q: &str, params: &[(&str, Value)]) -> Result<Option<Value>> {
    let session = db.session();
    let mut query = session.query_with(q);
    for (name, value) in params {
        query = query.param(*name, value.clone());
    }
    let rows = query.fetch_all().await?;
    Ok(rows.rows().first().and_then(|r| r.value("r")).cloned())
}

/// `v` for a failure message: its type and size, not a kilobyte of `@`.
fn brief(v: &Value) -> String {
    let full = format!("{v:?}");
    let head: String = full.chars().take(60).collect();
    format!("{head}.. ({} chars)", full.len())
}

fn check(changed: &mut Changed, route: &str, want: &Value, got: Result<Option<Value>>) {
    let mut one = Changed::default();
    match got {
        Ok(got) => {
            one.check(route, want, got.as_ref());
            if !one.0.is_empty() {
                changed.0.push(format!(
                    "{route}: want {}, got {}",
                    brief(want),
                    got.as_ref().map_or("no row".to_owned(), brief)
                ));
            }
        }
        Err(e) => changed.0.push(format!("{route} failed: {e:#}")),
    }
}

/// Every use of a large list answers as it does for a small one, whichever
/// clause or subquery made the list.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_list_is_itself_to_every_use() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let mut changed = Changed::default();
    for data in lists() {
        let params = [("data", Value::List(data.clone()))];
        for producer in PRODUCERS {
            for (use_, want) in uses(&data) {
                let q = format!("{producer} {use_}");
                let got = first(&db, &q, &params).await;
                let route = format!("{q} [{} x {}]", data.len(), brief(&data[0]));
                check(&mut changed, &route, &want, got);
            }
        }
    }
    changed.finish();
    Ok(())
}

/// Two equal lists are one key to every operator that groups, joins or looks up
/// by a value's bytes, on either side of the interning threshold.
///
/// Each `collect()` interned its own list, so equal lists had different
/// references, and an operator that compares bytes kept them apart:
/// `RETURN DISTINCT` gave two rows, and `RETURN xs, count(*)` two groups.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn equal_lists_are_one_key() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let mut changed = Changed::default();
    let apart = [
        "UNWIND [1, 2] AS g UNWIND $data AS x WITH g, collect(x) AS xs",
        "UNWIND [1, 2] AS g CALL { WITH g UNWIND $data AS x RETURN collect(x) AS xs }",
        // One collected, one written in place.
        "UNWIND [1, 2] AS g UNWIND $data AS x WITH g, collect(x) AS ys \
         WITH g, CASE g WHEN 1 THEN ys ELSE $data END AS xs",
        // The list inside a map and inside a list.
        "UNWIND [1, 2] AS g UNWIND $data AS x WITH g, {l: collect(x)} AS xs",
        "UNWIND [1, 2] AS g UNWIND $data AS x WITH g, [collect(x), 1] AS xs",
    ];
    let mut all = lists();
    all.push(vec![Value::Int(1), Value::Int(2)]);
    all.push(vec![text("a"), text("b")]);
    for data in all {
        let params = [("data", Value::List(data.clone()))];
        for producer in apart {
            for (use_, want) in [
                ("RETURN count(*) AS r", 2),
                ("WITH DISTINCT xs RETURN count(*) AS r", 1),
                ("RETURN count(DISTINCT xs) AS r", 1),
                ("RETURN size(collect(DISTINCT xs)) AS r", 1),
                ("WITH xs, count(*) AS c RETURN c AS r", 2),
                ("WITH xs, count(*) AS c RETURN count(*) AS r", 1),
                ("WITH xs, min(g) AS a, max(g) AS b RETURN b - a AS r", 1),
                ("WITH count(*) OVER (PARTITION BY xs) AS c RETURN c AS r", 2),
                ("WITH count(DISTINCT xs) OVER () AS c RETURN c AS r", 1),
                (
                    "WITH min(DISTINCT xs) AS m, collect(xs) AS l RETURN size([x IN l WHERE x = m]) AS r",
                    2,
                ),
                (
                    "WITH max(DISTINCT xs) AS m, collect(xs) AS l RETURN size([x IN l WHERE x = m]) AS r",
                    2,
                ),
                (
                    "WITH collect(xs) AS all_xs UNWIND all_xs AS a UNWIND all_xs AS b \
                     WITH a, b WHERE a = b RETURN count(*) AS r",
                    4,
                ),
                (
                    "WITH collect(xs) AS all_xs UNWIND all_xs AS a WITH a, all_xs \
                     WHERE a IN all_xs RETURN count(*) AS r",
                    2,
                ),
                // Ties: `g` decides, so the lists compare equal.
                ("WITH g, xs ORDER BY xs, g DESC RETURN g AS r", 2),
            ] {
                let q = format!("{producer} {use_}");
                let route = format!("{q} [{} elements]", data.len());
                let got = first(&db, &q, &params).await;
                check(&mut changed, &route, &Value::Int(want), got);
            }
        }
        for union in [
            "UNWIND $data AS x RETURN collect(x) AS xs UNION UNWIND $data AS x RETURN collect(x) AS xs",
            "UNWIND $data AS x RETURN collect(x) AS xs UNION RETURN $data AS xs",
        ] {
            let q = format!("CALL {{ {union} }} RETURN count(*) AS r");
            check(
                &mut changed,
                &q,
                &Value::Int(1),
                first(&db, &q, &params).await,
            );
            let rows = db
                .session()
                .query_with(union)
                .param("data", Value::List(data.clone()))
                .fetch_all()
                .await?;
            check(
                &mut changed,
                union,
                &Value::Int(1),
                Ok(Some(Value::Int(rows.rows().len() as i64))),
            );
        }
    }

    // Equality is by value: `1` is `1.0` and `0.0` is `-0.0`, a different list
    // is a different key.
    for (n, below) in [(3, true), (500, false)] {
        for (element, want) in [
            ("CASE g WHEN 1 THEN i ELSE toFloat(i) END", 1),
            ("CASE g WHEN 1 THEN i * 0.0 ELSE i * -0.0 END", 1),
            ("CASE g WHEN 1 THEN 0.0 / 0.0 ELSE -(0.0 / 0.0) END", 1),
            ("i + g", 2),
            ("CASE g WHEN 1 THEN i ELSE toString(i) END", 2),
        ] {
            for use_ in [
                "RETURN count(DISTINCT xs) AS r",
                "WITH DISTINCT xs RETURN count(*) AS r",
                "WITH xs, count(*) AS c RETURN count(*) AS r",
            ] {
                let q = format!(
                    "UNWIND [1, 2] AS g UNWIND range(1, {n}) AS i \
                     WITH g, collect({element}) AS xs {use_}"
                );
                let route = format!("{q} [below the threshold: {below}]");
                check(
                    &mut changed,
                    &route,
                    &Value::Int(want),
                    first(&db, &q, &[]).await,
                );
            }
        }
    }
    changed.finish();
    Ok(())
}

/// `MERGE` on a large list finds the node that holds it.
#[tokio::test]
async fn merge_finds_a_large_list() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let mut changed = Changed::default();
    let lists: Vec<Vec<Value>> = lists()
        .into_iter()
        .filter(|l| storable(&Value::List(l.clone())))
        .collect();
    let session = db.session();
    for flushed in [false, true] {
        for data in &lists {
            for producer in PRODUCERS {
                let tx = session.tx().await?;
                tx.execute_with(&format!("{producer} MERGE (:M {{v: xs}})"))
                    .param("data", Value::List(data.clone()))
                    .run()
                    .await?;
                tx.commit().await?;
            }
        }
        let route = format!("MERGE from every producer (flushed: {flushed})");
        let got = first(&db, "MATCH (n:M) RETURN count(n) AS r", &[]).await;
        check(&mut changed, &route, &Value::Int(lists.len() as i64), got);
        db.flush().await?;
    }
    changed.finish();
    Ok(())
}

/// Statements that store `xs` as `v` of the `:T` node or `:E` relationship
/// keyed `$k`.
const WRITES: &[&str] = &[
    "CREATE (:T {k: $k, v: xs})",
    "CREATE (n:T {k: $k}) SET n.v = xs",
    "CREATE (n:T {k: $k}) SET n += {v: xs}",
    "MERGE (n:T {k: $k}) ON CREATE SET n.v = xs",
    "MERGE (:T {k: $k, v: xs})",
    "FOREACH (y IN [xs] | CREATE (:T {k: $k, v: y}))",
    "CALL { WITH xs CREATE (:T {k: $k, v: xs}) }",
    "WITH {k: $k, v: xs} AS m CREATE (n:T) SET n = m",
    "CREATE (:A)-[:E {k: $k, v: xs}]->(:B)",
    "CREATE (:A)-[r:E {k: $k}]->(:B) SET r.v = xs",
];

/// A large list is stored as the list, by every write clause and from every
/// producer, and read back before a flush, after it and after a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_list_is_stored_as_itself() -> Result<()> {
    let mut changed = Changed::default();
    for declared in [false, true] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().to_str().context("utf-8 path")?.to_owned();
        let db = Uni::open(&path).build().await?;
        // A declared list of strings takes the string lists; the rest go to a
        // property that takes any value.
        let lists: Vec<Vec<Value>> = lists()
            .into_iter()
            .filter(|l| storable(&Value::List(l.clone())))
            .filter(|l| !declared || matches!(l[0], Value::String(_)))
            .collect();
        if declared {
            let strings = DataType::List(Box::new(DataType::String));
            db.schema()
                .label("T")
                .property_nullable("k", DataType::String)
                .property_nullable("v", strings.clone())
                .done()
                .label("A")
                .done()
                .label("B")
                .done()
                .edge_type("E", &["A"], &["B"])
                .property_nullable("k", DataType::String)
                .property_nullable("v", strings)
                .apply()
                .await?;
        }
        let mut expected: HashMap<String, (String, Value)> = HashMap::new();
        let session = db.session();
        for (li, data) in lists.iter().enumerate() {
            for (pi, producer) in PRODUCERS.iter().enumerate() {
                let tx = session.tx().await?;
                for (wi, write) in WRITES.iter().enumerate() {
                    let k = format!("{li}-{pi}-{wi}");
                    let q = format!("{producer} {write}");
                    let ran = tx
                        .execute_with(&q)
                        .param("data", Value::List(data.clone()))
                        .param("k", text(&k))
                        .run()
                        .await;
                    match ran {
                        Ok(_) => {
                            expected.insert(k, (q, Value::List(data.clone())));
                        }
                        Err(e) => changed.0.push(format!("{q} refused: {e}")),
                    }
                }
                tx.commit().await?;
            }
        }
        drop(session);

        let mut db = db;
        for stage in ["unflushed", "flushed", "reopened"] {
            match stage {
                "flushed" => db.flush().await?,
                "reopened" => {
                    db.shutdown().await?;
                    db = Uni::open(&path).build().await?;
                }
                _ => {}
            }
            let mut found: HashMap<String, Value> = HashMap::new();
            for q in [
                "MATCH (n:T) RETURN n.k AS k, n.v AS v",
                "MATCH ()-[r:E]->() RETURN r.k AS k, r.v AS v",
            ] {
                for row in db.session().query(q).await?.rows() {
                    if let (Some(Value::String(k)), Some(v)) = (row.value("k"), row.value("v")) {
                        found.insert(k.clone(), v.clone());
                    }
                }
            }
            for (k, (q, want)) in &expected {
                let route = format!("[declared: {declared}, {stage}] {q}");
                check(&mut changed, &route, want, Ok(found.get(k).cloned()));
            }
        }
    }
    changed.finish();
    Ok(())
}

// ---------------------------------------------------------------------------
// Plugins
// ---------------------------------------------------------------------------

/// The column as CypherValues; a column the engine typed otherwise is passed
/// as it is, and is encoded here.
fn blobs(column: &ArrayRef) -> Result<ArrayRef, FnError> {
    if column.data_type() == &ArrowType::LargeBinary {
        return Ok(Arc::clone(column));
    }
    let encoded = (0..column.len())
        .map(|row| {
            let v = uni_store::storage::arrow_convert::arrow_to_value(column, row, None)
                .map_err(|e| FnError::new(0x600, e.to_string()))?;
            Ok((!v.is_null()).then(|| codec::encode(&v)))
        })
        .collect::<Result<LargeBinaryArray, FnError>>()?;
    Ok(Arc::new(encoded))
}

/// Refuse a blob that is not a value's own encoding, as a guest that cannot
/// reach this process's memory would.
fn whole_values(column: &ArrayRef) -> Result<Vec<Value>, FnError> {
    let blobs = blobs(column)?;
    let blobs = blobs
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| FnError::new(0x600, format!("got {}", blobs.data_type())))?;
    blobs
        .iter()
        .flatten()
        .map(|b| {
            if codec::peek_tag(b) == Some(codec::TAG_HANDLE) {
                return Err(FnError::new(0x600, "got a reference, not a value"));
            }
            codec::decode(b).map_err(|e| FnError::new(0x600, e.to_string()))
        })
        .collect()
}

fn encoded(value: &Value) -> ScalarValue {
    ScalarValue::LargeBinary(Some(codec::encode(value)))
}

/// `big.echo(x)`: its argument.
struct Echo(FnSignature);

impl ScalarPluginFn for Echo {
    fn signature(&self) -> &FnSignature {
        &self.0
    }

    fn invoke(&self, args: &[ColumnarValue], rows: usize) -> Result<ColumnarValue, FnError> {
        let arg = args[0]
            .clone()
            .into_array(rows)
            .map_err(|e| FnError::new(0x600, e.to_string()))?;
        whole_values(&arg)?;
        Ok(ColumnarValue::Array(blobs(&arg)?))
    }
}

/// `big.last(x)`: the last value it saw.
struct LastValue(AggSignature);

struct LastAcc(Value);

impl AggregatePluginFn for LastValue {
    fn signature(&self) -> &AggSignature {
        &self.0
    }

    fn create_accumulator(&self) -> Box<dyn PluginAccumulator> {
        Box::new(LastAcc(Value::Null))
    }
}

impl PluginAccumulator for LastAcc {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<(), FnError> {
        if let Some(v) = whole_values(&values[0])?.pop() {
            self.0 = v;
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<(), FnError> {
        self.update_batch(states)
    }

    fn state(&self) -> Result<Vec<ScalarValue>, FnError> {
        Ok(vec![encoded(&self.0)])
    }

    fn evaluate(&self) -> Result<ScalarValue, FnError> {
        Ok(encoded(&self.0))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// `big.pass(x) OVER (..)`: its argument.
#[derive(Debug)]
struct Pass(WindowSignature);

impl WindowPluginFn for Pass {
    fn signature(&self) -> &WindowSignature {
        &self.0
    }

    fn evaluate(&self, partition: &RecordBatch, frame: WindowFrame) -> Result<ArrayRef, FnError> {
        whole_values(partition.column(0))?;
        Ok(blobs(partition.column(0))?.slice(frame.start, frame.end - frame.start))
    }
}

/// `CALL big.take(x) YIELD n`: how many bytes of argument it was sent.
struct TakeArg(ProcedureSignature);

impl ProcedurePlugin for TakeArg {
    fn signature(&self) -> &ProcedureSignature {
        &self.0
    }

    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        let n = match &args[0] {
            ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(b))) => b.len() as i64,
            other => return Err(FnError::new(0x600, format!("got {other:?}"))),
        };
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("n", ArrowType::Int64, true)])),
            vec![Arc::new(arrow_array::Int64Array::from(vec![n]))],
        )
        .map_err(|e| FnError::new(0x600, e.to_string()))?;
        Ok(batch_into_stream(batch))
    }
}

fn register_plugins(db: &Uni) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::AggregateFn,
        Capability::WindowFn,
        Capability::Procedure,
    ]);
    let mut r = PluginRegistrar::new(PluginId::new("big"), &caps, db.plugin_registry());
    let args = || vec![ArgType::CypherValue];
    let scalar = FnSignature {
        args: args(),
        returns: ArgType::CypherValue,
        volatility: Volatility::Immutable,
        null_handling: NullHandling::PropagateNulls,
    };
    r.scalar_fn(
        QName::new("big", "echo"),
        scalar.clone(),
        Arc::new(Echo(scalar)),
    )?;
    let agg = || AggSignature {
        args: args(),
        returns: ArgType::CypherValue,
        state_fields: vec![Field::new("s", ArrowType::LargeBinary, true)],
        volatility: Volatility::Immutable,
        supports_partial: true,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
    };
    r.aggregate_fn(QName::new("big", "last"), agg(), Arc::new(LastValue(agg())))?;
    let window = WindowSignature {
        args: args(),
        returns: ArgType::CypherValue,
        volatility: Volatility::Immutable,
    };
    r.window_fn(
        QName::new("big", "pass"),
        window.clone(),
        Arc::new(Pass(window)),
    )?;
    let proc = || ProcedureSignature {
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        args: vec![NamedArgType {
            names: uni_plugin::traits::procedure::ArgNames::Nothing,
            name: "x".into(),
            ty: ArgType::CypherValue,
            default: None,
            doc: String::new(),
        }],
        yields: vec![Field::new("n", ArrowType::Int64, true)],
        mode: ProcedureMode::Read,
        side_effects: uni_plugin::SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Measures its argument.".to_owned(),
    };
    r.procedure(QName::new("big", "take"), proc(), Arc::new(TakeArg(proc())))?;
    r.commit_to_registry()?;
    db.functions().register("bigSame", |args| {
        Ok(args.first().cloned().unwrap_or(Value::Null))
    })?;
    Ok(())
}

/// A plugin is given the value, not a reference it cannot follow.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plugin_receives_a_large_list_whole() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    register_plugins(&db)?;
    let mut changed = Changed::default();
    for data in lists() {
        let list = Value::List(data.clone());
        let params = [("data", list.clone())];
        for producer in PRODUCERS {
            for (use_, want) in [
                ("RETURN big.echo(xs) AS r", list.clone()),
                (
                    "RETURN size(big.echo(xs)) AS r",
                    Value::Int(data.len() as i64),
                ),
                ("RETURN big.last(xs) AS r", list.clone()),
                ("RETURN big.pass(xs) OVER () AS r", list.clone()),
                ("RETURN bigSame(xs) AS r", list.clone()),
                (
                    "CALL big.take(xs) YIELD n RETURN n > 700 AS r",
                    Value::Bool(true),
                ),
            ] {
                let q = format!("{producer} {use_}");
                let route = format!("{q} [{} elements]", data.len());
                check(&mut changed, &route, &want, first(&db, &q, &params).await);
            }
        }
    }
    changed.finish();
    Ok(())
}

// ---------------------------------------------------------------------------
// Other ways to run a statement
// ---------------------------------------------------------------------------

const RETURNING_CALL: &str = "UNWIND [1, 2, 3] AS p \
     CALL { WITH p UNWIND $data AS x RETURN collect(x) AS xs } RETURN p, xs AS r, size(xs) AS n";

/// Cursors and `PROFILE` answer as a plain query does, and `uni.periodic`
/// batches and a Locy program carry the list too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_entry_point_carries_a_large_list() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let mut changed = Changed::default();
    for data in lists() {
        let list = Value::List(data.clone());
        let n = Value::Int(data.len() as i64);
        let query = || {
            session
                .query_with(RETURNING_CALL)
                .param("data", list.clone())
        };
        let cursor = query().cursor().await?.collect_remaining().await?;
        let (profiled, _) = query().profile().await?;
        for (how, rows) in [("cursor", &cursor[..]), ("profile", profiled.rows())] {
            assert_eq!(rows.len(), 3, "{how}");
            for row in rows {
                check(&mut changed, how, &list, Ok(row.value("r").cloned()));
                check(&mut changed, how, &n, Ok(row.value("n").cloned()));
            }
        }
    }

    // Statements that take no parameters build their own list.
    let want = ints(&(1..=400).collect::<Vec<_>>());
    let body =
        "UNWIND [1, 2] AS p CALL { WITH p UNWIND range(1, 400) AS x RETURN collect(x) AS xs }";
    let tx = session.tx().await?;
    tx.execute(&format!(
        "CALL uni.periodic.iterate('{body} RETURN p, xs', 'CREATE (:Batch {{v: xs}})', \
         '{{\"batchSize\": 1}}') YIELD total RETURN total"
    ))
    .await?;
    tx.commit().await?;
    let stored = session.query("MATCH (n:Batch) RETURN n.v AS r").await?;
    assert_eq!(stored.rows().len(), 2, "one node per driver row");
    for row in stored.rows() {
        check(&mut changed, "periodic", &want, Ok(row.value("r").cloned()));
    }

    let tx = session.tx().await?;
    tx.execute("UNWIND range(1, 400) AS i CREATE (:N {g: 1, i: i})")
        .await?;
    tx.commit().await?;
    let program = "CREATE RULE all AS MATCH (n:N) FOLD xs = COLLECT(n.i) YIELD KEY n.g AS g, xs AS xs\n\
         QUERY all RETURN g, xs AS r, size(xs) AS n";
    let result = session.locy(program).await?;
    let rows = result.rows().context("no rows")?;
    assert_eq!(rows.len(), 1);
    let mut got = match rows[0].get("r") {
        Some(Value::List(items)) => items.clone(),
        other => anyhow::bail!("FOLD COLLECT gave {other:?}"),
    };
    got.sort_by_key(Value::as_i64);
    check(&mut changed, "locy", &want, Ok(Some(Value::List(got))));
    check(
        &mut changed,
        "locy size",
        &Value::Int(400),
        Ok(rows[0].get("n").cloned()),
    );
    let result = session.locy(&format!("{body} RETURN xs AS r")).await?;
    for row in result.rows().context("no rows")? {
        check(
            &mut changed,
            "locy cypher",
            &want,
            Ok(row.get("r").cloned()),
        );
    }
    changed.finish();
    Ok(())
}

/// Queries running at once each see their own lists, a half-read cursor
/// included.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_queries_keep_their_own_lists() -> Result<()> {
    const TASKS: i64 = 16;
    const ROUNDS: i64 = 12;

    let db = Arc::new(Uni::in_memory().build().await?);
    let list_of = |seed: i64| ints(&(0..400).map(|i| seed * 1000 + i).collect::<Vec<_>>());
    let mut held = db
        .session()
        .query_with(RETURNING_CALL)
        .param("data", list_of(0))
        .cursor()
        .await?;
    let first_batch = held.next_batch().await.context("no batch")??;

    let tasks: Vec<_> = (1..=TASKS)
        .map(|t| {
            let db = Arc::clone(&db);
            tokio::spawn(async move {
                for round in 0..ROUNDS {
                    let want = list_of(t * ROUNDS + round);
                    let rows = db
                        .session()
                        .query_with(RETURNING_CALL)
                        .param("data", want.clone())
                        .fetch_all()
                        .await?;
                    for row in rows.rows() {
                        anyhow::ensure!(
                            row.value("r") == Some(&want)
                                && row.value("n") == Some(&Value::Int(400)),
                            "task {t} round {round} read another list"
                        );
                    }
                }
                Ok(())
            })
        })
        .collect();
    for task in tasks {
        task.await??;
    }
    let mut rows = first_batch;
    rows.extend(held.collect_remaining().await?);
    assert_eq!(rows.len(), 3);
    for row in &rows {
        assert_eq!(row.value("r"), Some(&list_of(0)));
    }
    Ok(())
}

/// Stored bytes that look like a reference are bytes, even while a list with
/// that very number is live.
///
/// Releases 4.0.0 to 6.0.0 stored such references in place of lists, and the
/// numbers restart in every process, so reading one gave whatever list a
/// running query, not necessarily this one, held under the number. The query
/// the release notes give finds them.
#[tokio::test]
async fn a_stored_reference_never_reads_another_querys_list() -> Result<()> {
    const REFS: u64 = 64;

    let reference = |id: u64| {
        let mut bytes = vec![codec::TAG_HANDLE];
        bytes.extend_from_slice(&id.to_le_bytes());
        Value::Bytes(bytes)
    };
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Declared")
        .property_nullable("i", DataType::Int64)
        .property_nullable("v", DataType::Bytes)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    for id in 1..=REFS {
        tx.execute_with("CREATE (:Declared {i: $i, v: $v}), (:Loose {i: $i, v: $v})")
            .param("i", Value::Int(id as i64))
            .param("v", reference(id))
            .run()
            .await?;
    }
    for fine in ["text", "0123456789ab"] {
        tx.execute_with("CREATE (:Loose {v: $v}), (:Loose {v: [$v]})")
            .param("v", text(fine))
            .run()
            .await?;
    }
    tx.execute_with("CREATE (:Nested {v: [$v, 1]}), (:Nested {v: [1, 2]})")
        .param("v", reference(7))
        .run()
        .await?;
    tx.commit().await?;

    // Lists that stay live while the bytes are read.
    let secret = ints(&(0..400).collect::<Vec<_>>());
    let q = "UNWIND range(1, 200) AS g UNWIND $data AS x WITH g, collect(x) AS xs RETURN g, xs";
    let mut held = db
        .session()
        .query_with(q)
        .param("data", secret)
        .cursor()
        .await?;
    held.next_batch().await.context("no batch")??;

    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for label in ["Declared", "Loose"] {
            for expr in ["n.v", "properties(n).v", "[n.v][0]"] {
                let q = format!("MATCH (n:{label}) WHERE n.i > 0 RETURN n.i AS i, {expr} AS v");
                let rows = db.session().query(&q).await.with_context(|| q.clone())?;
                assert_eq!(rows.rows().len() as u64, REFS, "{q}");
                for row in rows.rows() {
                    let id: i64 = row.get("i")?;
                    assert_eq!(row.value("v"), Some(&reference(id as u64)), "{q}");
                }
            }
            // The release notes' query.
            let refs = Value::List((1..=1000).map(reference).collect());
            let q = format!("MATCH (n:{label}) WHERE n.v IN $refs RETURN count(n) AS r");
            assert_eq!(
                first(&db, &q, &[("refs", refs)]).await?,
                Some(Value::Int(REFS as i64)),
                "{q}"
            );
        }
        let refs = Value::List((1..=1000).map(reference).collect());
        let q = "MATCH (n:Nested) WHERE any(x IN n.v WHERE x IN $refs) RETURN count(n) AS r";
        assert_eq!(
            first(&db, q, &[("refs", refs)]).await?,
            Some(Value::Int(1)),
            "{q}"
        );
    }
    drop(held);
    Ok(())
}

/// Fanning a row out copies no list, whether it was collected in this query or
/// returned by a subquery: 20,000 rows carry a 600 KB list, 12 GB if copied,
/// within a 512 MB budget.
#[tokio::test]
async fn fanning_out_does_not_copy_a_large_list() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let data = Value::List(vec![text(&"@".repeat(120)); 5000]);
    for producer in [
        "UNWIND $data AS x WITH collect(x) AS xs",
        "UNWIND [1] AS p CALL { WITH p UNWIND $data AS x RETURN collect(x) AS xs }",
    ] {
        let q = format!(
            "{producer} UNWIND range(1, 20000) AS i WITH xs, i ORDER BY i DESC \
             WITH xs, i WHERE i = 7 RETURN i AS i, size(xs) AS r"
        );
        let session = db.session();
        let rows = session
            .query_with(&q)
            .param("data", data.clone())
            .max_memory(512 * 1024 * 1024)
            .fetch_all()
            .await
            .with_context(|| q.clone())?;
        assert_eq!(rows.rows().len(), 1, "{q}");
        assert_eq!(rows.rows()[0].value("r"), Some(&Value::Int(5000)), "{q}");
    }
    Ok(())
}

/// Two groups that fold equal large lists derive one fact from them, and a
/// `QUERY` over them answers one distinct list.
#[tokio::test]
async fn equal_large_lists_are_one_locy_fact() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    for n in [2, 9] {
        let tx = session.tx().await?;
        tx.execute("MATCH (n) DETACH DELETE n").await?;
        tx.execute_with(
            "UNWIND [1, 2] AS g CREATE (a:G {g: g}) WITH a UNWIND range(1, $n) AS i \
             CREATE (a)-[:HAS]->(:S {s: $s})",
        )
        .param("n", Value::Int(n))
        .param("s", text(&"@".repeat(120)))
        .run()
        .await?;
        tx.commit().await?;
        let program = "\
            CREATE RULE grp AS MATCH (a:G)-[:HAS]->(m:S) FOLD xs = COLLECT(m.s) \
                YIELD KEY a, xs AS xs\n\
            CREATE RULE lists AS MATCH (a:G) WHERE a IS grp YIELD KEY xs AS xs\n\
            QUERY lists RETURN xs, size(xs) AS n";
        let result = session.locy(program).await?;
        let rows = result.rows().context("no rows")?;
        assert_eq!(rows.len(), 1, "{n} elements: {rows:?}");
        assert_eq!(rows[0].get("n"), Some(&Value::Int(n)));
        let program = "\
            CREATE RULE grp AS MATCH (a:G)-[:HAS]->(m:S) FOLD xs = COLLECT(m.s) \
                YIELD KEY a, xs AS xs\n\
            QUERY grp RETURN DISTINCT xs";
        let result = session.locy(program).await?;
        assert_eq!(result.rows().context("no rows")?.len(), 1, "{n} elements");
    }
    Ok(())
}
