// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A value crosses every boundary of the engine as itself, or is refused.
//!
//! The boundaries are those with a representation of their own: a procedure's
//! arguments, a declared function's and procedure's, a trigger's pre-image, a
//! row as JSON, and a declared column. Each used to convert values its own
//! way. A date reached a procedure as the map `{Date: {days_since_epoch: 1}}`,
//! a number its reader did not know as null, and an integer too large for a
//! column was cut to its low bits before the flush and null after it.

// Rust guideline compliant

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use anyhow::{Context as _, Result};
use arrow_array::RecordBatch;
use arrow_schema::{DataType as ArrowType, Field, Schema};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use uni_common::cypher_value_codec;
use uni_crdt::{Crdt, GCounter, GSet, LWWMap, LWWRegister, ORSet, Rga, VCRegister, VectorClock};
use uni_db::api::hooks::{BuiltinHookPlugin, HookContext, SessionHook};
use uni_db::common::TemporalValue;
use uni_db::{CrdtType, DataType, Uni, Value};
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::procedure::{
    ArgNames, GraphReads, NamedArgType, ProcedureContext, ProcedureMode, ProcedurePlugin,
    ProcedureSignature,
};
use uni_plugin::traits::scalar::ArgType;
use uni_plugin::traits::trigger::{
    FireMode, MutationBatch, TriggerContext, TriggerEventMask, TriggerOutcome, TriggerPhase,
    TriggerPlugin, TriggerSubscription,
};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

use super::value_transport::{Changed, awkward, ints, map, storable, text};

fn date(days_since_epoch: i32) -> Value {
    Value::Temporal(TemporalValue::Date { days_since_epoch })
}

async fn one(db: &Uni, q: &str, v: &Value) -> Result<Value> {
    let rows = db
        .session()
        .query_with(q)
        .param("v", v.clone())
        .param("vs", Value::List(vec![v.clone()]))
        .fetch_all()
        .await
        .with_context(|| q.to_owned())?;
    rows.rows()
        .first()
        .and_then(|r| r.value("r"))
        .cloned()
        .with_context(|| format!("{q}: no row"))
}

/// Checks that `routes` return `$v` as `r` for every awkward value.
async fn keeps_every_value(db: &Uni, routes: &[&str]) {
    let mut changed = Changed::default();
    for q in routes {
        for v in awkward() {
            match one(db, q, &v).await {
                Ok(got) => changed.check(q, &v, Some(&got)),
                Err(e) => changed.0.push(format!("{q}: {v:?} failed: {e:#}")),
            }
        }
    }
    changed.finish();
}

// ---------------------------------------------------------------------------
// Plugins and declared functions
// ---------------------------------------------------------------------------

/// `vc.echo(v :: Any)`: yields its argument, and records what it decodes to.
struct Echo {
    signature: ProcedureSignature,
}

fn echo_signature() -> ProcedureSignature {
    ProcedureSignature {
        args: vec![NamedArgType {
            name: "v".into(),
            names: ArgNames::Nothing,
            ty: ArgType::CypherValue,
            default: None,
            doc: String::new(),
        }],
        yields: vec![Field::new("r", ArrowType::LargeBinary, true)],
        reads: GraphReads::Nothing,
        mode: ProcedureMode::Read,
        side_effects: uni_plugin::SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: "Yields its argument.".to_owned(),
    }
}

impl ProcedurePlugin for Echo {
    fn signature(&self) -> &ProcedureSignature {
        &self.signature
    }

    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        let refused = |e: String| FnError::new(0x600, e);
        let array = args[0].to_array(1).map_err(|e| refused(e.to_string()))?;
        let schema = Schema::new(vec![Field::new("r", array.data_type().clone(), true)]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![array])
            .map_err(|e| refused(e.to_string()))?;
        Ok(batch_into_stream(batch))
    }
}

/// Registers `vc.echo`.
fn add_echo(db: &Uni) -> Result<()> {
    let caps = CapabilitySet::from_iter_of([Capability::Procedure]);
    let mut r = PluginRegistrar::new(PluginId::new("vc"), &caps, db.plugin_registry());
    r.procedure(
        QName::new("vc", "echo"),
        echo_signature(),
        Arc::new(Echo {
            signature: echo_signature(),
        }),
    )?;
    r.commit_to_registry()?;
    Ok(())
}

/// An untyped argument reaches a procedure as the value it is.
#[tokio::test]
async fn a_procedure_argument_keeps_the_value() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    add_echo(&db)?;
    keeps_every_value(
        &db,
        &[
            "CALL vc.echo($v) YIELD r RETURN r",
            "UNWIND $vs AS v CALL vc.echo(v) YIELD r RETURN r",
            "UNWIND $vs AS v CALL vc.echo([v]) YIELD r RETURN r[0] AS r",
            "CALL vc.echo($v)",
        ],
    )
    .await;
    Ok(())
}

/// What `$at`, a list of indices and keys, leads to in `$x`.
const PART: &str = "reduce(v = $x, step IN $at | v[step])";

/// Declares the functions with which [`Argument`] reads what a body was given.
///
/// Each returns something of [`PART`]. The first four return it as it is, and
/// so refuse one of any other type.
async fn declare_readers(tx: &uni_db::Transaction) -> Result<()> {
    for (name, body, returned) in [
        ("text", PART.to_owned(), "string"),
        ("int", PART.to_owned(), "int"),
        ("float", PART.to_owned(), "float"),
        ("bool", PART.to_owned(), "bool"),
        ("written", format!("toString({PART})"), "string"),
        ("size", format!("size({PART})"), "int"),
        (
            "keys",
            format!("reduce(s = \"\", k IN keys({PART}) | s + k + \"|\")"),
            "string",
        ),
        ("same", format!("{PART} = $want"), "bool"),
    ] {
        tx.execute(&format!(
            "CALL uni.plugin.declareFunction('vc.{name}', '{body}', '{returned}', \
             '[\"x\", \"at\", \"want\"]')"
        ))
        .await?;
    }
    Ok(())
}

/// The argument `v` as the bodies of [`declare_readers`] see it.
struct Argument<'a> {
    db: &'a Uni,
    v: &'a Value,
    /// Whether it comes from a row, and not from a parameter.
    from_row: bool,
}

impl Argument<'_> {
    /// The answer of `vc.<function>` about the part `at`.
    async fn ask(&self, function: &str, at: &[Value], want: &Value) -> Result<Value> {
        let q = if self.from_row {
            format!("UNWIND $vs AS v RETURN vc.{function}(v, $at, $want) AS r")
        } else {
            format!("RETURN vc.{function}($v, $at, $want) AS r")
        };
        let rows = self
            .db
            .session()
            .query_with(&q)
            .param("v", self.v.clone())
            .param("vs", Value::List(vec![self.v.clone()]))
            .param("at", Value::List(at.to_vec()))
            .param("want", want.clone())
            .fetch_all()
            .await
            .with_context(|| format!("{q}, at {at:?}"))?;
        let row = rows.rows().first().context("no row")?;
        row.value("r").cloned().context("no `r`")
    }

    /// The part `at`, put together from what the bodies tell of it.
    ///
    /// Its type is the one `vc.text` names when it refuses to return it as a
    /// text. `want` is what it should be: a temporal value is compared with it
    /// as text, and bytes, which have no parts, by `=`. If they differ, the
    /// result is a text that says so.
    fn read<'f>(
        &'f self,
        mut at: Vec<Value>,
        want: &'f Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value>> + 'f>> {
        const RETURNED: &str = "but the callee returned ";
        Box::pin(async move {
            let null = Value::Null;
            let refusal = match self.ask("text", &at, &null).await {
                Ok(text) => return Ok(text),
                Err(e) => format!("{e:#}"),
            };
            let (_, kind) = refusal.split_once(RETURNED).context(refusal.clone())?;
            let is = |name: &str| kind.starts_with(name);
            if is("Int64") {
                self.ask("int", &at, &null).await
            } else if is("Float64") {
                self.ask("float", &at, &null).await
            } else if is("Boolean") {
                self.ask("bool", &at, &null).await
            } else if is("a list (") || is("a vector (") {
                let size = self.ask("size", &at, &null).await?;
                let size = size.as_i64().context("no size")?;
                let mut items = Vec::new();
                for i in 0..size {
                    at.push(Value::Int(i));
                    let wanted = want.as_array().and_then(|w| w.get(items.len()));
                    items.push(self.read(at.clone(), wanted.unwrap_or(&null)).await?);
                    at.pop();
                }
                if is("a list (") {
                    return Ok(Value::List(items));
                }
                #[expect(clippy::cast_possible_truncation, reason = "each was an f32")]
                let lanes = items.iter().map(|x| x.as_f64().map(|x| x as f32));
                Ok(Value::Vector(
                    lanes.collect::<Option<_>>().context("a lane of a vector")?,
                ))
            } else if is("a map (") {
                let keys = self.ask("keys", &at, &null).await?;
                let keys = keys.as_str().context("no keys")?;
                let mut entries = HashMap::new();
                for key in keys.split_terminator('|') {
                    at.push(text(key));
                    let wanted = want.as_object().and_then(|w| w.get(key));
                    let entry = self.read(at.clone(), wanted.unwrap_or(&null)).await?;
                    entries.insert(key.to_owned(), entry);
                    at.pop();
                }
                Ok(Value::Map(entries))
            } else if is("a temporal value (") {
                let written = self.ask("written", &at, &null).await?;
                let as_wanted =
                    matches!(want, Value::Temporal(t) if written == text(&t.to_string()));
                Ok(if as_wanted { want.clone() } else { written })
            } else {
                // It is what is wanted, and nothing that differs in a byte is.
                let (expected, others): (&str, Vec<Value>) = match want {
                    Value::Bytes(b) => ("Binary", one_byte_off(b).map(Value::Bytes).collect()),
                    Value::BinaryVector(b) => (
                        "a value (<binary vector",
                        one_byte_off(b).map(Value::BinaryVector).collect(),
                    ),
                    _ => ("no bytes", Vec::new()),
                };
                let mut as_wanted =
                    is(expected) && self.ask("same", &at, want).await? == Value::Bool(true);
                for other in &others {
                    as_wanted &= self.ask("same", &at, other).await? == Value::Bool(false);
                }
                Ok(if as_wanted { want.clone() } else { text(kind) })
            }
        })
    }
}

/// `bytes` with one of them changed, for each of them.
fn one_byte_off(bytes: &[u8]) -> impl Iterator<Item = Vec<u8>> + '_ {
    (0..bytes.len()).map(move |i| {
        let mut other = bytes.to_vec();
        other[i] ^= 1;
        other
    })
}

/// A function and a procedure declared from Cypher get the value itself.
#[tokio::test]
async fn a_declared_functions_argument_keeps_the_value() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    declare_readers(&tx).await?;
    tx.execute(
        "CALL uni.plugin.declareProcedure('vc.year', 'RETURN $x.year AS y, $x AS d', 'READ', \
         '[]', '[]', '[\"x\"]')",
    )
    .await?;
    tx.commit().await?;
    let mut changed = Changed::default();
    for v in awkward() {
        for from_row in [false, true] {
            let argument = Argument {
                db: &db,
                v: &v,
                from_row,
            };
            let route = format!("a declared function, from a row: {from_row}");
            match argument.read(Vec::new(), &v).await {
                Ok(got) => changed.check(&route, &v, Some(&got)),
                Err(e) => changed.0.push(format!("{route}: {v:?} failed: {e:#}")),
            }
        }
    }
    changed.finish();
    // A declared procedure yields its rows as JSON.
    let day = date(19_800);
    for q in [
        "CALL vc.year($v) YIELD row_json RETURN row_json AS r",
        "UNWIND $vs AS v CALL vc.year(v) YIELD row_json RETURN row_json AS r",
    ] {
        let Value::String(row) = one(&db, q, &day).await? else {
            anyhow::bail!("{q}: no text");
        };
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&row)?,
            serde_json::json!({"y": 2024, "d": "2024-03-18"}),
            "{q}"
        );
    }
    Ok(())
}

/// A list large enough to be passed by reference inside a statement arrives
/// everywhere as the list.
#[tokio::test]
async fn a_large_list_leaves_a_statement_as_itself() -> Result<()> {
    // A float among the numbers would be listed with its point, and a text
    // would make the sum a text, which an `int` function refuses to return.
    const LISTED: &str = "reduce(s = \"\", i IN $list | s + toString(i) + \",\")";
    const ADDED: &str = "reduce(t = 0, i IN $list | t + i)";
    let db = Uni::in_memory().build().await?;
    add_echo(&db)?;
    db.schema()
        .label("Big")
        .property_nullable("declared", DataType::List(Box::new(DataType::Int64)))
        .property_nullable("any", DataType::CypherValue)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    // The numbers in order and as text, their sum, and how many keys there are.
    for (name, body, returned) in [
        ("items", LISTED.replace("$list", "$x"), "string"),
        ("items_of_l", LISTED.replace("$list", "$x.l"), "string"),
        ("sum", ADDED.replace("$list", "$x"), "int"),
        ("sum_of_l", ADDED.replace("$list", "$x.l"), "int"),
        ("key_count", "size(keys($x))".to_owned(), "int"),
    ] {
        tx.execute(&format!(
            "CALL uni.plugin.declareFunction('vc.{name}', '{body}', '{returned}', '[\"x\"]')"
        ))
        .await?;
    }
    tx.commit().await?;

    let list = ints(&(0..1000).collect::<Vec<_>>());
    let nested = map([("l", list.clone())]);
    let collect = "UNWIND range(0, 999) AS i WITH collect(i) AS big ";
    let listed = text(&(0..1000).map(|i| format!("{i},")).collect::<String>());
    let sum = Value::Int((0..1000).sum());
    let mut changed = Changed::default();
    for (rest, want) in [
        ("RETURN big AS r", &list),
        ("RETURN {l: big} AS r", &nested),
        ("CALL vc.echo(big) YIELD r RETURN r", &list),
        ("CALL vc.echo({l: big}) YIELD r RETURN r", &nested),
        ("RETURN vc.items(big) AS r", &listed),
        ("RETURN vc.sum(big) AS r", &sum),
        ("RETURN vc.items_of_l({l: big}) AS r", &listed),
        ("RETURN vc.sum_of_l({l: big}) AS r", &sum),
        ("RETURN vc.key_count({l: big}) AS r", &Value::Int(1)),
        ("CALL { WITH big RETURN {l: big} AS r } RETURN r", &nested),
        (
            "RETURN COLLECT { UNWIND [1] AS x RETURN big }[0] AS r",
            &list,
        ),
    ] {
        let got = one(&db, &format!("{collect}{rest}"), &Value::Null).await?;
        changed.check(rest, want, Some(&got));
    }
    let tx = db.session().tx().await?;
    tx.execute(&format!(
        "{collect}CREATE (:Big {{declared: big, any: {{l: big}}, undeclared: big}})"
    ))
    .await?;
    tx.commit().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for (key, want) in [("declared", &list), ("any", &nested), ("undeclared", &list)] {
            let q = format!("MATCH (n:Big) RETURN n.{key} AS r");
            let got = one(&db, &q, &Value::Null).await?;
            changed.check(&format!("{q}, flushed: {flushed}"), want, Some(&got));
        }
    }
    changed.finish();
    Ok(())
}

/// Keeps the parameters a query hook is shown.
#[derive(Default)]
struct ShownParams(Mutex<Vec<HashMap<String, Value>>>);

impl SessionHook for ShownParams {
    fn before_query(&self, ctx: &HookContext) -> uni_common::Result<()> {
        self.0
            .lock()
            .expect("no hook panicked")
            .push(ctx.params.clone());
        Ok(())
    }
}

/// A query hook is shown each parameter as the value it is.
#[tokio::test]
async fn a_hook_sees_the_value_of_a_parameter() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let shown = Arc::new(ShownParams::default());
    db.add_plugin(BuiltinHookPlugin::new(
        "shown",
        Arc::clone(&shown) as Arc<dyn SessionHook>,
    ))?;
    let mut changed = Changed::default();
    for v in awkward() {
        shown.0.lock().expect("no hook panicked").clear();
        one(&db, "RETURN $v AS r", &v).await?;
        let seen = std::mem::take(&mut *shown.0.lock().expect("no hook panicked"));
        anyhow::ensure!(!seen.is_empty(), "the hook did not run");
        for params in &seen {
            changed.check("a hook's parameter", &v, params.get("v"));
        }
    }
    changed.finish();
    Ok(())
}

/// A procedure that reads a map refuses anything else, not take it for null.
#[tokio::test]
async fn a_mistyped_argument_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:P)").await?;
    tx.commit().await?;
    let good = db
        .session()
        .query("CALL uni.create.vNode(['L'], {w: 1.5}) YIELD node RETURN 1 AS r")
        .await;
    assert!(good.is_ok(), "{good:?}");
    for q in [
        "CALL uni.create.vNode(['L'], 1.5) YIELD node RETURN 1 AS r",
        "CALL uni.create.vNode(['L'], '{}') YIELD node RETURN 1 AS r",
        "CALL uni.create.vNode(2.5, {}) YIELD node RETURN 1 AS r",
        "CALL uni.graph.project('g', {nodeLabels: ['P'], edgeTypes: []}, 1.5) \
         YIELD name RETURN name AS r",
    ] {
        let got = db.session().query(q).await;
        assert!(got.is_err(), "{q} took a value of the wrong type");
    }
    Ok(())
}

/// Keeps the `old_value` of every node update.
struct OldValues {
    sub: TriggerSubscription,
    seen: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl TriggerPlugin for OldValues {
    fn subscription(&self) -> &TriggerSubscription {
        &self.sub
    }

    fn fire(
        &self,
        _ctx: TriggerContext<'_>,
        events: &MutationBatch,
    ) -> Result<TriggerOutcome, FnError> {
        use arrow_array::{Array, LargeBinaryArray};
        let olds = events
            .events
            .column_by_name("old_value")
            .and_then(|c| c.as_any().downcast_ref::<LargeBinaryArray>())
            .ok_or_else(|| FnError::new(0x600, "no old_value"))?;
        let mut seen = self.seen.lock().expect("no trigger panicked");
        seen.extend(olds.iter().flatten().map(<[u8]>::to_vec));
        Ok(TriggerOutcome::Continue)
    }
}

/// A trigger sees the old properties as they were, flushed or not.
#[tokio::test]
async fn a_triggers_old_value_keeps_the_value() -> Result<()> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let db = Uni::in_memory().build().await?;
    let caps = CapabilitySet::from_iter_of([Capability::Trigger]);
    let mut r = PluginRegistrar::new(PluginId::new("vc"), &caps, db.plugin_registry());
    r.trigger(Arc::new(OldValues {
        sub: TriggerSubscription {
            phase: TriggerPhase::AfterCommit,
            events: TriggerEventMask::NODE_UPDATE,
            labels: None,
            edge_types: None,
            properties: None,
            predicate_source: None,
            fire_mode: FireMode::Synchronous,
            docs: String::new(),
        },
        seen: Arc::clone(&seen),
    }))?;
    r.commit_to_registry()?;

    let mut changed = Changed::default();
    for flushed in [false, true] {
        for v in awkward().into_iter().filter(storable) {
            let tx = db.session().tx().await?;
            tx.execute("MATCH (n:T) DELETE n").await?;
            tx.execute_with("CREATE (:T {p: $v})")
                .param("v", v.clone())
                .run()
                .await?;
            tx.commit().await?;
            if flushed {
                db.flush().await?;
            }
            seen.lock().expect("no trigger panicked").clear();
            let tx = db.session().tx().await?;
            tx.execute("MATCH (n:T) SET n.p = 0").await?;
            tx.commit().await?;
            let route = format!("old_value, flushed: {flushed}");
            let olds = std::mem::take(&mut *seen.lock().expect("no trigger panicked"));
            anyhow::ensure!(olds.len() == 1, "{route}: {} events", olds.len());
            match cypher_value_codec::decode(&olds[0]) {
                Ok(Value::Map(old)) => changed.check(&route, &v, old.get("p")),
                other => changed.0.push(format!("{route}: {v:?} came as {other:?}")),
            }
        }
    }
    changed.finish();
    Ok(())
}

// ---------------------------------------------------------------------------
// Results
// ---------------------------------------------------------------------------

/// The keys of a map say nothing about its type.
#[tokio::test]
async fn a_map_that_spells_a_path_is_returned() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let mut changed = Changed::default();
    for (nodes, edges) in [("nodes", "edges"), ("nodes", "relationships")] {
        let want = map([(nodes, ints(&[1])), (edges, ints(&[2]))]);
        let literal = format!("{{{nodes}: [1], {edges}: [2]}}");
        for q in [
            format!("RETURN {literal} AS r"),
            format!("WITH {literal} AS x RETURN x AS r"),
            format!("UNWIND [{literal}] AS x RETURN x AS r"),
            format!("WITH {literal} AS x RETURN collect(x)[0] AS r"),
            "RETURN $v AS r".to_owned(),
            "UNWIND $vs AS x RETURN DISTINCT x AS r ORDER BY x".to_owned(),
        ] {
            let got = one(&db, &q, &want).await?;
            changed.check(&q, &want, Some(&got));
        }
    }
    changed.finish();
    Ok(())
}

/// A map of a path's own parts is a map; only the path is a path.
#[tokio::test]
async fn a_map_of_a_paths_parts_is_a_map() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:A)-[:R]->(:B)").await?;
    tx.commit().await?;
    let q = "MATCH p = (:A)-[:R]->(:B) \
             RETURN {nodes: nodes(p), relationships: relationships(p)} AS r";
    let got = one(&db, q, &Value::Null).await?;
    let Value::Map(parts) = &got else {
        anyhow::bail!("{q}: {got:?}");
    };
    assert_eq!(parts["nodes"].as_array().map(Vec::len), Some(2));
    let got = one(&db, "MATCH p = (:A)-[:R]->(:B) RETURN p AS r", &Value::Null).await?;
    assert!(matches!(got, Value::Path(_)), "{got:?}");
    Ok(())
}

/// A row as JSON spells a time as text, at any depth.
#[tokio::test]
async fn a_row_as_json_has_iso_times() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let rows = db
        .session()
        .query(
            "RETURN date('2024-05-06') AS d, [duration('P1D')] AS l, {t: localtime('12:30')} AS m",
        )
        .await?;
    let json = rows.rows()[0].to_json();
    assert_eq!(
        json,
        serde_json::json!({"d": "2024-05-06", "l": ["P1D"], "m": {"t": "12:30"}})
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Declared columns
// ---------------------------------------------------------------------------

/// A value a declared type cannot hold is refused, on every write.
#[tokio::test]
async fn a_value_beyond_its_type_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property_nullable("i", DataType::Int32)
        .property_nullable("d", DataType::Date)
        .property_nullable("f", DataType::Float32)
        .property_nullable(
            "q",
            DataType::Point(uni_common::core::schema::PointType::Cartesian2D),
        )
        .property_nullable("l", DataType::List(Box::new(DataType::Int32)))
        .apply()
        .await?;
    let point = |keys: &[&str]| {
        Value::Map(
            keys.iter()
                .map(|k| ((*k).to_owned(), Value::Float(1.0)))
                .collect::<HashMap<_, _>>(),
        )
    };
    let big = 3_000_000_000_i64;
    let mut taken = Vec::new();
    for (key, bad) in [
        ("i", Value::Int(big)),
        ("i", Value::Int(i64::from(i32::MIN) - 1)),
        ("d", Value::Int(big)),
        ("f", Value::Float(1e300)),
        ("q", point(&["x", "y", "z"])),
        ("q", point(&["x"])),
        ("l", ints(&[1, big])),
    ] {
        for q in [
            format!("CREATE (:N {{{key}: $v}})"),
            format!("CREATE (n:N) SET n.{key} = $v"),
            format!("CREATE (n:N) SET n += {{{key}: $v}}"),
            format!("UNWIND $vs AS x MERGE (n:N {{i: 1}}) SET n.{key} = x"),
        ] {
            let tx = db.session().tx().await?;
            if tx
                .execute_with(&q)
                .param("v", bad.clone())
                .param("vs", Value::List(vec![bad.clone()]))
                .run()
                .await
                .is_ok()
            {
                taken.push(format!("{q} took {bad:?}"));
            }
            tx.rollback();
        }
        let tx = db.session().tx().await?;
        let row = HashMap::from([(key.to_owned(), bad.clone())]);
        if tx.bulk_insert_vertices("N", vec![row]).await.is_ok() {
            taken.push(format!("a bulk insert took {key} = {bad:?}"));
        }
        tx.rollback();
    }
    assert!(taken.is_empty(), "{}", taken.join("\n"));
    Ok(())
}

/// A declared property reads the same before and after the flush, for the
/// first and last value of its type.
#[tokio::test]
async fn a_flush_does_not_change_a_declared_value() -> Result<()> {
    use uni_common::core::schema::PointType;

    let point = map([("x", Value::Int(1)), ("y", Value::Float(-0.0))]);
    let cases: Vec<(DataType, Vec<Value>)> = vec![
        (
            DataType::Int32,
            vec![Value::Int(i32::MIN.into()), Value::Int(i32::MAX.into())],
        ),
        (
            DataType::Int64,
            vec![Value::Int(i64::MIN), Value::Int(i64::MAX)],
        ),
        (
            DataType::Float32,
            vec![
                Value::Float(0.1),
                Value::Int(16_777_217),
                Value::Float(f64::NAN),
            ],
        ),
        (
            DataType::Float64,
            vec![Value::Float(-0.0), Value::Int((1 << 53) + 1)],
        ),
        (DataType::Date, vec![date(-1), Value::Int(1)]),
        (
            DataType::Timestamp,
            vec![
                Value::Int(5),
                text("2024-01-01T00:00:00+01:00"),
                Value::Temporal(TemporalValue::DateTime {
                    nanos_since_epoch: i64::MAX,
                    offset_seconds: 3600,
                    timezone_name: None,
                }),
            ],
        ),
        (DataType::Point(PointType::Cartesian2D), vec![point]),
        (
            DataType::Vector { dimensions: 2 },
            vec![Value::List(vec![Value::Int(1), Value::Float(0.1)])],
        ),
        (
            DataType::List(Box::new(DataType::Float64)),
            vec![Value::List(vec![Value::Int(1), Value::Null])],
        ),
        (
            DataType::Map(Box::new(DataType::String), Box::new(DataType::Float64)),
            vec![map([("a", Value::Int(1)), ("b", Value::Null)])],
        ),
        (
            DataType::CypherValue,
            vec![map([("a", Value::Null), ("d", date(1))])],
        ),
    ];
    let mut changed = Changed::default();
    for (declared, values) in cases {
        let db = Uni::in_memory().build().await?;
        db.schema()
            .label("N")
            .property_nullable("p", declared.clone())
            .edge_type("R", &["N"], &["N"])
            .property_nullable("p", declared.clone())
            .apply()
            .await?;
        for v in values {
            let tx = db.session().tx().await?;
            tx.execute("MATCH (n) DETACH DELETE n").await?;
            tx.execute_with("CREATE (:N {p: $v})-[:R {p: $v}]->(:N)")
                .param("v", v.clone())
                .run()
                .await
                .with_context(|| format!("{declared:?}: {v:?}"))?;
            tx.commit().await?;
            for q in [
                "MATCH (n:N)-[r]->() RETURN n.p AS r",
                "MATCH (:N)-[r:R]->() RETURN r.p AS r",
                "MATCH (n:N)-[r]->() RETURN properties(n).p AS r",
            ] {
                let before = one(&db, q, &Value::Null).await?;
                db.flush().await?;
                let after = one(&db, q, &Value::Null).await?;
                changed.check(
                    &format!("{declared:?} of {v:?}, {q}"),
                    &before,
                    Some(&after),
                );
                // The next query compares an unflushed row again.
                let tx = db.session().tx().await?;
                tx.execute("MATCH (n) DETACH DELETE n").await?;
                tx.execute_with("CREATE (:N {p: $v})-[:R {p: $v}]->(:N)")
                    .param("v", v.clone())
                    .run()
                    .await?;
                tx.commit().await?;
            }
        }
    }
    changed.finish();
    Ok(())
}

/// One CRDT of each type, holding something.
fn crdts() -> Result<Vec<(CrdtType, Crdt)>> {
    let mut counter = GCounter::new();
    counter.increment("a", u64::from(u32::MAX));
    let mut set = GSet::new();
    set.add("1".to_owned());
    let mut or_set = ORSet::new();
    or_set.add("true".to_owned());
    let mut lww_map = LWWMap::new();
    lww_map.put("k".to_owned(), serde_json::json!([1, null, "x"]), 7);
    let mut rga = Rga::new();
    rga.insert(None, "z".to_owned(), 1)?;
    let mut clock = VectorClock::new();
    clock.increment("a");
    Ok(vec![
        (CrdtType::GCounter, Crdt::GCounter(counter)),
        (CrdtType::GSet, Crdt::GSet(set)),
        (CrdtType::ORSet, Crdt::ORSet(or_set)),
        (
            CrdtType::LWWRegister,
            Crdt::LWWRegister(LWWRegister::new(serde_json::json!({"a": 1.5}), 3)),
        ),
        (CrdtType::LWWMap, Crdt::LWWMap(lww_map)),
        (CrdtType::Rga, Crdt::Rga(rga)),
        (CrdtType::VectorClock, Crdt::VectorClock(clock)),
        (
            CrdtType::VCRegister,
            Crdt::VCRegister(VCRegister::new(serde_json::json!("v"), "a")),
        ),
    ])
}

/// A CRDT of every type is the same one on every read, flushed or not, on a
/// node and a relationship.
#[tokio::test]
async fn a_crdt_of_every_type_is_kept() -> Result<()> {
    let mut changed = Vec::new();
    for (declared, crdt) in crdts()? {
        let db = Uni::in_memory().build().await?;
        add_echo(&db)?;
        db.schema()
            .label("N")
            .property_nullable("p", DataType::Crdt(declared.clone()))
            .edge_type("R", &["N"], &["N"])
            .property_nullable("p", DataType::Crdt(declared.clone()))
            .apply()
            .await?;
        let want = serde_json::to_value(&crdt)?;
        let tx = db.session().tx().await?;
        tx.execute_with("CREATE (:N {p: $v})-[:R {p: $v}]->(:N)")
            .param("v", text(&want.to_string()))
            .run()
            .await
            .with_context(|| format!("{declared:?}"))?;
        tx.commit().await?;
        for flushed in [false, true] {
            if flushed {
                db.flush().await?;
            }
            for q in [
                "MATCH (n:N)-[r]->() RETURN n.p AS r",
                "MATCH (n:N)-[r]->() RETURN r.p AS r",
                "MATCH (n:N)-[r]->() RETURN properties(n).p AS r",
                "MATCH (n:N)-[r]->() CALL vc.echo(n.p) YIELD r AS x RETURN x AS r",
                "MATCH (n:N)-[r]->() UNWIND [n.p] AS x RETURN x AS r",
            ] {
                let got = serde_json::Value::from(one(&db, q, &Value::Null).await?);
                if got != want {
                    changed.push(format!(
                        "{declared:?}, flushed: {flushed}, {q}: {got}, not {want}"
                    ));
                }
            }
        }
    }
    assert!(changed.is_empty(), "{}", changed.join("\n"));
    Ok(())
}
