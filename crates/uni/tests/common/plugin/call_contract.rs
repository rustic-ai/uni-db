// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a plugin declares about its calls is what the engine does.
//!
//! The number of arguments, what a `NULL` among them does, and the outputs of
//! a procedure were each honoured by some engine paths and some loaders only:
//! a scalar that declares it propagates `NULL` was called with it, a missing
//! argument was an index panic or an error of the guest, and a column a
//! procedure did not return came back as `NULL`. The rules are in
//! `uni_plugin::call`.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{Uni, UniError, Value};

/// The error running `query` gives, once explaining it was refused alike.
async fn refused(db: &Uni, query: &str) -> String {
    let session = db.session();
    let explained = session.query_with(query).explain().await;
    let explained = explained.expect_err(&format!("EXPLAIN {query}"));
    // In a transaction, since some of these write.
    let tx = session.tx().await.expect("transaction");
    let ran = tx.execute(query).await.expect_err(query);
    tx.rollback();
    let (explained, ran) = (format!("{explained:#}"), format!("{ran:#}"));
    assert!(
        explained.contains("InvalidNumberOfArguments"),
        "EXPLAIN {query}: {explained}"
    );
    ran
}

/// The first column of every row.
async fn column(db: &Uni, query: &str) -> Result<Vec<Value>> {
    let result = db
        .session()
        .query(query)
        .await
        .map_err(|e| anyhow::anyhow!("{query}: {e:#}"))?;
    Ok(result
        .rows()
        .iter()
        .map(|r| r.values()[0].clone())
        .collect())
}

async fn assert_arity(db: &Uni, query: &str, takes: &str) {
    let message = refused(db, query).await;
    assert!(
        message.contains("SyntaxError: InvalidNumberOfArguments"),
        "{query}: {message}"
    );
    assert!(message.contains(takes), "{query}: {message}");
}

/// A call to a built-in procedure or to one declared from Cypher is counted
/// before the statement runs, wherever it stands.
#[tokio::test]
async fn declared_callables_take_the_arguments_they_name() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    for declaration in [
        "CALL uni.plugin.declareFunction('d.twice', '$x * 2', 'int', '[\"x\"]')",
        "CALL uni.plugin.declareAggregate('d.total', '0', '$state + $x', '$state', 'int', '[\"x\"]')",
        "CALL uni.plugin.declareProcedure('d.echo', 'RETURN $a AS a, $b AS b', 'READ', \
         '[]', '[]', '[\"a\", \"b\"]')",
        "CALL uni.plugin.declareProcedure('d.plain', 'RETURN 1 AS one', 'READ', '[]')",
    ] {
        tx.execute(declaration).await?;
    }
    tx.commit().await?;

    assert_eq!(
        column(&db, "RETURN d.twice(4) AS v").await?,
        [Value::Int(8)]
    );
    let rows = column(&db, "CALL d.echo(1, 'x') YIELD row_json RETURN row_json").await?;
    let row: serde_json::Value = serde_json::from_str(rows[0].as_str().unwrap())?;
    assert_eq!(row, serde_json::json!({"a": 1, "b": "x"}));
    assert_eq!(
        column(&db, "CALL d.plain() YIELD row_json RETURN 1")
            .await?
            .len(),
        1
    );

    for (query, takes) in [
        ("RETURN d.twice() AS v", "takes 1 argument, got 0"),
        ("RETURN d.twice(1, 2) AS v", "takes 1 argument, got 2"),
        ("MATCH (n) WHERE d.twice() > 1 RETURN n", "takes 1 argument"),
        ("CREATE (:N {v: d.twice(1, 2)})", "takes 1 argument"),
        ("MATCH (n) SET n.v = d.twice()", "takes 1 argument"),
        (
            "UNWIND [1] AS x RETURN d.total(x, x) AS v",
            "takes 1 argument",
        ),
        ("UNWIND [1] AS x RETURN d.total() AS v", "takes 1 argument"),
        (
            "CALL d.echo(1) YIELD row_json RETURN row_json",
            "takes 2 arguments, got 1; signature: d.echo(a: ANY, b: ANY)",
        ),
        (
            "CALL d.plain(1) YIELD row_json RETURN row_json",
            "takes no arguments",
        ),
        ("CALL uni.schema.createLabel('L')", "takes 2 arguments"),
        ("CALL uni.schema.dropLabel()", "takes 1 argument"),
    ] {
        assert_arity(&db, query, takes).await;
    }
    Ok(())
}

/// Declaring one argument twice, or no list of names, is refused.
#[tokio::test]
async fn a_procedure_declares_each_argument_once() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for names in ["[\"a\", \"a\"]", "{\"a\": 1}", "[1]"] {
        let tx = db.session().tx().await?;
        let err = tx
            .execute(&format!(
                "CALL uni.plugin.declareProcedure('d.p', 'RETURN 1 AS one', 'READ', '[]', '[]', \
                 '{names}')"
            ))
            .await;
        assert!(err.is_err(), "{names}");
        tx.rollback();
    }
    Ok(())
}

/// One plugin's functions under each policy, however the plugin is loaded.
///
/// `one` answers 1.0 whatever it gets, `seen` counts the rows shown to it, and
/// `row` yields one row. Those ending in `_all` declare `"user_handled"`, the
/// others leave the policy out, but for `row_no_null`, which declares
/// `"propagate"`.
#[cfg(any(feature = "rhai-plugins", feature = "pyo3-plugins"))]
async fn assert_null_policies(db: &Uni, plugin: &str) -> Result<()> {
    let one = Value::Float(1.0);
    let null = Value::Null;
    // Vectorized over a mixed column, constant, and in a written property.
    let mixed = "UNWIND [1.0, null, 2.0] AS x";
    for (name, on_null) in [("one", &null), ("one_all", &one)] {
        assert_eq!(
            column(db, &format!("{mixed} RETURN {plugin}.{name}(x) AS v")).await?,
            [one.clone(), on_null.clone(), one.clone()],
            "{plugin}.{name}"
        );
        assert_eq!(
            column(db, &format!("RETURN {plugin}.{name}(null) AS v")).await?,
            [on_null.clone()],
            "{plugin}.{name}"
        );
        let tx = db.session().tx().await?;
        tx.execute(&format!(
            "{mixed} CREATE (:T {{k: '{name}', x: x, v: {plugin}.{name}(x)}})"
        ))
        .await?;
        tx.commit().await?;
        assert_eq!(
            column(
                db,
                &format!("MATCH (t:T {{k: '{name}'}}) WHERE t.x IS NULL RETURN t.v AS v")
            )
            .await?,
            [on_null.clone()],
            "row by row: {plugin}.{name}"
        );
    }
    for (name, rows) in [("seen", 2), ("seen_all", 3)] {
        assert_eq!(
            column(db, &format!("{mixed} RETURN {plugin}.{name}(x) AS v")).await?,
            [Value::Int(rows)],
            "{plugin}.{name}"
        );
    }
    for (name, on_null) in [("row", 1), ("row_no_null", 0)] {
        let call = |arg: &str| format!("CALL {plugin}.{name}({arg}) YIELD v RETURN v");
        assert_eq!(column(db, &call("1.0")).await?.len(), 1, "{plugin}.{name}");
        assert_eq!(
            column(db, &call("null")).await?.len(),
            on_null,
            "{plugin}.{name}"
        );
        assert_eq!(
            column(
                db,
                &format!("{mixed} CALL {plugin}.{name}(x) YIELD v RETURN v")
            )
            .await?
            .len(),
            2 + on_null,
            "{plugin}.{name}"
        );
    }
    for (query, takes) in [
        ("RETURN P.one() AS v", "takes 1 argument"),
        ("RETURN P.one(1.0, 2.0) AS v", "signature: P.one(FLOAT)"),
        (
            "UNWIND [1.0] AS x RETURN P.seen(x, x) AS v",
            "takes 1 argument",
        ),
        ("CALL P.row() YIELD v RETURN v", "takes 1 argument"),
        ("CALL P.row(1.0, 2.0) YIELD v RETURN v", "takes 1 argument"),
    ] {
        assert_arity(
            db,
            &query.replace("P.", &format!("{plugin}.")),
            &takes.replace("P.", &format!("{plugin}.")),
        )
        .await;
    }
    Ok(())
}

#[cfg(any(feature = "rhai-plugins", feature = "pyo3-plugins"))]
fn caps() -> uni_plugin::CapabilitySet {
    use uni_plugin::Capability;
    uni_plugin::CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::AggregateFn,
        Capability::Procedure,
    ])
}

#[cfg(feature = "rhai-plugins")]
#[tokio::test]
async fn rhai_calls_follow_the_declaration() -> Result<()> {
    const SCRIPT: &str = r#"
        fn uni_manifest() {
            let all = "user_handled";
            #{
                id: "cc.rh",
                version: "0.1.0",
                determinism: "pure",
                scalar_fns: [
                    #{ name: "one", args: ["float"], returns: "float" },
                    #{ name: "one_all", args: ["float"], returns: "float", null_handling: all },
                ],
                aggregate_fns: [
                    #{ name: "seen", args: ["float"], returns: "int", state: "int" },
                    #{ name: "seen_all", args: ["float"], returns: "int", state: "int",
                       null_handling: all },
                ],
                procedures: [
                    #{ name: "row", args: ["float"], yields: ["v:float"], mode: "read" },
                    #{ name: "row_no_null", args: ["float"], yields: ["v:float"], mode: "read",
                       null_handling: "propagate" },
                    #{ name: "misnamed", args: [], yields: ["v:float"], mode: "read" },
                    #{ name: "mistyped", args: [], yields: ["v:int"], mode: "read" },
                ],
            }
        }
        fn one(x) { 1.0 }
        fn one_all(x) { 1.0 }
        fn seen_init() { 0 }
        fn seen_accumulate(s, x) { s + 1 }
        fn seen_merge(a, b) { a + b }
        fn seen_finalize(s) { s }
        fn seen_all_init() { 0 }
        fn seen_all_accumulate(s, x) { s + 1 }
        fn seen_all_merge(a, b) { a + b }
        fn seen_all_finalize(s) { s }
        fn row(x) { [ #{ v: 1.0 } ] }
        fn row_no_null(x) { [ #{ v: 1.0 } ] }
        fn misnamed() { [ #{ w: 1.0 } ] }
        fn mistyped() { [ #{ v: 1.5 } ] }
    "#;
    let db = Uni::in_memory().build().await?;
    db.load_rhai_plugin(&uni_plugin_rhai::RhaiLoader::new(), SCRIPT, &caps())?;
    assert_null_policies(&db, "cc.rh").await?;
    for name in ["misnamed", "mistyped"] {
        for query in [
            format!("CALL cc.rh.{name}() YIELD v RETURN v"),
            format!("CALL cc.rh.{name}()"),
        ] {
            assert!(
                db.session().query(&query).await.is_err(),
                "{query}: a wrong output is an error, never null"
            );
        }
    }
    Ok(())
}

/// A manifest that says something the loader does not know is not loaded as
/// though it said nothing.
#[cfg(feature = "rhai-plugins")]
#[tokio::test]
async fn a_rhai_manifest_is_read_whole() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let load = |head: &str, entry: &str| {
        let script = format!(
            r#"fn uni_manifest() {{ #{{ id: "cc.m", version: "0.1.0", {head}
                 scalar_fns: [ #{{ name: "f", args: [], returns: "int" {entry} }} ] }} }}
               fn f() {{ 1 }}"#
        );
        db.load_rhai_plugin(&uni_plugin_rhai::RhaiLoader::new(), &script, &caps())
    };
    for (head, entry, named) in [
        (r#"determinism: "pur","#, "", "pur"),
        (r#"determinsm: "pure","#, "", "determinsm"),
        ("", r#", null_handling: "skip""#, "skip"),
        ("", r#", nullHandling: "propagate""#, "nullHandling"),
    ] {
        let err = load(head, entry).expect_err(named).to_string();
        assert!(err.contains(named), "{err}");
    }
    load(r#"determinism: "session","#, "")?;
    Ok(())
}

#[cfg(feature = "pyo3-plugins")]
#[tokio::test]
async fn python_calls_follow_the_declaration() -> Result<()> {
    use pyo3::Python;
    const MODULE: &str = r#"
db.set_plugin_id("cc.py")
db.set_version("0.1.0")

@db.scalar_fn("one", args=["float"], returns="float")
def one(x):
    return 1.0

@db.scalar_fn("one_all", args=["float"], returns="float", null_handling="user_handled")
def one_all(x):
    return 1.0

class Seen:
    @staticmethod
    def init():
        return 0

    @staticmethod
    def accumulate(state, x):
        return state + 1

    @staticmethod
    def merge(a, b):
        return a + b

    @staticmethod
    def finalize(state):
        return state

db.aggregate_fn("seen", args=["float"], returns="int")(Seen)
db.aggregate_fn("seen_all", args=["float"], returns="int", null_handling="user_handled")(Seen)

@db.procedure("row", args=["float"], yields=["v:float"], mode="read")
def row(x):
    return [{"v": 1.0}]

@db.procedure("row_no_null", args=["float"], yields=["v:float"], mode="read",
              null_handling="propagate")
def row_no_null(x):
    return [{"v": 1.0}]
"#;
    Python::initialize();
    let db = Uni::in_memory().build().await?;
    let loader = uni_plugin_pyo3::PythonPluginLoader::with_default_plugin_id("cc.py");
    Python::attach(|py| db.load_python_plugin(py, &loader, MODULE, "cc.py", &caps()))?;
    assert_null_policies(&db, "cc.py").await
}

/// Native providers, which declare defaults and may return any batch.
mod native {
    use std::sync::Arc;

    use anyhow::Result;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::execution::SendableRecordBatchStream;
    use datafusion::logical_expr::{ColumnarValue, Volatility};
    use datafusion::scalar::ScalarValue;
    use uni_db::{Uni, Value};
    use uni_plugin::adapter_common::batch_builder::batch_into_stream;
    use uni_plugin::traits::procedure::{
        ArgNames, GraphReads, NamedArgType, ProcedureContext, ProcedureMode, ProcedurePlugin,
        ProcedureSignature,
    };
    use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};
    use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

    use super::{assert_arity, column};

    /// `ccn.add(a, b = 10, c = 100)`: yields `total` in a column called
    /// `column`.
    struct Add {
        signature: ProcedureSignature,
        column: &'static str,
    }

    impl ProcedurePlugin for Add {
        fn signature(&self) -> &ProcedureSignature {
            &self.signature
        }

        fn invoke(
            &self,
            _ctx: ProcedureContext<'_>,
            args: &[ColumnarValue],
        ) -> Result<SendableRecordBatchStream, FnError> {
            assert_eq!(args.len(), 3, "every declared argument is passed");
            let total = args
                .iter()
                .map(|a| match a {
                    ColumnarValue::Scalar(ScalarValue::Int64(Some(n))) => Ok(*n),
                    other => Err(FnError::new(0x600, format!("got {other:?}"))),
                })
                .sum::<Result<i64, _>>()?;
            let column: ArrayRef = Arc::new(Int64Array::from(vec![total]));
            let batch = RecordBatch::try_from_iter([(self.column, column)])
                .map_err(|e| FnError::new(0x600, e.to_string()))?;
            Ok(batch_into_stream(batch))
        }
    }

    fn register(db: &Uni, local: &str, column: &'static str) -> Result<()> {
        let arg = |name: &str, default: Option<i64>| NamedArgType {
            name: name.into(),
            names: ArgNames::Nothing,
            ty: ArgType::Primitive(DataType::Int64),
            default: default.map(|n| ScalarValue::Int64(Some(n))),
            doc: String::new(),
        };
        let signature = ProcedureSignature {
            args: vec![arg("a", None), arg("b", Some(10)), arg("c", Some(100))],
            yields: Schema::new(vec![Field::new("total", DataType::Int64, true)])
                .fields()
                .iter()
                .map(|f| f.as_ref().clone())
                .collect(),
            reads: GraphReads::Nothing,
            mode: ProcedureMode::Read,
            side_effects: uni_plugin::SideEffects::ReadOnly,
            null_handling: NullHandling::PropagateNulls,
            docs: String::new(),
        };
        let caps = CapabilitySet::from_iter_of([Capability::Procedure]);
        let mut r = PluginRegistrar::new(PluginId::new("ccn"), &caps, db.plugin_registry());
        r.procedure(
            QName::new("ccn", local),
            signature.clone(),
            Arc::new(Add { signature, column }),
        )?;
        r.commit_to_registry()?;
        Ok(())
    }

    /// A scalar of one float that answers 1.0 for every row, whatever its
    /// argument.
    struct One(FnSignature);

    impl ScalarPluginFn for One {
        fn signature(&self) -> &FnSignature {
            &self.0
        }

        fn invoke(&self, _args: &[ColumnarValue], _rows: usize) -> Result<ColumnarValue, FnError> {
            Ok(ColumnarValue::Scalar(ScalarValue::Float64(Some(1.0))))
        }
    }

    /// `PropagateNulls` answers `NULL` for a `NULL` argument, and
    /// `UserHandled` what the function says.
    #[tokio::test]
    async fn a_scalar_follows_its_null_handling() -> Result<()> {
        let db = Uni::in_memory().build().await?;
        for (local, null_handling) in [
            ("propagates", NullHandling::PropagateNulls),
            ("handles", NullHandling::UserHandled),
        ] {
            let signature = FnSignature {
                args: vec![ArgType::Primitive(DataType::Float64)],
                returns: ArgType::Primitive(DataType::Float64),
                volatility: Volatility::Immutable,
                null_handling,
            };
            let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
            let id = PluginId::new(format!("ccs_{local}"));
            let mut r = PluginRegistrar::new(id, &caps, db.plugin_registry());
            r.scalar_fn(
                QName::new(format!("ccs_{local}"), "one"),
                signature.clone(),
                Arc::new(One(signature)),
            )?;
            r.commit_to_registry()?;
        }
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:N {k: 1, x: 1.0}), (:N {k: 2})")
            .await?;
        tx.commit().await?;
        let one = Value::Float(1.0);
        for (local, for_null) in [("propagates", Value::Null), ("handles", one.clone())] {
            let query = format!("MATCH (n:N) RETURN ccs_{local}.one(n.x) ORDER BY n.k");
            let got = column(&db, &query).await?;
            assert_eq!(got, [one.clone(), for_null], "{query}");
        }
        Ok(())
    }

    /// An omitted argument is the declared default, on both engines, and a
    /// `NULL` argument is not one.
    #[tokio::test]
    async fn omitted_arguments_take_their_defaults() -> Result<()> {
        let db = Uni::in_memory().build().await?;
        register(&db, "add", "total")?;
        for (args, total) in [("1", 111), ("1, 2", 103), ("1, 2, 3", 6)] {
            for query in [
                format!("CALL ccn.add({args}) YIELD total RETURN total"),
                format!("CALL ccn.add({args})"),
            ] {
                assert_eq!(column(&db, &query).await?, [Value::Int(total)], "{query}");
            }
        }
        for query in [
            "CALL ccn.add(1, null) YIELD total RETURN total",
            "CALL ccn.add(1, null)",
        ] {
            assert!(column(&db, query).await?.is_empty(), "{query}");
        }
        let signature = "takes 1 to 3 arguments, got 0; signature: \
                         ccn.add(a: INTEGER, b: INTEGER = 10, c: INTEGER = 100)";
        assert_arity(&db, "CALL ccn.add() YIELD total RETURN total", signature).await;
        assert_arity(
            &db,
            "CALL ccn.add(1, 2, 3, 4)",
            "takes 1 to 3 arguments, got 4",
        )
        .await;
        Ok(())
    }

    /// A declared output the procedure does not return is an error that names
    /// it, on both engines.
    #[tokio::test]
    async fn a_missing_output_is_an_error() -> Result<()> {
        let db = Uni::in_memory().build().await?;
        register(&db, "misnamed", "totals")?;
        for query in [
            "CALL ccn.misnamed(1) YIELD total RETURN total",
            "UNWIND [1, 2] AS a CALL ccn.misnamed(a) YIELD total RETURN total",
            "CALL ccn.misnamed(1)",
        ] {
            let err = db.session().query(query).await.expect_err(query);
            let message = format!("{err:#}");
            assert!(message.contains("total"), "{query}: {message}");
        }
        Ok(())
    }
}

/// A declared aggregate has no partial state, so its groups cannot be spilled.
/// A query whose groups pass the memory limit is refused by name; the same rows
/// in few groups are answered under the same limit.
#[tokio::test]
async fn an_aggregate_that_cannot_spill_is_named_when_memory_runs_out() -> Result<()> {
    const LIMIT: usize = 8 << 20;
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CALL uni.plugin.declareAggregate('d.total', '0', '$state + $x', '$state', 'int', '[\"x\"]')",
    )
    .await?;
    tx.commit().await?;

    let session = db.session();
    let run = |groups: i64| {
        session
            .query_with(
                "UNWIND range(1, 250) AS a UNWIND range(1, 400) AS b \
                 WITH (a * 1000 + b) % $groups AS k, d.total(b) AS s \
                 RETURN sum(s) AS total",
            )
            .param("groups", groups)
            .max_memory(LIMIT)
            .fetch_all()
    };

    let few = run(10).await?;
    assert_eq!(few.rows()[0].get::<i64>("total")?, 250 * (400 * 401 / 2));

    // Every row is a group of its own.
    match run(1_000_000).await {
        Err(UniError::MemoryLimitExceeded {
            limit_bytes,
            message,
        }) => {
            assert_eq!(limit_bytes, LIMIT);
            assert!(message.contains("`d.total`"), "{message}");
            assert!(message.contains("no partial state"), "{message}");
        }
        other => panic!("expected MemoryLimitExceeded, got {other:?}"),
    }
    Ok(())
}

/// A plugin's procedure may start a statement that writes. It was taken for an
/// administrative procedure, which may not.
#[tokio::test]
async fn a_statement_that_begins_with_a_call_may_write() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    session
        .run(
            "CALL uni.plugin.declareProcedure('d.three', 'UNWIND [1, 2, 3] AS i RETURN i', \
             'READ', '[]')",
        )
        .await?;
    for (write, rows) in [
        ("CREATE (:Row {text: row_json})", 3),
        ("MERGE (:Row {text: row_json})", 3),
        ("MATCH (r:Row {text: row_json}) SET r.seen = true", 3),
        ("MATCH (r:Row {text: row_json}) DELETE r", 0),
    ] {
        session
            .run(format!("CALL d.three() YIELD row_json {write}"))
            .await?;
        let query = "MATCH (r:Row) RETURN r.text AS v";
        assert_eq!(column(&db, query).await?.len(), rows, "{write}");
    }
    // It reads the same on its own.
    let read = "CALL d.three() YIELD row_json RETURN row_json AS v";
    assert_eq!(column(&db, read).await?.len(), 3);
    Ok(())
}
