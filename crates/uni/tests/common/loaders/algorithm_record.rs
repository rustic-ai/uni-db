// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A guest algorithm that returns one row of strings (#376), on every loader.
//!
//! An algorithm whose yields are all `string` returns its output instead of
//! emitting it, and yields one row per call whatever the projection holds. The
//! loaders refused the declaration, so a string a guest had computed could not
//! leave it.
//!
//! The WASM and Extism guests are hand-assembled from text, so the tests need
//! no prebuilt fixture.

// Rust guideline compliant

use uni_db::{DataType, Uni};
use uni_plugin::{Capability, CapabilitySet};

/// The projection every call here gives: three vertices, one edge.
const GRAPH: &str = "{nodeLabels: ['Node'], edgeTypes: ['LINKS']}";

async fn build_db() -> anyhow::Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Node")
        .property("name", DataType::String)
        .done()
        .label("Empty")
        .done()
        .edge_type("LINKS", &["Node"], &["Node"])
        .done()
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Node {name: 'A'})-[:LINKS]->(:Node {name: 'B'}), (:Node {name: 'C'})")
        .await?;
    tx.commit().await?;
    Ok(db)
}

fn caps() -> CapabilitySet {
    CapabilitySet::from_iter_of([
        Capability::Algorithm,
        Capability::GraphCompute,
        Capability::HostQuery {
            read_only: true,
            scopes: uni_plugin::AllowList::everything(),
        },
    ])
}

/// The `packet` of every row `query` returns.
async fn packets(db: &Uni, query: &str) -> anyhow::Result<Vec<String>> {
    db.session()
        .query(query)
        .await?
        .rows()
        .iter()
        .map(|row| Ok(row.get::<String>("packet")?))
        .collect()
}

async fn error_of(db: &Uni, query: &str) -> String {
    match db.session().query(query).await {
        Ok(rows) => panic!("{query}: refused, got {} rows", rows.rows().len()),
        Err(e) => format!("{e:#}"),
    }
}

/// `0x869`, the declared output is not the one produced.
const NOT_THE_DECLARED_OUTPUT: &str = "code=2153";
/// `0x864`, the session's memory is used up.
const TOO_LARGE: &str = "code=2148";

#[cfg(feature = "rhai-plugins")]
mod rhai {
    use super::*;

    const SCRIPT: &str = r#"
        fn uni_manifest() {
            #{
                id: "t.rec",
                version: "0.1.0",
                determinism: "pure",
                algorithms: [
                    #{ name: "result", args: [], yields: ["packet:string"] },
                    #{ name: "echo", args: ["string"], yields: ["packet:string"] },
                    #{ name: "large", args: ["int"], yields: ["packet:string"] },
                    #{ name: "pair", args: [], yields: ["packet:string", "note:string"] },
                    #{ name: "short", args: [], yields: ["packet:string", "note:string"] },
                    #{ name: "extra", args: [], yields: ["packet:string"] },
                    #{ name: "number", args: [], yields: ["packet:string"] },
                    #{ name: "silent", args: [], yields: ["packet:string"] },
                    #{ name: "emits", args: [], yields: ["packet:string"] },
                    #{ name: "degree", args: [], yields: ["nodeId:int", "score:float"] },
                ],
            }
        }
        fn result(gc) { return "checkpoint"; }
        fn echo(gc, s) { s }
        fn large(gc, n) { let s = "x"; s.pad(n, "x"); s }
        fn pair(gc) { #{ note: "é\n\"😀\"", packet: "p" } }
        fn short(gc) { #{ packet: "p" } }
        fn extra(gc) { #{ packet: "p", other: "o" } }
        fn number(gc) { 7 }
        fn silent(gc) { }
        fn emits(gc) {
            gc.emit("packet", gc.degrees(gc.graph(), "out"));
            "checkpoint"
        }
        fn degree(gc) {
            gc.emit("score", gc.degrees(gc.graph(), "out"));
            "ignored"
        }
    "#;

    async fn db_with(caps: &CapabilitySet) -> anyhow::Result<Uni> {
        let db = build_db().await?;
        db.load_rhai_plugin(&uni_plugin_rhai::RhaiLoader::new(), SCRIPT, caps)?;
        Ok(db)
    }

    #[tokio::test]
    async fn one_row_per_call_whatever_the_projection() -> anyhow::Result<()> {
        let db = db_with(&caps()).await?;
        let one = format!("CALL t.rec.result({GRAPH}) YIELD packet RETURN packet");
        assert_eq!(packets(&db, &one).await?, ["checkpoint"]);
        // No vertex at all.
        let none = "CALL t.rec.result({nodeLabels: ['Empty'], edgeTypes: ['LINKS']}) \
                    YIELD packet RETURN packet";
        assert_eq!(packets(&db, none).await?, ["checkpoint"]);
        // One per input, each its own.
        let two = format!(
            "UNWIND ['a', 'b'] AS s CALL t.rec.echo(s, {GRAPH}) YIELD packet \
             RETURN packet ORDER BY packet"
        );
        assert_eq!(packets(&db, &two).await?, ["a", "b"]);
        let correlated = format!(
            "UNWIND ['a', 'b'] AS s CALL {{ WITH s CALL t.rec.echo(s, {GRAPH}) YIELD packet \
             RETURN packet }} RETURN packet ORDER BY packet"
        );
        assert_eq!(packets(&db, &correlated).await?, ["a", "b"]);
        // The other shape is unchanged: a row per vertex.
        let rows = db
            .session()
            .query(&format!(
                "CALL t.rec.degree({GRAPH}) YIELD nodeId, score RETURN nodeId, score"
            ))
            .await?;
        assert_eq!(rows.rows().len(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn the_string_arrives_as_it_was_returned() -> anyhow::Result<()> {
        let db = db_with(&caps()).await?;
        let rows = db
            .session()
            .query(&format!(
                "CALL t.rec.pair({GRAPH}) YIELD packet, note RETURN packet, note"
            ))
            .await?;
        assert_eq!(rows.rows().len(), 1);
        assert_eq!(rows.rows()[0].get::<String>("packet")?, "p");
        assert_eq!(rows.rows()[0].get::<String>("note")?, "é\n\"😀\"");
        let escaped = "a\\nb\nc\u{0}é";
        let rows = db
            .session()
            .query_with(&format!(
                "CALL t.rec.echo($s, {GRAPH}) YIELD packet RETURN packet"
            ))
            .param("s", escaped)
            .fetch_all()
            .await?;
        assert_eq!(rows.rows()[0].get::<String>("packet")?, escaped);
        let large = packets(
            &db,
            &format!("CALL t.rec.large(858172, {GRAPH}) YIELD packet RETURN packet"),
        )
        .await?;
        assert_eq!(large.len(), 1);
        assert_eq!(large[0].len(), 858_172);
        Ok(())
    }

    #[tokio::test]
    async fn a_write_in_the_same_transaction_reads_it() -> anyhow::Result<()> {
        let db = db_with(&caps()).await?;
        let tx = db.session().tx().await?;
        tx.execute(&format!(
            "CALL t.rec.result({GRAPH}) YIELD packet CREATE (:Packet {{body: packet}})"
        ))
        .await?;
        tx.commit().await?;
        assert_eq!(
            packets(&db, "MATCH (p:Packet) RETURN p.body AS packet").await?,
            ["checkpoint"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn another_output_than_the_declared_one_is_refused() -> anyhow::Result<()> {
        let db = db_with(&caps()).await?;
        for name in ["short", "extra", "number", "silent", "emits"] {
            let text = error_of(
                &db,
                &format!("CALL t.rec.{name}({GRAPH}) YIELD packet RETURN packet"),
            )
            .await;
            assert!(text.contains(NOT_THE_DECLARED_OUTPUT), "{name}: {text}");
        }
        Ok(())
    }

    /// A string beyond the plugin's memory grant fails the call, and the
    /// statement that would have stored it stores nothing.
    #[tokio::test]
    async fn an_oversized_record_is_refused_and_stores_nothing() -> anyhow::Result<()> {
        let mut limited = caps();
        limited.insert(Capability::GraphComputeArenaBytes(1_000));
        let db = db_with(&limited).await?;
        let fits = format!("CALL t.rec.large(1000, {GRAPH}) YIELD packet RETURN packet");
        assert_eq!(packets(&db, &fits).await?[0].len(), 1_000);

        let tx = db.session().tx().await?;
        let err = tx
            .execute(&format!(
                "UNWIND [10, 1001] AS n CALL t.rec.large(n, {GRAPH}) YIELD packet \
                 CREATE (:Packet {{body: packet}})"
            ))
            .await
            .expect_err("1001 bytes are more than were granted");
        let text = format!("{err:#}");
        assert!(text.contains(TOO_LARGE), "{text}");
        tx.rollback();
        assert!(
            packets(&db, "MATCH (p:Packet) RETURN p.body AS packet")
                .await?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn strings_beside_vertex_columns_are_refused_at_load() -> anyhow::Result<()> {
        let db = build_db().await?;
        let script = r#"
            fn uni_manifest() {
                #{ id: "t.mixed", version: "0.1.0",
                   algorithms: [#{ name: "m", args: [], yields: ["score:float", "packet:string"] }] }
            }
            fn m(gc) { "x" }
        "#;
        let err = db
            .load_rhai_plugin(&uni_plugin_rhai::RhaiLoader::new(), script, &caps())
            .expect_err("the two shapes do not mix")
            .to_string();
        assert!(err.contains("mixed record and vertex output"), "{err}");
        Ok(())
    }
}

#[cfg(feature = "wasm-plugins")]
mod wasm {
    use super::*;
    use std::sync::Arc;
    use uni_plugin_builtin::algorithms::graph_compute::GraphComputeRegistry;

    const MANIFEST: &str = r#"{"id":"t.wr","version":"0.1.0","capabilities":[{"kind":"graph-compute"},{"kind":"host-query","read_only":true,"scopes":["**"]}]}"#;

    /// Algorithms are told apart by qname length inside the guest (6 and 7
    /// bytes): the first returns a JSON string, the second nothing.
    const REGISTER: &str = r#"{"entries":[{"kind":"algorithm","qname":"t.wr.r","args":[],"yields":["packet:string"]},{"kind":"algorithm","qname":"t.wr.nn","args":[],"yields":["packet:string"]}]}"#;
    const RECORD: &str = r#""check\npoint""#;

    fn guest_wat() -> String {
        let manifest_len = MANIFEST.len();
        let manifest = MANIFEST.replace('"', "\\\"");
        let register_len = REGISTER.len();
        let register = REGISTER.replace('"', "\\\"");
        let record_len = RECORD.len();
        let record = RECORD.replace('\\', "\\\\").replace('"', "\\\"");
        format!(
            r#"
(component
  (core module $m
    (memory (export "memory") 1)
    (global $bump (mut i32) (i32.const 8192))
    (func (export "realloc") (param i32 i32) (param $align i32) (param $size i32) (result i32)
      (local $p i32)
      (local.set $p (i32.and
        (i32.add (global.get $bump) (i32.sub (local.get $align) (i32.const 1)))
        (i32.xor (i32.sub (local.get $align) (i32.const 1)) (i32.const -1))))
      (global.set $bump (i32.add (local.get $p) (local.get $size)))
      (local.get $p))
    (data (i32.const 256) "{manifest}")
    (data (i32.const 1024) "{register}")
    (data (i32.const 4000) "{record}")
    (func (export "manifest") (result i32)
      (i32.store (i32.const 0) (i32.const 256))
      (i32.store (i32.const 4) (i32.const {manifest_len}))
      (i32.const 0))
    (func (export "register") (result i32)
      (i32.store (i32.const 8) (i32.const 1024))
      (i32.store (i32.const 12) (i32.const {register_len}))
      (i32.const 8))
    (func (export "invoke-algorithm") (param $qp i32) (param $ql i32) (param i32 i32) (result i32)
      (i32.store8 (i32.const 32) (i32.const 0))
      (i32.store (i32.const 36) (i32.const 4000))
      (i32.store (i32.const 40)
        (select (i32.const {record_len}) (i32.const 0)
          (i32.eq (local.get $ql) (i32.const 6))))
      (i32.const 32))
  )
  (core instance $i (instantiate $m))
  (type $fn-error' (record (field "code" u32) (field "message" string) (field "retryable" bool)))
  (export $fn-error "fn-error" (type $fn-error'))
  (type $res (result (list u8) (error $fn-error)))
  (func (export "manifest") (result string)
    (canon lift (core func $i "manifest") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  (func (export "register") (result string)
    (canon lift (core func $i "register") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  (func (export "invoke-algorithm") (param "qname" string) (param "args-ipc" (list u8)) (result $res)
    (canon lift (core func $i "invoke-algorithm") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
)
"#
        )
    }

    #[tokio::test]
    async fn a_component_returns_its_record_as_json() -> anyhow::Result<()> {
        let db = build_db().await?;
        let bytes = wat::parse_str(guest_wat())?;
        let loader =
            uni_plugin_wasm::WasmLoader::new().with_graph(Arc::new(GraphComputeRegistry::new()));
        db.load_wasm_component(&loader, &bytes, &caps(), &caps())?;
        let call = |name: &str| format!("CALL t.wr.{name}({GRAPH}) YIELD packet RETURN packet");
        assert_eq!(packets(&db, &call("r")).await?, ["check\npoint"]);
        let text = error_of(&db, &call("nn")).await;
        assert!(text.contains(NOT_THE_DECLARED_OUTPUT), "{text}");
        Ok(())
    }
}

#[cfg(feature = "extism-plugins")]
mod extism {
    use super::*;
    use std::sync::Arc;
    use uni_plugin_builtin::algorithms::graph_compute::GraphComputeRegistry;

    const MANIFEST: &str = r#"{"id":"t.xr","version":"0.1.0","abi-extism":"^1","capabilities":[{"kind":"graph-compute"},{"kind":"host-query","read_only":true,"scopes":["**"]}]}"#;
    const REGISTER: &str = r#"{"entries":[{"kind":"algorithm","qname":"t.xr.r","args":[],"yields":["packet:string","note:string"]},{"kind":"algorithm","qname":"t.xr.nn","args":[],"yields":["packet:string"]}]}"#;
    const RECORD: &str = r#"{"note":"n","packet":"checkpoint"}"#;

    fn guest_wat() -> String {
        let quoted = |s: &str| s.replace('"', "\\\"");
        let (manifest, register, record) = (quoted(MANIFEST), quoted(REGISTER), quoted(RECORD));
        let (manifest_len, register_len, record_len) =
            (MANIFEST.len(), REGISTER.len(), RECORD.len());
        format!(
            r#"
(module
  (import "extism:host/env" "alloc" (func $alloc (param i64) (result i64)))
  (import "extism:host/env" "store_u8" (func $store_u8 (param i64 i32)))
  (import "extism:host/env" "output_set" (func $output_set (param i64 i64)))
  (memory 1)
  (data (i32.const 256) "{manifest}")
  (data (i32.const 2048) "{register}")
  (data (i32.const 4000) "{record}")
  ;; Copy `len` bytes at `src` into a fresh kernel block; return its offset.
  (func $copy (param $src i32) (param $len i32) (result i64)
    (local $p i64) (local $i i32)
    (local.set $p (call $alloc (i64.extend_i32_u (local.get $len))))
    (block $done
      (loop $next
        (br_if $done (i32.ge_u (local.get $i) (local.get $len)))
        (call $store_u8
          (i64.add (local.get $p) (i64.extend_i32_u (local.get $i)))
          (i32.load8_u (i32.add (local.get $src) (local.get $i))))
        (local.set $i (i32.add (local.get $i) (i32.const 1)))
        (br $next)))
    (local.get $p))
  (func $answer (param $src i32) (param $len i32) (result i32)
    (call $output_set (call $copy (local.get $src) (local.get $len))
      (i64.extend_i32_u (local.get $len)))
    (i32.const 0))
  (func (export "manifest") (result i32)
    (call $answer (i32.const 256) (i32.const {manifest_len})))
  (func (export "register") (result i32)
    (call $answer (i32.const 2048) (i32.const {register_len})))
  (func (export "algo_t_xr_r_invoke") (result i32)
    (call $answer (i32.const 4000) (i32.const {record_len})))
  (func (export "algo_t_xr_nn_invoke") (result i32) (i32.const 0)))
"#
        )
    }

    #[tokio::test]
    async fn an_extism_guest_returns_its_record_as_json() -> anyhow::Result<()> {
        let db = build_db().await?;
        let bytes = wat::parse_str(guest_wat())?;
        let mut loader = uni_plugin_extism::ExtismLoader::new();
        uni_plugin_extism::host_svc::register_default_host_svc(&mut loader);
        let loader = loader.with_graph(Arc::new(GraphComputeRegistry::new()));
        db.load_wasm_extism(&loader, &bytes, &caps(), &caps())?;
        let call = |name: &str| format!("CALL t.xr.{name}({GRAPH}) YIELD packet RETURN packet");
        assert_eq!(packets(&db, &call("r")).await?, ["checkpoint"]);
        let text = error_of(&db, &call("nn")).await;
        assert!(text.contains(NOT_THE_DECLARED_OUTPUT), "{text}");
        Ok(())
    }
}

#[cfg(feature = "pyo3-plugins")]
mod python {
    use super::*;
    use pyo3::Python;

    const MODULE: &str = r#"
db.set_plugin_id("t.pr")
db.set_version("0.1.0")

@db.algorithm("result", args=[], yields=["packet:string"])
def result(gc):
    return "check\npoint \u00e9\U0001F600"

@db.algorithm("pair", args=[], yields=["packet:string", "note:string"])
def pair(gc):
    return {"note": "n", "packet": "p"}

@db.algorithm("none", args=[], yields=["packet:string"])
def none(gc):
    pass

@db.algorithm("null_field", args=[], yields=["packet:string", "note:string"])
def null_field(gc):
    return {"note": None, "packet": "p"}
"#;

    #[tokio::test]
    async fn a_python_function_returns_a_string_or_a_dict() -> anyhow::Result<()> {
        Python::initialize();
        let db = build_db().await?;
        let loader = uni_plugin_pyo3::PythonPluginLoader::with_default_plugin_id("t.pr");
        Python::attach(|py| db.load_python_plugin(py, &loader, MODULE, "t.pr", &caps()))?;
        let call = |name: &str| format!("CALL t.pr.{name}({GRAPH}) YIELD packet RETURN packet");
        assert_eq!(packets(&db, &call("result")).await?, ["check\npoint é😀"]);
        assert_eq!(packets(&db, &call("pair")).await?, ["p"]);
        for name in ["none", "null_field"] {
            let text = error_of(&db, &call(name)).await;
            assert!(text.contains(NOT_THE_DECLARED_OUTPUT), "{name}: {text}");
        }
        Ok(())
    }
}
