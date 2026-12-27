// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A failing guest algorithm keeps the guest's error code, on every loader.
//!
//! The scalar, aggregate and procedure adapters hand a guest failure to the
//! caller as a `FnError`: a plugin-range code (`0x100` and above) with the
//! guest's message and retry hint, `FnError::CODE_GUEST_FAILED` (0x06) for a
//! trap or a misused reserved code, `FnError::CODE_RESOURCE_LIMIT` (0x04) for
//! exhausted fuel. The algorithm adapters did not: each turned the failure
//! into a bare execution-error string, so the code was gone (a WASM guest's
//! `fn-error`, an Extism guest's return code, a kernel error a Rhai or Python
//! guest let propagate). A failure now reads
//! `plugin fn error (code=<n>, retryable=<b>): ...`, as a procedure's does.
//!
//! The WASM and Extism guests are hand-assembled from text, so the tests need
//! no prebuilt fixture.

// Rust guideline compliant

use uni_db::{DataType, Uni};
use uni_plugin::{Capability, CapabilitySet};

/// A two-vertex graph with one edge.
async fn build_graph(db: &Uni) -> anyhow::Result<()> {
    db.schema()
        .label("Node")
        .property("name", DataType::String)
        .done()
        .edge_type("LINKS", &["Node"], &["Node"])
        .done()
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Node {name: 'A'})-[:LINKS]->(:Node {name: 'B'})")
        .await?;
    tx.commit().await?;
    Ok(())
}

/// Call the zero-argument algorithm `qname` and return the error's text.
async fn call_err(db: &Uni, qname: &str) -> String {
    let query = format!(
        "CALL {qname}({{nodeLabels: ['Node'], edgeTypes: ['LINKS']}}) \
         YIELD nodeId, score RETURN nodeId, score"
    );
    match db.session().query(&query).await {
        Ok(rows) => panic!("{qname}: the guest fails, got {} rows", rows.rows().len()),
        Err(e) => format!("{e:#}"),
    }
}

fn assert_code(text: &str, code: u32, retryable: bool) {
    // Carried as the `FnError` itself (DataFusion's `External`), not as text
    // inside another error's message.
    let want = format!("External error: plugin fn error (code={code}, retryable={retryable})");
    assert!(text.contains(&want), "expected `{want}` in: {text}");
}

fn graph_caps() -> CapabilitySet {
    CapabilitySet::from_iter_of([
        Capability::Algorithm,
        Capability::GraphCompute,
        Capability::HostQuery {
            read_only: true,
            scopes: uni_plugin::AllowList::everything(),
        },
    ])
}

fn host_grants() -> CapabilitySet {
    CapabilitySet::from_iter_of([
        Capability::GraphCompute,
        Capability::HostQuery {
            read_only: true,
            scopes: uni_plugin::AllowList::everything(),
        },
    ])
}

#[cfg(feature = "rhai-plugins")]
mod rhai {
    use super::*;

    const SCRIPT: &str = r#"
        fn uni_manifest() {
            #{
                id: "t.rg",
                version: "0.1.0",
                determinism: "pure",
                algorithms: [
                    #{ name: "code", args: [], yields: ["nodeId:int", "score:float"] },
                    #{ name: "plain", args: [], yields: ["nodeId:int", "score:float"] },
                    #{ name: "kernel", args: [], yields: ["nodeId:int", "score:float"] },
                    #{ name: "reserved", args: [], yields: ["nodeId:int", "score:float"] },
                    #{ name: "spin", args: [], yields: ["nodeId:int", "score:float"] },
                ],
            }
        }
        fn code(gc) { throw #{ code: 0x150, message: "boom", retryable: true }; }
        fn plain(gc) { throw "boom"; }
        fn kernel(gc) { gc.frontier(gc.graph(), [123456789]); }
        fn reserved(gc) { throw #{ code: 3, message: "boom" }; }
        fn spin(gc) { let i = 0; loop { i += 1; } }
    "#;

    async fn db() -> anyhow::Result<Uni> {
        let db = Uni::in_memory().build().await?;
        build_graph(&db).await?;
        db.load_rhai_plugin(&uni_plugin_rhai::RhaiLoader::new(), SCRIPT, &graph_caps())?;
        Ok(db)
    }

    #[tokio::test]
    async fn a_thrown_plugin_code_reaches_the_caller() -> anyhow::Result<()> {
        let text = call_err(&db().await?, "t.rg.code").await;
        assert_code(&text, 0x150, true);
        assert!(text.contains("boom"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn a_kernel_error_keeps_its_code() -> anyhow::Result<()> {
        let text = call_err(&db().await?, "t.rg.kernel").await;
        assert_code(&text, 0x868, false);
        Ok(())
    }

    #[tokio::test]
    async fn any_other_failure_is_a_guest_failure() -> anyhow::Result<()> {
        let db = db().await?;
        for qname in ["t.rg.plain", "t.rg.reserved"] {
            let text = call_err(&db, qname).await;
            assert_code(&text, 0x06, false);
            assert!(text.contains("boom"), "{qname}: {text}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn exhausted_fuel_is_a_resource_limit() -> anyhow::Result<()> {
        let query = "CALL t.rg.spin({nodeLabels: ['Node'], edgeTypes: ['LINKS']}) \
                     YIELD nodeId, score RETURN nodeId, score";
        // Typed, with the plugin and the limit, where the text used to be all
        // there was.
        match db().await?.session().query(query).await {
            Err(uni_db::UniError::PluginLimitExceeded { plugin, limit, .. }) => {
                assert_eq!(plugin, "t.rg");
                assert_eq!(limit, uni_db::PluginLimit::Fuel);
            }
            Err(e) => panic!("exhausted fuel is not a limit: {e:?}"),
            Ok(_) => panic!("a script without end returned"),
        }
        Ok(())
    }
}

#[cfg(feature = "wasm-plugins")]
mod wasm {
    use super::*;
    use std::sync::Arc;
    use uni_plugin_builtin::algorithms::graph_compute::GraphComputeRegistry;

    const MANIFEST: &str = r#"{"id":"t.wg","version":"0.1.0","capabilities":[{"kind":"graph-compute"},{"kind":"host-query","read_only":true,"scopes":["**"]}]}"#;

    /// Algorithms are told apart by qname length inside the guest (6, 7 and 8
    /// bytes).
    const REGISTER: &str = r#"{"entries":[
 {"kind":"algorithm","qname":"t.wg.c","args":[],"yields":["nodeId:int","score:float"]},
 {"kind":"algorithm","qname":"t.wg.rr","args":[],"yields":["nodeId:int","score:float"]},
 {"kind":"algorithm","qname":"t.wg.ttt","args":[],"yields":["nodeId:int","score:float"]}
]}"#;

    /// `invoke-algorithm` writes its `result<list<u8>, fn-error>` into a
    /// return area: discriminant (1 = err) at +0, the `fn-error` record at +4.
    fn guest_wat() -> String {
        let manifest_len = MANIFEST.len();
        let manifest = MANIFEST.replace('"', "\\\"");
        let register = REGISTER.replace('\n', "");
        let register_len = register.len();
        let register = register.replace('"', "\\\"");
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
    (data (i32.const 4000) "boom")
    (func (export "manifest") (result i32)
      (i32.store (i32.const 0) (i32.const 256))
      (i32.store (i32.const 4) (i32.const {manifest_len}))
      (i32.const 0))
    (func (export "register") (result i32)
      (i32.store (i32.const 8) (i32.const 1024))
      (i32.store (i32.const 12) (i32.const {register_len}))
      (i32.const 8))
    (func $fail (param $code i32) (param $retryable i32) (result i32)
      (i32.store8 (i32.const 32) (i32.const 1))
      (i32.store (i32.const 36) (local.get $code))
      (i32.store (i32.const 40) (i32.const 4000))
      (i32.store (i32.const 44) (i32.const 4))
      (i32.store8 (i32.const 48) (local.get $retryable))
      (i32.const 32))
    (func (export "invoke-algorithm") (param $qp i32) (param $ql i32) (param i32 i32) (result i32)
      (if (i32.eq (local.get $ql) (i32.const 8)) (then unreachable))
      (if (i32.eq (local.get $ql) (i32.const 7))
        (then (return (call $fail (i32.const 3) (i32.const 0)))))
      (call $fail (i32.const 0x150) (i32.const 1)))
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

    async fn db() -> anyhow::Result<Uni> {
        let db = Uni::in_memory().build().await?;
        build_graph(&db).await?;
        let bytes = wat::parse_str(guest_wat())?;
        let loader =
            uni_plugin_wasm::WasmLoader::new().with_graph(Arc::new(GraphComputeRegistry::new()));
        db.load_wasm_component(&loader, &bytes, &host_grants(), &graph_caps())?;
        Ok(db)
    }

    #[tokio::test]
    async fn a_plugin_range_code_reaches_the_caller() -> anyhow::Result<()> {
        let text = call_err(&db().await?, "t.wg.c").await;
        assert_code(&text, 0x150, true);
        assert!(text.contains("boom"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn a_reserved_code_or_a_trap_is_a_guest_failure() -> anyhow::Result<()> {
        let db = db().await?;
        for qname in ["t.wg.rr", "t.wg.ttt"] {
            let text = call_err(&db, qname).await;
            assert_code(&text, 0x06, false);
        }
        Ok(())
    }
}

#[cfg(feature = "extism-plugins")]
mod extism {
    use super::*;
    use std::sync::Arc;
    use uni_plugin_builtin::algorithms::graph_compute::GraphComputeRegistry;

    const MANIFEST: &str = r#"{"id":"t.xg","version":"0.1.0","abi-extism":"^1","capabilities":[{"kind":"graph-compute"},{"kind":"host-query","read_only":true,"scopes":["**"]}]}"#;
    const REGISTER: &str = r#"{"entries":[{"kind":"algorithm","qname":"t.xg.c","args":[],"yields":["nodeId:int","score:float"]},{"kind":"algorithm","qname":"t.xg.rr","args":[],"yields":["nodeId:int","score:float"]},{"kind":"algorithm","qname":"t.xg.ttt","args":[],"yields":["nodeId:int","score:float"]}]}"#;

    /// An Extism guest against the kernel imports: `manifest` / `register`
    /// copy their JSON into kernel memory and set it as the output; each
    /// algorithm export sets the error "boom" and returns its code, except
    /// `t.xg.ttt`, which traps.
    fn guest_wat() -> String {
        let manifest_len = MANIFEST.len();
        let manifest = MANIFEST.replace('"', "\\\"");
        let register_len = REGISTER.len();
        let register = REGISTER.replace('"', "\\\"");
        format!(
            r#"
(module
  (import "extism:host/env" "alloc" (func $alloc (param i64) (result i64)))
  (import "extism:host/env" "store_u8" (func $store_u8 (param i64 i32)))
  (import "extism:host/env" "output_set" (func $output_set (param i64 i64)))
  (import "extism:host/env" "error_set" (func $error_set (param i64)))
  (memory 1)
  (data (i32.const 256) "{manifest}")
  (data (i32.const 2048) "{register}")
  (data (i32.const 4000) "boom\00")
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
  (func (export "manifest") (result i32)
    (call $output_set (call $copy (i32.const 256) (i32.const {manifest_len}))
      (i64.const {manifest_len}))
    (i32.const 0))
  (func (export "register") (result i32)
    (call $output_set (call $copy (i32.const 2048) (i32.const {register_len}))
      (i64.const {register_len}))
    (i32.const 0))
  (func $fail (param $code i32) (result i32)
    (call $error_set (call $copy (i32.const 4000) (i32.const 5)))
    (local.get $code))
  (func (export "algo_t_xg_c_invoke") (result i32) (call $fail (i32.const 0x150)))
  (func (export "algo_t_xg_rr_invoke") (result i32) (call $fail (i32.const 3)))
  (func (export "algo_t_xg_ttt_invoke") (result i32) unreachable))
"#
        )
    }

    async fn db() -> anyhow::Result<Uni> {
        let db = Uni::in_memory().build().await?;
        build_graph(&db).await?;
        let bytes = wat::parse_str(guest_wat())?;
        let mut loader = uni_plugin_extism::ExtismLoader::new();
        uni_plugin_extism::host_svc::register_default_host_svc(&mut loader);
        let loader = loader.with_graph(Arc::new(GraphComputeRegistry::new()));
        db.load_wasm_extism(&loader, &bytes, &host_grants(), &graph_caps())?;
        Ok(db)
    }

    #[tokio::test]
    async fn a_plugin_range_code_reaches_the_caller() -> anyhow::Result<()> {
        let text = call_err(&db().await?, "t.xg.c").await;
        // An Extism guest has no retry hint.
        assert_code(&text, 0x150, false);
        assert!(text.contains("boom"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn a_reserved_code_or_a_trap_is_a_guest_failure() -> anyhow::Result<()> {
        let db = db().await?;
        for qname in ["t.xg.rr", "t.xg.ttt"] {
            let text = call_err(&db, qname).await;
            assert_code(&text, 0x06, false);
        }
        Ok(())
    }
}

#[cfg(feature = "pyo3-plugins")]
mod python {
    use super::*;
    use pyo3::Python;

    const MODULE: &str = r#"
db.set_plugin_id("t.pg")
db.set_version("0.1.0")

class GuestError(Exception):
    def __init__(self, code, message, retryable=False):
        super().__init__(message)
        self.code = code
        self.retryable = retryable

@db.algorithm("code", args=[], yields=["nodeId:int", "score:float"])
def code(gc):
    raise GuestError(0x150, "boom", retryable=True)

@db.algorithm("reserved", args=[], yields=["nodeId:int", "score:float"])
def reserved(gc):
    raise GuestError(3, "boom")

@db.algorithm("plain", args=[], yields=["nodeId:int", "score:float"])
def plain(gc):
    raise ValueError("boom")

@db.algorithm("kernel", args=[], yields=["nodeId:int", "score:float"])
def kernel(gc):
    gc.frontier(gc.graph(), [123456789])
"#;

    async fn db() -> anyhow::Result<Uni> {
        Python::initialize();
        let db = Uni::in_memory().build().await?;
        build_graph(&db).await?;
        let loader = uni_plugin_pyo3::PythonPluginLoader::with_default_plugin_id("t.pg");
        Python::attach(|py| db.load_python_plugin(py, &loader, MODULE, "t.pg", &graph_caps()))?;
        Ok(db)
    }

    #[tokio::test]
    async fn an_exception_with_a_plugin_code_reaches_the_caller() -> anyhow::Result<()> {
        let text = call_err(&db().await?, "t.pg.code").await;
        assert_code(&text, 0x150, true);
        assert!(text.contains("boom"), "{text}");
        Ok(())
    }

    #[tokio::test]
    async fn a_kernel_error_keeps_its_code() -> anyhow::Result<()> {
        let text = call_err(&db().await?, "t.pg.kernel").await;
        assert_code(&text, 0x868, false);
        Ok(())
    }

    #[tokio::test]
    async fn any_other_exception_is_a_guest_failure() -> anyhow::Result<()> {
        let db = db().await?;
        for qname in ["t.pg.reserved", "t.pg.plain"] {
            let text = call_err(&db, qname).await;
            assert_code(&text, 0x06, false);
            assert!(text.contains("boom"), "{qname}: {text}");
        }
        Ok(())
    }
}
