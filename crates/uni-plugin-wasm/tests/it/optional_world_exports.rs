//! A component exports only the worlds its `register` declares.
//!
//! The loader read every component's `manifest` and `register` through the
//! scalar world's bindings, which require an `invoke-scalar` export, so a
//! component that provides only procedures, aggregates or algorithms failed to
//! load (`scalar-plugin instantiate: no export `invoke-scalar` found`) unless
//! it exported a stub. Each world's exports are now required only when the
//! component registers an entry of that kind, and a component that registers
//! one without exporting its world is refused at load, naming the entry and
//! the missing export.
//!
//! The guest is a hand-assembled component (component-model WAT, assembled by
//! `wat`). The same guest pins a zero-argument aggregate: the accumulator gets
//! the group's row count through `update_rows`, and the batch it sends the
//! guest carries that many rows and no columns.

// Rust guideline compliant

use datafusion::scalar::ScalarValue;
use uni_plugin::traits::procedure::ProcedureContext;
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar, PluginRegistry, QName};
use uni_plugin_wasm::WasmLoader;

const MANIFEST: &str = r#"{"id":"t.opt","version":"0.1.0","capabilities":[]}"#;

const PROCEDURE: &str = r#"{"kind":"procedure","qname":"t.opt.zp","args":[],"yields":[]}"#;
const AGGREGATE: &str = r#"{"kind":"aggregate","qname":"t.opt.cnt","signature":{"args":[],"returns":{"kind":"primitive","arrow":"int64"}},"state":{"kind":"primitive","arrow":"binary"}}"#;
const SCALAR: &str = r#"{"kind":"scalar","qname":"t.opt.s","signature":{"args":[],"returns":{"kind":"primitive","arrow":"int64"}}}"#;

/// Which world exports the guest component carries.
#[derive(Clone, Copy)]
struct Exports {
    scalar: bool,
    aggregate: bool,
    procedure: bool,
}

/// A component registering `entries` and carrying `exports`.
///
/// `invoke-procedure` echoes its argument batch; `agg-new` returns an empty
/// state, `agg-update` returns the values batch it received as the new state
/// (so the host can read back what it sent), `agg-merge` keeps the state.
fn guest_wat(entries: &[&str], exports: Exports) -> String {
    let manifest_len = MANIFEST.len();
    let manifest = MANIFEST.replace('"', "\\\"");
    let register = format!(r#"{{"entries":[{}]}}"#, entries.join(","));
    let register_len = register.len();
    let register = register.replace('"', "\\\"");
    let lift = |name: &str, params: &str| {
        format!(
            r#"(func (export "{name}") {params} (result $res)
    (canon lift (core func $i "{name}") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))"#
        )
    };
    let mut lifted = Vec::new();
    if exports.scalar {
        lifted.push(lift(
            "invoke-scalar",
            r#"(param "qname" string) (param "ipc-bytes" (list u8))"#,
        ));
    }
    if exports.aggregate {
        lifted.push(lift("agg-new", r#"(param "qname" string)"#));
        lifted.push(lift(
            "agg-update",
            r#"(param "qname" string) (param "state" (list u8)) (param "values-ipc" (list u8))"#,
        ));
        lifted.push(lift(
            "agg-merge",
            r#"(param "qname" string) (param "state" (list u8)) (param "other-states-ipc" (list u8))"#,
        ));
        lifted.push(lift(
            "agg-evaluate",
            r#"(param "qname" string) (param "state" (list u8))"#,
        ));
    }
    if exports.procedure {
        lifted.push(lift(
            "invoke-procedure",
            r#"(param "qname" string) (param "args-ipc" (list u8))"#,
        ));
    }
    let lifted = lifted.join("\n  ");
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
    (func $ok (param $p i32) (param $l i32) (result i32)
      (i32.store8 (i32.const 32) (i32.const 0))
      (i32.store (i32.const 36) (local.get $p))
      (i32.store (i32.const 40) (local.get $l))
      (i32.const 32))
    (func $fail (result i32)
      (i32.store8 (i32.const 32) (i32.const 1))
      (i32.store (i32.const 36) (i32.const 0x105))
      (i32.store (i32.const 40) (i32.const 4000))
      (i32.store (i32.const 44) (i32.const 4))
      (i32.store8 (i32.const 48) (i32.const 0))
      (i32.const 32))
    (func (export "invoke-scalar") (param i32 i32 i32 i32) (result i32)
      (call $fail))
    (func (export "agg-new") (param i32 i32) (result i32)
      (call $ok (i32.const 0) (i32.const 0)))
    (func (export "agg-update") (param i32 i32 i32 i32) (param $vp i32) (param $vl i32) (result i32)
      (call $ok (local.get $vp) (local.get $vl)))
    (func (export "agg-merge") (param i32 i32) (param $sp i32) (param $sl i32) (param i32 i32) (result i32)
      (call $ok (local.get $sp) (local.get $sl)))
    (func (export "agg-evaluate") (param i32 i32 i32 i32) (result i32)
      (call $fail))
    (func (export "invoke-procedure") (param i32 i32) (param $ap i32) (param $al i32) (result i32)
      (call $ok (local.get $ap) (local.get $al)))
  )
  (core instance $i (instantiate $m))
  (type $fn-error' (record (field "code" u32) (field "message" string) (field "retryable" bool)))
  (export $fn-error "fn-error" (type $fn-error'))
  (type $res (result (list u8) (error $fn-error)))
  (func (export "manifest") (result string)
    (canon lift (core func $i "manifest") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  (func (export "register") (result string)
    (canon lift (core func $i "register") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  {lifted}
)
"#
    )
}

/// Load a guest into a fresh registry granted every surface.
fn load(entries: &[&str], exports: Exports) -> Result<PluginRegistry, String> {
    let bytes = wat::parse_str(guest_wat(entries, exports)).expect("guest component WAT assembles");
    let registry = PluginRegistry::new();
    let caps = CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::AggregateFn,
        Capability::Procedure,
    ]);
    let mut registrar = PluginRegistrar::new(PluginId::new("t.opt"), &caps, &registry);
    WasmLoader::new()
        .load(&bytes, &CapabilitySet::new(), &mut registrar)
        .map_err(|e| e.to_string())?;
    registrar.commit_to_registry().map_err(|e| e.to_string())?;
    Ok(registry)
}

const ONLY_PROCEDURE: Exports = Exports {
    scalar: false,
    aggregate: false,
    procedure: true,
};
const ONLY_AGGREGATE: Exports = Exports {
    scalar: false,
    aggregate: true,
    procedure: false,
};

#[test]
fn a_procedure_only_component_loads_and_runs() {
    let registry = load(&[PROCEDURE], ONLY_PROCEDURE)
        .unwrap_or_else(|e| panic!("a procedure-only component must load: {e}"));
    let entry = registry
        .procedure(&QName::parse("t.opt.zp").expect("valid qname"))
        .expect("registered");
    let stream = match entry.procedure.invoke(ProcedureContext::new(), &[]) {
        Ok(stream) => stream,
        Err(err) => panic!("the procedure runs: {err:?}"),
    };
    let batches: Vec<_> = futures::executor::block_on_stream(stream)
        .collect::<Result<_, _>>()
        .expect("the echoed batch decodes");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
}

#[test]
fn an_aggregate_only_component_loads() {
    let registry = load(&[AGGREGATE], ONLY_AGGREGATE)
        .unwrap_or_else(|e| panic!("an aggregate-only component must load: {e}"));
    assert!(
        registry
            .aggregate(&QName::parse("t.opt.cnt").expect("valid qname"))
            .is_some()
    );
}

#[test]
fn a_declared_world_without_its_exports_is_refused_at_load() {
    for (entry, exports, kind, export) in [
        (SCALAR, ONLY_PROCEDURE, "scalar", "invoke-scalar"),
        (AGGREGATE, ONLY_PROCEDURE, "aggregate", "agg-new"),
        (PROCEDURE, ONLY_AGGREGATE, "procedure", "invoke-procedure"),
    ] {
        let Err(err) = load(&[entry], exports) else {
            panic!("a component registering a {kind} without `{export}` must be refused");
        };
        assert!(err.contains(kind), "{kind}: {err}");
        assert!(err.contains(export), "{kind}: {err}");
        assert!(err.contains("t.opt."), "the entry is named: {err}");
    }
}

#[test]
fn a_zero_argument_aggregate_sends_the_group_row_count() {
    let registry = load(&[AGGREGATE], ONLY_AGGREGATE).expect("loads");
    let entry = registry
        .aggregate(&QName::parse("t.opt.cnt").expect("valid qname"))
        .expect("registered");
    let mut acc = entry.aggregate.create_accumulator();
    acc.update_rows(&[], 3)
        .unwrap_or_else(|e| panic!("a zero-argument update must reach the guest: {e:?}"));
    // The guest kept the values batch it was sent as its state.
    let state = acc.state().expect("state");
    let Some(ScalarValue::Binary(Some(ipc))) = state.first() else {
        panic!("binary state, got {state:?}");
    };
    let reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(ipc.clone()), None)
        .expect("the guest's state is the IPC stream it was sent");
    let batches: Vec<_> = reader.collect::<Result<_, _>>().expect("decodes");
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_columns(), 0);
    assert_eq!(
        batches[0].num_rows(),
        3,
        "the batch carries the group's rows"
    );
}
