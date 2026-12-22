//! A failing Component Model guest call keeps the guest's error code.
//!
//! Every failure used to come back as `FnError::CODE_UNEXPECTED_NULL` (0x03,
//! reserved for "null where forbidden"), whatever the guest returned: the
//! loader flattened the WIT `fn-error` into a string and every adapter then
//! stamped 0x03 on it. A guest signals failure by returning its `fn-error`
//! record; a code in the plugin range (`0x100..`) must reach the caller as
//! `FnError.code`, with the guest's message and retry hint. Anything else (a
//! trap, or a guest that misuses a reserved code) is
//! `FnError::CODE_GUEST_FAILED`.
//!
//! The guest is a hand-assembled component (component-model WAT, assembled by
//! `wat`), so the test needs no prebuilt fixture. One component exports the
//! scalar, aggregate and procedure worlds' functions; the loader instantiates
//! each world from the same bytes.
//!
//! The same guest pins zero-argument calls: a procedure or scalar declared
//! without arguments could be registered but not invoked, because the adapter
//! built its argument batch with `RecordBatch::try_new`, which refuses a batch
//! without columns ("must either specify a row count or at least one column").

// Rust guideline compliant

use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array};
use datafusion::logical_expr::ColumnarValue;
use uni_plugin::errors::FnError;
use uni_plugin::traits::procedure::ProcedureContext;
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar, PluginRegistry, QName};
use uni_plugin_wasm::WasmLoader;

const MANIFEST: &str = r#"{"id":"t.guest","version":"0.1.0","capabilities":[]}"#;

/// Scalar qnames are told apart by length inside the guest (9, 10 and 11 bytes):
/// a WAT guest has no string compare at hand, and the length is enough.
const REGISTER: &str = r#"{"entries":[
 {"kind":"scalar","qname":"t.guest.p","signature":{"args":[{"kind":"primitive","arrow":"float64"}],"returns":{"kind":"primitive","arrow":"float64"}}},
 {"kind":"scalar","qname":"t.guest.rr","signature":{"args":[{"kind":"primitive","arrow":"float64"}],"returns":{"kind":"primitive","arrow":"float64"}}},
 {"kind":"scalar","qname":"t.guest.ttt","signature":{"args":[{"kind":"primitive","arrow":"float64"}],"returns":{"kind":"primitive","arrow":"float64"}}},
 {"kind":"aggregate","qname":"t.guest.agg","signature":{"args":[{"kind":"primitive","arrow":"float64"}],"returns":{"kind":"primitive","arrow":"float64"}},"state":{"kind":"primitive","arrow":"binary"}},
 {"kind":"procedure","qname":"t.guest.proc","args":[{"kind":"primitive","arrow":"int64"}],"yields":[]},
 {"kind":"scalar","qname":"t.guest.zzzz","signature":{"args":[],"returns":{"kind":"primitive","arrow":"float64"}}},
 {"kind":"procedure","qname":"t.guest.zp","args":[],"yields":[]}
]}"#;

/// The guest component. Every export that returns
/// `result<list<u8>, fn-error>` writes the result into a return area and
/// returns its address: discriminant (1 = err) at +0, then the `fn-error`
/// record at +4 (`code` u32, `message` pointer and length, `retryable` u8).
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
    (func (export "invoke-scalar") (param $qp i32) (param $ql i32) (param i32 i32) (result i32)
      (if (i32.eq (local.get $ql) (i32.const 12))
        (then (return (call $fail (i32.const 0x104) (i32.const 0)))))
      (if (i32.eq (local.get $ql) (i32.const 11)) (then unreachable))
      (if (i32.eq (local.get $ql) (i32.const 10))
        (then (return (call $fail (i32.const 3) (i32.const 0)))))
      (call $fail (i32.const 0x101) (i32.const 1)))
    (func (export "agg-new") (param i32 i32) (result i32)
      (call $fail (i32.const 0x102) (i32.const 0)))
    (func (export "agg-update") (param i32 i32 i32 i32 i32 i32) (result i32)
      (call $fail (i32.const 0x102) (i32.const 0)))
    (func (export "agg-merge") (param i32 i32 i32 i32 i32 i32) (result i32)
      (call $fail (i32.const 0x102) (i32.const 0)))
    (func (export "agg-evaluate") (param i32 i32 i32 i32) (result i32)
      (call $fail (i32.const 0x102) (i32.const 0)))
    ;; `t.guest.zp` (10 bytes) echoes its argument batch back as its result
    ;; (no arguments, no yields: the same empty schema); the others fail.
    (func (export "invoke-procedure") (param $qp i32) (param $ql i32) (param $ap i32) (param $al i32) (result i32)
      (if (i32.eq (local.get $ql) (i32.const 10))
        (then
          (i32.store8 (i32.const 32) (i32.const 0))
          (i32.store (i32.const 36) (local.get $ap))
          (i32.store (i32.const 40) (local.get $al))
          (return (i32.const 32))))
      (call $fail (i32.const 0x103) (i32.const 0)))
  )
  (core instance $i (instantiate $m))
  (type $fn-error' (record (field "code" u32) (field "message" string) (field "retryable" bool)))
  (export $fn-error "fn-error" (type $fn-error'))
  (type $res (result (list u8) (error $fn-error)))
  (func (export "manifest") (result string)
    (canon lift (core func $i "manifest") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  (func (export "register") (result string)
    (canon lift (core func $i "register") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  (func (export "invoke-scalar") (param "qname" string) (param "ipc-bytes" (list u8)) (result $res)
    (canon lift (core func $i "invoke-scalar") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  (func (export "agg-new") (param "qname" string) (result $res)
    (canon lift (core func $i "agg-new") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  (func (export "agg-update") (param "qname" string) (param "state" (list u8)) (param "values-ipc" (list u8)) (result $res)
    (canon lift (core func $i "agg-update") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  (func (export "agg-merge") (param "qname" string) (param "state" (list u8)) (param "other-states-ipc" (list u8)) (result $res)
    (canon lift (core func $i "agg-merge") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  (func (export "agg-evaluate") (param "qname" string) (param "state" (list u8)) (result $res)
    (canon lift (core func $i "agg-evaluate") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  (func (export "invoke-procedure") (param "qname" string) (param "args-ipc" (list u8)) (result $res)
    (canon lift (core func $i "invoke-procedure") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
)
"#
    )
}

/// Load the guest into a fresh registry granted every surface it registers.
fn load_guest() -> PluginRegistry {
    let bytes = wat::parse_str(guest_wat()).expect("guest component WAT assembles");
    let registry = PluginRegistry::new();
    let caps = CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::AggregateFn,
        Capability::Procedure,
    ]);
    let mut registrar = PluginRegistrar::new(PluginId::new("t.guest"), &caps, &registry);
    WasmLoader::new()
        .load(&bytes, &CapabilitySet::new(), &mut registrar)
        .expect("guest loads");
    registrar.commit_to_registry().expect("commit");
    registry
}

fn call_scalar(qname: &str) -> FnError {
    let registry = load_guest();
    let entry = registry
        .scalar_fn(&QName::parse(qname).expect("valid qname"))
        .expect("registered");
    let arg = ColumnarValue::Array(Arc::new(Float64Array::from(vec![1.0])));
    entry
        .function
        .invoke(&[arg], 1)
        .expect_err("the guest call fails")
}

#[test]
fn a_plugin_range_code_reaches_the_caller() {
    let err = call_scalar("t.guest.p");
    assert_eq!(err.code, 0x101, "{err:?}");
    assert!(err.message.contains("boom"), "{err:?}");
    assert!(err.retryable, "the guest's retry hint is kept: {err:?}");
}

#[test]
fn a_reserved_code_from_the_guest_is_a_guest_failure() {
    let err = call_scalar("t.guest.rr");
    assert_eq!(err.code, FnError::CODE_GUEST_FAILED, "{err:?}");
    assert!(err.message.contains("boom"), "{err:?}");
    assert!(err.message.contains("0x100"), "{err:?}");
}

#[test]
fn a_trap_is_a_guest_failure() {
    let err = call_scalar("t.guest.ttt");
    assert_eq!(err.code, FnError::CODE_GUEST_FAILED, "{err:?}");
}

#[test]
fn an_aggregate_keeps_the_guest_code() {
    let registry = load_guest();
    let entry = registry
        .aggregate(&QName::parse("t.guest.agg").expect("valid qname"))
        .expect("registered");
    let mut acc = entry.aggregate.create_accumulator();
    let values: ArrayRef = Arc::new(Float64Array::from(vec![1.0]));
    let err = acc
        .update_batch(&[values])
        .expect_err("the guest's agg-new fails");
    assert_eq!(err.code, 0x102, "{err:?}");
    assert!(err.message.contains("boom"), "{err:?}");
}

#[test]
fn a_procedure_keeps_the_guest_code() {
    let registry = load_guest();
    let entry = registry
        .procedure(&QName::parse("t.guest.proc").expect("valid qname"))
        .expect("registered");
    let arg = ColumnarValue::Array(Arc::new(Int64Array::from(vec![1_i64])));
    let Err(err) = entry.procedure.invoke(ProcedureContext::new(), &[arg]) else {
        panic!("the guest's invoke-procedure fails");
    };
    assert_eq!(err.code, 0x103, "{err:?}");
    assert!(err.message.contains("boom"), "{err:?}");
}

#[test]
fn a_zero_argument_scalar_reaches_the_guest() {
    let registry = load_guest();
    let entry = registry
        .scalar_fn(&QName::parse("t.guest.zzzz").expect("valid qname"))
        .expect("registered");
    let err = entry
        .function
        .invoke(&[], 3)
        .expect_err("this guest scalar fails");
    // The guest's own code: the call got past the argument batch.
    assert_eq!(err.code, 0x104, "{err:?}");
}

#[test]
fn a_zero_argument_procedure_is_invoked_with_one_row() {
    let registry = load_guest();
    let entry = registry
        .procedure(&QName::parse("t.guest.zp").expect("valid qname"))
        .expect("registered");
    let stream = match entry.procedure.invoke(ProcedureContext::new(), &[]) {
        Ok(stream) => stream,
        Err(err) => panic!("a zero-argument procedure must be callable: {err:?}"),
    };
    let batches: Vec<_> = futures::executor::block_on_stream(stream)
        .collect::<Result<_, _>>()
        .expect("the echoed batch decodes");
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 1, "the guest received a one-row argument batch");
}
