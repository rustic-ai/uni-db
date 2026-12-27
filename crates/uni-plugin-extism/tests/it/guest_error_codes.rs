//! A failing Extism guest call keeps the guest's error code.
//!
//! Every failure used to come back as `FnError::CODE_UNEXPECTED_NULL` (0x03,
//! reserved for "null where forbidden"), whatever the guest returned. A guest
//! signals failure the PDK way, by setting an error and returning a code
//! (`WithReturnCode::new(e, 0x101)`); a code in the plugin range (`0x100..`)
//! must reach the caller as `FnError.code`. Anything else (a trap, or a guest
//! that misuses a reserved code) is `FnError::CODE_GUEST_FAILED`.
//!
//! The guests are hand-assembled WAT against the Extism kernel imports, so the
//! test needs no prebuilt fixture.

// Rust guideline compliant

use std::sync::Arc;

use arrow::datatypes::DataType;
use arrow_array::Float64Array;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use uni_plugin::QName;
use uni_plugin::errors::FnError;
use uni_plugin::traits::scalar::{ArgType, FnSignature, ScalarPluginFn};
use uni_plugin_extism::adapter::ExtismScalarFn;
use uni_plugin_extism::pool::{ExtismInstancePool, PoolConfig};

/// Exports `invoke_t_<name>`: each writes the error message "boom" through
/// the kernel and returns its code, except `invoke_t_trap`, which traps.
const GUEST: &str = r#"
(module
  (import "extism:host/env" "alloc" (func $alloc (param i64) (result i64)))
  (import "extism:host/env" "store_u8" (func $store_u8 (param i64 i32)))
  (import "extism:host/env" "error_set" (func $error_set (param i64)))
  (func $fail (param $code i32) (result i32)
    (local $p i64)
    (local.set $p (call $alloc (i64.const 5)))
    (call $store_u8 (local.get $p) (i32.const 98))
    (call $store_u8 (i64.add (local.get $p) (i64.const 1)) (i32.const 111))
    (call $store_u8 (i64.add (local.get $p) (i64.const 2)) (i32.const 111))
    (call $store_u8 (i64.add (local.get $p) (i64.const 3)) (i32.const 109))
    (call $store_u8 (i64.add (local.get $p) (i64.const 4)) (i32.const 0))
    (call $error_set (local.get $p))
    (local.get $code))
  (func (export "invoke_t_plugin_code") (result i32) (call $fail (i32.const 0x101)))
  (func (export "invoke_t_reserved_code") (result i32) (call $fail (i32.const 3)))
  (func (export "invoke_t_trap") (result i32) unreachable))
"#;

fn scalar(name: &str) -> ExtismScalarFn {
    let wasm = Arc::new(wat::parse_str(GUEST).expect("guest WAT parses"));
    let pool = ExtismInstancePool::new(PoolConfig::default(), move || {
        let manifest = extism::Manifest::new([extism::Wasm::data(wasm.as_ref().clone())]);
        extism::Plugin::new(&manifest, [], false)
            .map_err(|e| uni_plugin_extism::ExtismError::Instantiate(e.to_string()))
    })
    .expect("pool builds");
    ExtismScalarFn::new(
        Arc::new(pool),
        QName::parse(format!("t.{name}")).expect("valid qname"),
        FnSignature::new(
            vec![ArgType::Primitive(DataType::Float64)],
            ArgType::Primitive(DataType::Float64),
            Volatility::Immutable,
        ),
    )
}

fn call(name: &str) -> FnError {
    let arg = ColumnarValue::Array(Arc::new(Float64Array::from(vec![1.0])));
    scalar(name)
        .invoke(&[arg], 1)
        .expect_err("the guest call fails")
}

#[test]
fn a_plugin_range_code_reaches_the_caller() {
    let err = call("plugin_code");
    assert_eq!(err.code, 0x101, "{err:?}");
    assert!(err.message.contains("boom"), "{err:?}");
}

#[test]
fn a_reserved_code_from_the_guest_is_a_guest_failure() {
    let err = call("reserved_code");
    assert_eq!(err.code, FnError::CODE_GUEST_FAILED, "{err:?}");
    assert!(err.message.contains("boom"), "{err:?}");
    assert!(err.message.contains("0x100"), "{err:?}");
}

#[test]
fn a_trap_is_a_guest_failure() {
    let err = call("trap");
    assert_eq!(err.code, FnError::CODE_GUEST_FAILED, "{err:?}");
}
