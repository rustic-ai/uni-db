//! A zero-argument Extism aggregate is sent its group's row count.
//!
//! DataFusion gives an accumulator one array per argument and no row count,
//! so a zero-argument aggregate's `update_batch(&[])` could not say how many
//! rows the group held, and the adapter's `RecordBatch::try_new` refused the
//! batch without columns. The host now calls `update_rows(values, rows)`, and
//! the batch it sends the guest carries that many rows and no columns.
//!
//! The guest is hand-assembled (`wat`): `agg_t_xz_cnt_update` echoes its
//! whole input (the `[state_len][state][ipc]` envelope) back as the new state,
//! so the test reads what the host sent.

// Rust guideline compliant

use datafusion::scalar::ScalarValue;
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar, PluginRegistry, QName};
use uni_plugin_extism::ExtismLoader;

const MANIFEST: &str = r#"{"id":"t.xz","version":"0.1.0","abi-extism":"^1","capabilities":[]}"#;
const REGISTER: &str = r#"{"entries":[{"kind":"aggregate","qname":"t.xz.cnt","signature":{"args":[],"returns":{"kind":"primitive","arrow":"int64"}},"state":{"kind":"primitive","arrow":"binary"}}]}"#;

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
  (import "extism:host/env" "input_length" (func $input_length (result i64)))
  (import "extism:host/env" "input_load_u8" (func $input_load_u8 (param i64) (result i32)))
  (memory 1)
  (data (i32.const 256) "{manifest}")
  (data (i32.const 2048) "{register}")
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
  (func (export "agg_t_xz_cnt_new") (result i32) (i32.const 0))
  ;; Echo the input back as the output.
  (func (export "agg_t_xz_cnt_update") (result i32)
    (local $len i64) (local $p i64) (local $i i64)
    (local.set $len (call $input_length))
    (local.set $p (call $alloc (local.get $len)))
    (block $done
      (loop $next
        (br_if $done (i64.ge_u (local.get $i) (local.get $len)))
        (call $store_u8
          (i64.add (local.get $p) (local.get $i))
          (call $input_load_u8 (local.get $i)))
        (local.set $i (i64.add (local.get $i) (i64.const 1)))
        (br $next)))
    (call $output_set (local.get $p) (local.get $len))
    (i32.const 0))
  (func (export "agg_t_xz_cnt_merge") (result i32) (i32.const 0))
  (func (export "agg_t_xz_cnt_evaluate") (result i32) (i32.const 0)))
"#
    )
}

#[test]
fn a_zero_argument_aggregate_sends_the_group_row_count() {
    let bytes = wat::parse_str(guest_wat()).expect("guest WAT assembles");
    let registry = PluginRegistry::new();
    let caps = CapabilitySet::from_iter_of([Capability::AggregateFn]);
    let mut registrar = PluginRegistrar::new(PluginId::new("t.xz"), &caps, &registry);
    ExtismLoader::new()
        .load(&bytes, &CapabilitySet::new(), &mut registrar)
        .expect("guest loads");
    registrar.commit_to_registry().expect("commit");
    let entry = registry
        .aggregate(&QName::parse("t.xz.cnt").expect("valid qname"))
        .expect("registered");

    let mut acc = entry.aggregate.create_accumulator();
    acc.update_rows(&[], 3)
        .unwrap_or_else(|e| panic!("a zero-argument update must reach the guest: {e:?}"));

    // The guest kept the envelope it was sent: [state_len u32][state][ipc].
    let state = acc.state().expect("state");
    let Some(ScalarValue::Binary(Some(envelope))) = state.first() else {
        panic!("binary state, got {state:?}");
    };
    let state_len = u32::from_le_bytes(envelope[..4].try_into().expect("4 bytes")) as usize;
    let ipc = envelope[4 + state_len..].to_vec();
    let reader = arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(ipc), None)
        .expect("the envelope carries an IPC stream");
    let batches: Vec<_> = reader.collect::<Result<_, _>>().expect("decodes");
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_columns(), 0);
    assert_eq!(
        batches[0].num_rows(),
        3,
        "the batch carries the group's rows"
    );
}
