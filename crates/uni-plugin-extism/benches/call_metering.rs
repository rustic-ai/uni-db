// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What counting fuel costs a call into an Extism guest.
//!
//! A plugin without a fuel limit runs without the counter (`unmetered`), which
//! takes its start code apart so that time can end it (`src/start.rs`). With a
//! limit, even one that no call reaches, the counter is compiled into the guest
//! (`metered`). That was so for every plugin before, and is worth the simpler
//! loader only if `metered` is at most 2 % slower than `unmetered` in both
//! groups.
//!
//! - `call_metering/empty`: a guest function that returns at once; mostly the
//!   host's work of making an instance.
//! - `call_metering/loop`: one that adds up a million numbers from its memory.
//!
//! Run: `cargo bench -p uni-plugin-extism --bench call_metering`

// Rust guideline compliant

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use uni_plugin::limits::{GuestLimits, GuestRuntime};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar, PluginRegistry};
use uni_plugin_extism::ExtismLoader;
use uni_plugin_extism::adapter_common::call_guest;

/// `(data)` escapes of the two documents the loader reads.
const MANIFEST: &str = r#"{\"id\":\"bench.fuel\",\"version\":\"0.1.0\"}"#;
const REGISTER: &str = r#"{\"entries\":[]}"#;

fn guest() -> Vec<u8> {
    let length = |text: &str| text.replace('\\', "").len();
    let (manifest, register) = (length(MANIFEST), length(REGISTER));
    wat::parse_str(format!(
        r#"
(module
  (import "extism:host/env" "alloc" (func $alloc (param i64) (result i64)))
  (import "extism:host/env" "store_u8" (func $store_u8 (param i64 i32)))
  (import "extism:host/env" "output_set" (func $output_set (param i64 i64)))
  (memory 1)
  (data (i32.const 256) "{MANIFEST}")
  (data (i32.const 1024) "{REGISTER}")
  (func $put (param $src i32) (param $len i32)
    (local $p i64) (local $i i32)
    (local.set $p (call $alloc (i64.extend_i32_u (local.get $len))))
    (loop $next
      (call $store_u8
        (i64.add (local.get $p) (i64.extend_i32_u (local.get $i)))
        (i32.load8_u (i32.add (local.get $src) (local.get $i))))
      (local.set $i (i32.add (local.get $i) (i32.const 1)))
      (br_if $next (i32.lt_u (local.get $i) (local.get $len))))
    (call $output_set (local.get $p) (i64.extend_i32_u (local.get $len))))
  (func (export "manifest") (result i32)
    (call $put (i32.const 256) (i32.const {manifest})) (i32.const 0))
  (func (export "register") (result i32)
    (call $put (i32.const 1024) (i32.const {register})) (i32.const 0))
  (func (export "empty") (result i32) (i32.const 0))
  (func (export "loop") (result i32)
    (local $i i32) (local $sum i64)
    (loop $next
      (local.set $sum
        (i64.add (local.get $sum)
          (i64.load (i32.and (local.get $i) (i32.const 0xfff8)))))
      (local.set $i (i32.add (local.get $i) (i32.const 1)))
      (br_if $next (i32.lt_u (local.get $i) (i32.const 1000000))))
    ;; Keeps the sum alive, and is zero: the data adds up to no such number.
    (i64.eq (local.get $sum) (i64.const -1))))
"#
    ))
    .expect("the guest's text parses")
}

fn call_metering(c: &mut Criterion) {
    let bytes = guest();
    let arms = [
        ("unmetered", CapabilitySet::new()),
        (
            "metered",
            CapabilitySet::from_iter_of([Capability::FuelPerCall(u64::MAX)]),
        ),
    ];
    let loaded = arms.map(|(arm, grants)| {
        let registry = PluginRegistry::new();
        let mut registrar = PluginRegistrar::new(PluginId::new("bench"), &grants, &registry);
        let outcome = ExtismLoader::new()
            .load(&bytes, &grants, &mut registrar)
            .expect("the guest loads");
        let limits = GuestLimits::resolve(
            GuestRuntime::Extism,
            "bench.fuel",
            &grants,
            &uni_common::PluginLimits::default(),
            &CapabilitySet::new(),
        )
        .expect("the limits are enforceable");
        (arm, outcome.pool, limits)
    });
    for function in ["empty", "loop"] {
        let mut group = c.benchmark_group(format!("call_metering/{function}"));
        for (arm, pool, limits) in &loaded {
            group.bench_function(*arm, |b| {
                b.iter(|| {
                    black_box(call_guest(pool, limits, function, &[]).expect("the call succeeds"))
                });
            });
        }
        group.finish();
    }
}

criterion_group!(benches, call_metering);
criterion_main!(benches);
