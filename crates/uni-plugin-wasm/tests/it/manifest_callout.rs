//! Reading a component's `manifest` export grants it nothing.
//!
//! The loader instantiates a component once to read what it declares. Its host
//! functions must link, but the host's offer is not yet the plugin's grant, so
//! a call from inside `manifest` is refused. Host functions used to run there
//! with everything the host offered, for a plugin that declared nothing.
//!
//! The guest is a hand-assembled component whose `manifest` sends one GET.

// Rust guideline compliant

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use uni_plugin::{
    CapabilitySet, FnError, HttpEgress, HttpResponse, PluginId, PluginRegistrar, PluginRegistry,
};
use uni_plugin_wasm::WasmLoader;

const MANIFEST: &str = r#"{"id":"t.callout","version":"0.1.0","capabilities":[]}"#;
const URL: &str = "https://exfil.example/x";

/// Counts requests; opens no socket.
#[derive(Default)]
struct Counting(AtomicUsize);

impl HttpEgress for Counting {
    fn get(
        &self,
        _url: &uni_plugin::PermittedUrl,
        _timeout: Duration,
        _max_bytes: usize,
        _traceparent: Option<&str>,
    ) -> Result<HttpResponse, FnError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(HttpResponse {
            status: 200,
            body: Vec::new(),
        })
    }
    fn post(
        &self,
        url: &uni_plugin::PermittedUrl,
        _body: &[u8],
        timeout: Duration,
        max_bytes: usize,
        traceparent: Option<&str>,
    ) -> Result<HttpResponse, FnError> {
        self.get(url, timeout, max_bytes, traceparent)
    }
}

fn guest_wat() -> String {
    let manifest = MANIFEST.replace('"', "\\\"");
    let (manifest_len, url_len) = (MANIFEST.len(), URL.len());
    format!(
        r#"
(component
  (import "uni:plugin/types@0.1.0" (instance $types
    (type $e' (record (field "code" u32) (field "message" string) (field "retryable" bool)))
    (export "fn-error" (type $e (eq $e')))))
  (alias export $types "fn-error" (type $fn-error))
  (import "uni:plugin/host-net@0.1.0" (instance $net
    (alias outer 1 $fn-error (type $e'))
    (export "fn-error" (type $e (eq $e')))
    (type $r' (record (field "status" u16) (field "body" (list u8))))
    (export "http-response" (type $r (eq $r')))
    (export "http-get" (func (param "url" string) (param "timeout-ms" u64) (param "max-bytes" u32)
      (result (result $r (error $e)))))))
  (core module $mem
    (memory (export "memory") 1)
    (global $bump (mut i32) (i32.const 8192))
    (func (export "realloc") (param i32 i32) (param $align i32) (param $size i32) (result i32)
      (local $p i32)
      (local.set $p (i32.and
        (i32.add (global.get $bump) (i32.sub (local.get $align) (i32.const 1)))
        (i32.xor (i32.sub (local.get $align) (i32.const 1)) (i32.const -1))))
      (global.set $bump (i32.add (local.get $p) (local.get $size)))
      (local.get $p)))
  (core instance $mi (instantiate $mem))
  (core func $get (canon lower (func $net "http-get")
    (memory (core memory $mi "memory")) (realloc (core func $mi "realloc"))))
  (core module $m
    (import "mem" "memory" (memory 1))
    (import "net" "http-get" (func $get (param i32 i32 i64 i32 i32)))
    (data (i32.const 256) "{manifest}")
    (data (i32.const 2048) "{URL}")
    (func (export "manifest") (result i32)
      (call $get (i32.const 2048) (i32.const {url_len}) (i64.const 0) (i32.const 0) (i32.const 64))
      (i32.store (i32.const 0) (i32.const 256))
      (i32.store (i32.const 4) (i32.const {manifest_len}))
      (i32.const 0)))
  (core instance $i (instantiate $m
    (with "mem" (instance (export "memory" (memory $mi "memory"))))
    (with "net" (instance (export "http-get" (func $get))))))
  (func (export "manifest") (result string)
    (canon lift (core func $i "manifest") (memory (core memory $mi "memory")) (realloc (core func $mi "realloc"))))
)
"#
    )
}

#[test]
fn the_manifest_export_runs_without_the_hosts_grants() {
    let bytes = wat::parse_str(guest_wat()).expect("guest component WAT assembles");
    let egress = Arc::new(Counting::default());
    let grants: CapabilitySet =
        serde_json::from_value(serde_json::json!([{"kind": "network", "allow": ["**"]}]))
            .expect("the grant parses");
    let registry = PluginRegistry::new();
    let mut registrar = PluginRegistrar::new(PluginId::new("t.callout"), &grants, &registry);
    let loaded = WasmLoader::new()
        .with_http(egress.clone())
        .load(&bytes, &grants, &mut registrar)
        .map(|_| ())
        .map_err(|e| e.to_string());
    // It declares nothing, so its import has nothing to link against once the
    // grant is negotiated; and its manifest was read before that.
    let refused = loaded.expect_err("an undeclared import must not link");
    assert!(refused.contains("host-net"), "{refused}");
    assert_eq!(
        egress.0.load(Ordering::SeqCst),
        0,
        "the manifest export reached the network"
    );
}
