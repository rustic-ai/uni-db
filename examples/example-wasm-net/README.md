# example-wasm-net

A Component Model plugin that calls the host: `ai.example.net.fetch_status`
requests a fixed URL through the `host-net` interface and returns the HTTP status.

## Build

```bash
rustup target add wasm32-wasip2   # one-time setup
cd examples/example-wasm-net
cargo build --target wasm32-wasip2 --release
```

Output: `target/wasm32-wasip2/release/example_wasm_net.wasm`. To build all examples at
once, run `./scripts/build-wasm-fixtures.sh` from the repository root.

## Load

The plugin declares the capability `Network` for `https://api.example.com/**`.
A host has to grant it: without the grant the `host-net` import is not linked and the load
fails. The plugin reaches only what both lists admit, so grant what it needs and
no more:

```rust
let host = CapabilitySet::from_iter_of([Capability::Network {
    allow: AllowList::only(["https://api.example.com/**"])?,
}]);
let surfaces = CapabilitySet::from_iter_of([Capability::ScalarFn]);
```

The host also has to supply an HTTP service to the loader (`with_http`).
`crates/uni-plugin-wasm/tests/it/example_wasm_net_e2e.rs` shows the whole path with a service that answers from memory.

See [Trust & Capabilities](../../website/docs/plugins/trust-and-capabilities.md)
for the patterns of an allow-list.
