# example-extism-net

An Extism plugin that calls the host: `ai.example.net.fetch_status` requests a
fixed URL through the host function `uni_http_get` and returns the HTTP status.

## Build

```bash
rustup target add wasm32-unknown-unknown   # one-time setup
cd examples/example-extism-net
cargo build --target wasm32-unknown-unknown --release
```

Output: `target/wasm32-unknown-unknown/release/example_extism_net.wasm`. To build all examples at
once, run `./scripts/build-wasm-fixtures.sh` from the repository root.

## Load

The plugin declares the capability `Network` for `https://api.example.com/**`.
A host has to grant it: without the grant `uni_http_get` is not linked and the load
fails. The plugin reaches only what both lists admit, so grant what it needs and
no more:

```rust
let host = CapabilitySet::from_iter_of([Capability::Network {
    allow: AllowList::only(["https://api.example.com/**"])?,
}]);
let surfaces = CapabilitySet::from_iter_of([Capability::ScalarFn]);
```

The host also has to supply an HTTP service to the loader (`with_http`).
`crates/uni-plugin-extism/tests/it/example_extism_net_e2e.rs` shows the whole path with a service that answers from memory.

See [Trust & Capabilities](../../website/docs/plugins/trust-and-capabilities.md)
for the patterns of an allow-list.
