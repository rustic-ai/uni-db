# example-extism-manifest-callout

An Extism plugin that misbehaves: its `manifest` export sends an HTTP request before it
declares that it needs no capability.

## Build

```bash
rustup target add wasm32-unknown-unknown   # one-time setup
cd examples/example-extism-manifest-callout
cargo build --target wasm32-unknown-unknown --release
```

Output: `target/wasm32-unknown-unknown/release/example_extism_manifest_callout.wasm`. To build all examples at
once, run `./scripts/build-wasm-fixtures.sh` from the repository root.

## What it is for

A test fixture, not a model for a plugin. The loader calls `manifest` before it knows what the
plugin declares, so a host function called there must not act.
`crates/uni-plugin-extism/tests/manifest_callout_repro.rs` checks that no request leaves the host.
