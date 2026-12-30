# example-extism-stateful

An Extism plugin with a global variable.

## Build

```bash
rustup target add wasm32-unknown-unknown   # one-time setup
cd examples/example-extism-stateful
cargo build --target wasm32-unknown-unknown --release
```

Output: `target/wasm32-unknown-unknown/release/example_extism_stateful.wasm`. To build all examples at
once, run `./scripts/build-wasm-fixtures.sh` from the repository root.

## What it is for

A test fixture, not a model for a plugin. `ai.example.stateful.bump` counts up a
variable of the module and returns it; `ai.example.stateful.boom` traps. Every call
gets a fresh instance, so `bump` always returns 1, also after a trap: **a plugin cannot
keep state between calls.** `crates/uni-plugin-extism/tests/it/pooled_instance_isolation.rs` checks it.
