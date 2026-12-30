# example-wasm-scratch

A WebAssembly component that builds and walks a graph in the host's memory.

## Build

```bash
rustup target add wasm32-wasip2   # one-time setup
cd examples/example-wasm-scratch
cargo build --target wasm32-wasip2 --release
```

Output: `target/wasm32-wasip2/release/example_wasm_scratch.wasm`. To build all examples at
once, run `./scripts/build-wasm-fixtures.sh` from the repository root.

## What it is for

A test fixture, not a plugin: it exports `run` and no `manifest`, so no loader accepts it.
It measures the older scratch-graph interface, which the arena kernels replace.
`crates/uni-plugin-wasm/tests/scratch_wasm_e2e.rs` runs it.

To grow a graph in an algorithm of your own, use `arena_*`; see
[Guest-Authored Graph Algorithms](../../website/docs/plugins/graph-algorithms.md).
