# example-wasm-graph

A graph algorithm as a Component Model plugin: Personalized PageRank that drives the
host's kernels through the `host-graph` interface. Only handles and numbers cross into
the guest.

## Build

```bash
rustup target add wasm32-wasip2   # one-time setup
cd examples/example-wasm-graph
cargo build --target wasm32-wasip2 --release
```

Output: `target/wasm32-wasip2/release/example_wasm_graph.wasm`. To build all examples at
once, run `./scripts/build-wasm-fixtures.sh` from the repository root.

## Call

Load it with the grants `Algorithm`, `GraphCompute` and `HostQuery`. It registers

- `ai.example.wasmgc.ppr`: PageRank from one start node, given by its id;
- `ai.example.wasmgc.twocol` and `ai.example.wasmgc.layers`: small algorithms that the tests use
  for several result columns and for named scopes.

`crates/uni/tests/common/loaders/wasm_graph_compute.rs` loads and calls them. The kernels
are described in
[Guest-Authored Graph Algorithms](../../website/docs/plugins/graph-algorithms.md).
