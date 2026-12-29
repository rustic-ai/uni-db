# example-extism-graph

A graph algorithm as an Extism plugin: Personalized PageRank that drives the host's
kernels through the host function `uni_graph_call`. Only handles and numbers cross into
the guest.

## Build

```bash
rustup target add wasm32-unknown-unknown   # one-time setup
cd examples/example-extism-graph
cargo build --target wasm32-unknown-unknown --release
```

Output: `target/wasm32-unknown-unknown/release/example_extism_graph.wasm`. To build all examples at
once, run `./scripts/build-wasm-fixtures.sh` from the repository root.

## Call

Load it with the grants `Algorithm`, `GraphCompute` and `HostQuery`. It registers

- `ai.example.extismgc.ppr`: PageRank from one start node, given by its id;
- `ai.example.extismgc.twocol` and `ai.example.extismgc.layers`: small algorithms that the tests use
  for several result columns and for named scopes.

`crates/uni/tests/common/loaders/extism_graph_compute.rs` loads and calls them. The kernels
are described in
[Guest-Authored Graph Algorithms](../../website/docs/plugins/graph-algorithms.md).
