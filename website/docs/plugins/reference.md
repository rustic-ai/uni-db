# Plugins API Reference

This page is the precise API surface for loading plugins into a Uni instance.
For the conceptual model see [Concepts](concepts.md); for the permission model
see [Trust & Capabilities](trust-and-capabilities.md); for per-runtime loading
guides see [Loaders](loaders/index.md).

The Python load methods are instance-scoped: a plugin loaded through `Uni` /
`AsyncUni` is visible to every session on that instance until it is removed
with `remove_plugin` or the instance is dropped. Plugins are not saved in the
database: a process that opens it loads them again.

## Python API

Both the sync `Uni` and async `AsyncUni` expose the same two load methods. They
are gated behind the cargo features `wasm-plugins` (for `load_wasm_component`)
and `extism-plugins` (for `load_wasm_extism`). The published wheels (`uni-db`
and its variants) are built without them; build the bindings from source with
`maturin develop --features wasm-plugins,extism-plugins` (in `bindings/uni-db`)
to get them. If a method is absent at runtime, the wheel was built without the
corresponding feature.

`grants` is an optional list of capability/grant variant names (see
[Capability names](#capability-names)). When omitted it defaults to the surface
grants `ScalarFn`, `AggregateFn`, `Procedure`. The same list drives both the
**surface-registration gate** (which kinds the plugin may register) and the
**host-fn grant set** (which capability-gated host imports are linked in).

`limits` bounds each call of this plugin. Its keys are in
[Resource quotas](#resource-quotas), its defaults in
[Quotas](trust-and-capabilities.md#quotas).

=== "Sync (Uni)"

    <!-- doc-run: skip reason="a signature" -->

    ```python
    def load_wasm_component(
        self,
        wasm_bytes: bytes,
        grants: list[str] | None = None,
        limits: dict | None = None,
    ) -> dict: ...

    def load_wasm_extism(
        self,
        wasm_bytes: bytes,
        grants: list[str] | None = None,
        limits: dict | None = None,
    ) -> dict: ...
    ```

    <!-- doc-run: skip reason="the wheel has no WebAssembly loaders" -->

    ```python
    from uni_db import Uni

    db = Uni.open("graph.uni")
    outcome = db.load_wasm_component(
        wasm_bytes,
        grants=["ScalarFn", "AggregateFn"],
    )
    print(outcome["plugin_id"], outcome["scalars_registered"])
    ```

=== "Async (AsyncUni)"

    <!-- doc-run: skip reason="a signature" -->

    ```python
    async def load_wasm_component(
        self,
        wasm_bytes: bytes,
        grants: list[str] | None = None,
        limits: dict | None = None,
    ) -> dict: ...

    async def load_wasm_extism(
        self,
        wasm_bytes: bytes,
        grants: list[str] | None = None,
        limits: dict | None = None,
    ) -> dict: ...
    ```

    The async variants return an awaitable.

    <!-- doc-run: skip reason="the wheel has no WebAssembly loaders" -->

    ```python
    from uni_db import AsyncUni

    db = await AsyncUni.open("graph.uni")
    async with db:
        outcome = await db.load_wasm_component(
            wasm_bytes,
            grants=["ScalarFn"],
        )
    ```

### Returned dict

Both methods return a `dict` with the following keys:

| Key | Type | Meaning |
| --- | --- | --- |
| `plugin_id` | `str` | Reverse-DNS plugin id read from the manifest. |
| `version` | `str` | Plugin version from the manifest. |
| `scalars_registered` | `list[str]` | Qnames registered as Cypher scalar functions. |
| `aggregates_registered` | `list[str]` | Qnames registered as Cypher aggregate functions. |
| `procedures_registered` | `list[str]` | Qnames registered as Cypher procedures. |
| `algorithms_registered` | `list[str]` | Qnames registered as graph algorithms. |
| `effective_capabilities` | `list[str]` | Capabilities granted (manifest declared ∩ host grants). |
| `denied_capabilities` | `list[str]` | Capabilities the plugin declared but the host did not grant. |
| `limits` | `dict` | The six limits each call runs under, by the names of `limits`; `None` is no limit. |

### Rhai and Python (PyO3) loads

The Rhai and PyO3 loaders are also Python-callable, but on different objects and
with different signatures from the two WASM methods above:

| Method | On | Async? | Signature | Scope |
| --- | --- | --- | --- | --- |
| `load_rhai_plugin` | `Uni` / `AsyncUni` | both | `(script: str, grants: list[str] \| None = None, limits: dict \| None = None) -> dict` | instance |
| `load_python_plugin` | `Uni` / `AsyncUni` | both | `(module_src: str, module_name: str, grants: list[str] \| None = None, limits: dict \| None = None) -> dict` | instance |
| `load_python_plugin` | `Session` / `AsyncSession` (from `db.session()`) | both | `(module_src: str, module_name: str, grants: list[str] \| None = None, limits: dict \| None = None) -> dict` | session |

`Session` also exposes the decorator surface — `@session.scalar_fn(...)` /
`@session.aggregate_fn(...)` / `@session.procedure(...)` plus
`session.finalize_plugin(plugin_id, version=None, grants=None, limits=None) -> dict` — as an
alternative to loading from a source string. All of these return a dict with
`plugin_id`, `version`, `scalars_registered`, `aggregates_registered`,
`procedures_registered`, `algorithms_registered`, `denied_capabilities` and `limits`
(note: no `effective_capabilities` key, unlike the two WASM methods). See
[Rhai](loaders/rhai.md) and [PyO3](loaders/pyo3.md) for usage.

### Listing and removing plugins

Every instance-scoped load (WASM, Extism, Rhai, Python) creates a registry
entry. Loading a plugin whose id is already installed is refused.

| Method | On | Returns |
| --- | --- | --- |
| `plugins()` | `Uni` (sync); `await AsyncUni.plugins()` | `list[tuple[str, int, str]]` — `(plugin_id, generation, state)`, state lowercase (e.g. `"active"`) |
| `remove_plugin(plugin_id)` | `Uni` (sync); `await AsyncUni.remove_plugin(plugin_id)` | `None`; unregisters everything the plugin registered |

<!-- doc-run: fresh -->
<!-- doc-run: setup
from uni_db import Uni

db = Uni.temporary()
script = '''
fn uni_manifest() {
    #{ id: "ai.example.geo", version: "0.1.0",
       scalar_fns: [#{ name: "zero", args: ["float"], returns: "float" }] }
}
fn zero(x) { 0.0 }
'''
db.load_rhai_plugin(script)
-->

```python
for plugin_id, generation, state in db.plugins():
    print(plugin_id, generation, state)
db.remove_plugin("ai.example.geo")
```

### Python exceptions

A refused install, removal or reload raises `UniPluginError` (a subclass of
`UniError`). It carries `.plugin` (the plugin id) and `.reason` (the snake_case
refusal tag, e.g. `"already_installed"`, `"in_use"`). Subclasses narrow it:
`UniPluginInitError` (init failed), `UniPluginInUseError` (another plugin
depends on it), `UniPluginDependencyError` (a dependency is missing) and
`UniPluginAbiError` (ABI range unsupported). A plugin that asks for more than its
limits has the reason `"limit_above_host"`.

A call that goes over a limit raises `UniPluginLimitError` (also a `UniError`) with
`.plugin` and `.limit`, the `plugin_limits` key that sets it.

```python
from uni_db import UniPluginError

try:
    db.load_rhai_plugin(script)
except UniPluginError as e:
    print(e.plugin, e.reason)
```

## Rust host API

The Rust host owns the loaders explicitly: you construct a `WasmLoader` /
`ExtismLoader`, pass the plugin bytes plus two capability sets, and receive a
`LoadOutcome`. `host_grants` gates which host fns are linked into the plugin's
import table; `registrar_caps` gates which registration surfaces the plugin may
use.

```rust
#[cfg(feature = "wasm-plugins")]
pub fn load_wasm_component(
    &self,
    loader: &uni_plugin_wasm::WasmLoader,
    bytes: &[u8],
    host_grants: &uni_plugin::CapabilitySet,
    registrar_caps: &uni_plugin::CapabilitySet,
) -> Result<uni_plugin_wasm::loader::LoadOutcome>;

#[cfg(feature = "extism-plugins")]
pub fn load_wasm_extism(
    &self,
    loader: &uni_plugin_extism::ExtismLoader,
    bytes: &[u8],
    host_grants: &uni_plugin::CapabilitySet,
    registrar_caps: &uni_plugin::CapabilitySet,
) -> Result<uni_plugin_extism::loader::LoadOutcome>;
```

For typed, in-process plugins use `add_plugin`:

```rust
pub fn add_plugin<P: uni_plugin::Plugin>(&self, plugin: P) -> Result<()>;
```

`add_plugin` and `reload` are where the host **signature trust policy** is enforced: the
plugin's manifest is checked against the configured `PluginTrustConfig` before
any registration runs. It then checks the ABI range, `scope = instance`, that the
id is not already installed and that every non-optional dependency is installed;
stages `register()`; checks the manifest's `side_effects`, `determinism` and
`provides` against the staged registrations; runs `init()`; and commits. Any
refusal is `UniError::PluginRefused { plugin, reason, message }` and installs
nothing. The full order, the shutdown contract, and the `remove_plugin` /
`reload` rules are in [Authoring native plugins → Lifecycle](authoring-rust.md#lifecycle).

```rust
pub fn plugins(&self) -> Vec<(PluginId, PluginHandle, LifecycleState)>;
pub fn plugin(&self, id: &PluginId) -> Option<PluginHandle>;
pub fn remove_plugin(&self, handle: &PluginHandle) -> Result<()>;
pub fn reload<P: uni_plugin::Plugin>(&self, handle: &PluginHandle, plugin: P) -> Result<PluginHandle>;
```

The default policy (`SignaturePolicy::Disabled`) accepts
everything; `RequireSigned` rejects an unsigned manifest or one signed by an
untrusted key. Compile-time built-in plugins are implicitly trusted.

The trust policy is set at build time:

```rust
pub fn plugin_trust(mut self, cfg: plugin_trust::PluginTrustConfig) -> Self;
```

```rust
let db = Uni::open("graph.uni")
    .plugin_trust(PluginTrustConfig::new(SignaturePolicy::RequireSigned, trust_root))
    .build()
    .await?;
```

See [Trust & Capabilities](trust-and-capabilities.md) for the full trust model.

### LoadOutcome

`uni_plugin_wasm::loader::LoadOutcome` and
`uni_plugin_extism::loader::LoadOutcome` share the same observable shape (the
two differ only in the concrete instance-pool type, which is held internally to
keep adapters alive):

| Field | Type | Meaning |
| --- | --- | --- |
| `plugin_id` | `String` | Reverse-DNS plugin id from the manifest. |
| `version` | `String` | Plugin version from the manifest. |
| `effective_capabilities` | `Vec<String>` | Capabilities granted (declared ∩ host). |
| `denied_capabilities` | `Vec<String>` | Capabilities declared but not granted. |
| `limits` | `PluginLimits` | The limits each call runs under. |
| `scalars_registered` | `Vec<String>` | Qnames registered as scalar fns. |
| `aggregates_registered` | `Vec<String>` | Qnames registered as aggregate fns. |
| `procedures_registered` | `Vec<String>` | Qnames registered as procedures. |
| `algorithms_registered` | `Vec<String>` | Qnames registered as graph algorithms. |
| `pool` | `Arc<…InstancePool>` | Instance pool shared by every adapter bound to this plugin; keeps the pool alive while any adapter remains registered. |

The Python load methods project every field except `pool` into the returned
dict.

## Capability names

Grant strings (Python `grants`, parsed by `Capability::parse_grant` into a
Rust `CapabilitySet`) use the variant names of `uni_plugin::Capability`. The
entries in `effective_capabilities` / `denied_capabilities` are each
capability's `Debug` rendering: the bare name for a variant without data
(`ScalarFn`), and the name with its attenuation for one that carries data
(`Network { allow: ["https://api.example.com/**"] }`). The authoritative set follows; see
[Trust & Capabilities](trust-and-capabilities.md) for how declared capabilities,
host grants, and the effective (intersected) set interact.

### Host-import surfaces

These gate capability-backed host functions. Most carry attenuation data in
Rust; as plain grant strings they request the variant.

| Name | Attenuation | Gates |
| --- | --- | --- |
| `Network` | `allow` [URL patterns](trust-and-capabilities.md#url-patterns) | HTTP egress. |
| `Filesystem` | `read` / `write` [path patterns](trust-and-capabilities.md#other-patterns) | Filesystem read / write. |
| `HostQuery` | `read_only`, `scopes` (label / edge-type prefixes) | Projecting a graph for `GraphCompute`: the labels and edge types an algorithm may read. No loader has a host function that runs a query. |
| `Kms` | `key_ids` | KMS sign / verify. |
| `Secret` | `ids` | Acquiring named secret handles. |
| `Lock` | `granularity` (`Nodes`/`Edges`/`Both`/`Global`; the narrower side holds) | Explicit node / edge lock primitives. **Reserved** — the capability is declared and intersected, but the host functions are not yet callable. |
| `Config` | `keys` patterns | Scoped configuration K/V access. **Reserved** — declared and intersected, host functions not yet callable. |

Grant strings accept either the PascalCase variant name (`HostQuery`) or the
serde kebab-case tag (`host-query`); both fold to the same capability.

!!! danger "A bare name is unlimited"

    A grant string carries no list, so it stands for `["**"]`: `"Filesystem"` is every
    file the process can read or write, `"Network"` every address, `"HostQuery"` every
    label and edge type. Nothing narrows it afterwards. A narrower grant needs Rust; see
    [Bare names](trust-and-capabilities.md#bare-names).

In a manifest, an omitted or empty list is **nothing** and `["**"]` (or `["*"]`)
is **everything**; an omitted `read_only` is `true`. An unknown field and a
pattern that does not parse refuse the manifest.

### Extension surfaces

These gate the registrar methods — which kinds of extension the plugin may
register.

| Name | Registers |
| --- | --- |
| `ScalarFn` | Cypher scalar functions. |
| `AggregateFn` | Cypher aggregate functions. |
| `WindowFn` | Cypher window functions. |
| `Procedure` | Cypher procedures (read-only). |
| `ProcedureWrites` | Procedures that may mutate the graph. |
| `ProcedureSchema` | Procedures that may issue DDL. |
| `ProcedureDbms` | Administrative procedures. |
| `LocyAggregate` | Locy aggregate functions. |
| `LocyPredicate` | Locy predicates (including neural). |
| `LocyGenerator` | Locy value generators. |
| `Operator` | Physical optimizer rules (`PluginRegistrar::optimizer_rule`); logical rules are refused. |
| `Index` | Index kinds. Registration is refused (`SurfaceUnsupported`). |
| `Storage` | Per-label storage providers (`PluginRegistrar::label_storage`). |
| `Algorithm` | Graph algorithms. |
| `GraphCompute` | GraphCompute coarse kernels (the handle-table runtime that guest-authored graph algorithms drive) — see [Graph Algorithms](graph-algorithms.md). |
| `Crdt` | CRDT kinds. |
| `Hook` | Session / query lifecycle hooks. |
| `Trigger` | Fine-grained mutation triggers. |
| `Type` | Logical (Arrow extension) types. Registration is refused (`SurfaceUnsupported`). |
| `Collation` | Collations (sort orders). Registration is refused (`SurfaceUnsupported`). |
| `PluginStorage` | Per-plugin scoped K/V store. **Reserved** — declared and intersected, host functions not yet callable. |

The Python load methods default to `ScalarFn`, `AggregateFn`, `Procedure` when
`grants` is omitted. A guest-authored graph algorithm needs the triple
`Algorithm` (register the algorithm), `GraphCompute` (drive the kernels), and
`HostQuery` (project the graph) — see
[Graph Algorithms](graph-algorithms.md) for the kernel catalogue and a worked example.

### Algorithm argument typing

`AlgorithmSignature.args` declares the arguments the algorithm expects. The
declared list is **type- and arity-checked at call time** (previously it was
inert metadata). The arg-type token vocabulary:

| Token | Accepts |
| --- | --- |
| `int` / `float` / `string` / `bool` | The corresponding primitive scalar. |
| `value` / `cypherValue` | A scalar **or** an array — e.g. a variable-length seed set through one declared parameter. |
| `list` / `array` | An array (required). |

The trailing projection-config object (`{nodeLabels, edgeTypes, projectAll}`) is
an implicit optional last argument and does **not** count against the declared
arity. Note that an unscoped GraphCompute projection now errors — pass
`projectAll: true` for the whole graph, or name `nodeLabels` / `edgeTypes`. See
[Graph Algorithms → Arguments and projecting the graph](graph-algorithms.md#arguments-and-projecting-the-graph)
for the full contract and the worked `CALL` examples.

### Not guest-grantable (internal / first-party)

These capabilities exist but are **never** grantable from a bare grant string —
`Capability::parse_grant` rejects them, and only first-party host code may
construct them directly. Requesting one from Python raises `ValueError`, as an unknown
name does; the CLI prints a warning and goes on without it.

| Name | Purpose |
| --- | --- |
| `Auth` | Authentication providers. |
| `Authz` | Authorization policies. |
| `Cdc` | CDC output sinks. |
| `Catalog` | Catalogs / virtual schemas ([guide](catalog-providers.md)). |
| `PluginDeclare` | Authority to call `uni.plugin.declare*` meta-procedures. |

### Resource quotas

Quotas carry a number, so `Capability::parse_grant` rejects a bare quota name. In
Python the number goes into the `limits` of the load; the quotas without a key in the
last column can be set only from Rust. In a manifest's
`capabilities:` list it is `value`: `{"kind": "memory-bytes", "value": 1048576}`.

A quota is a ceiling. The host's holds for a plugin that does not mention it, a
plugin may ask for less, and one that asks for more than the host allows is refused
(`limit_above_host`). [Quotas](trust-and-capabilities.md#quotas) has the defaults
and what each runtime can enforce.

| Name | Bound | Limits | Key in `limits` |
| --- | --- | --- | --- |
| `WallClockMillisPerCall` | `u64` | Wall-clock milliseconds of one call. Also the GraphCompute deadline and the ceiling on host HTTP timeouts. | `call_timeout` (seconds) |
| `FuelPerCall` | `u64` | Rhai operations of one script function call, or WebAssembly fuel of one call. | `fuel_per_call` |
| `MemoryBytes` | `u64` | Memory of one WebAssembly instance, or of one Rhai value. | `max_memory_bytes` |
| `MaxOutputBytes` | `u64` | Bytes one call may return. | `max_output_bytes` |
| `MaxCallDepth` | `u32` | Rhai script functions active at once, at most 64. | `max_call_depth` |
| `ConcurrentInstances` | `u32` | Calls of the plugin at once. | `max_concurrent_calls` |
| `TotalMemoryBytes` | `u64` | Memory of all WebAssembly instances of the plugin together. | |
| `MaxResultRows` | `u64` | Rows one procedure call may return. | |
| `GraphComputeWork` | `u64` | GraphCompute work budget (kernel operations) per algorithm call. | |
| `GraphComputeArenaBytes` | `u64` | GraphCompute handle-arena bytes per algorithm call. | |
| `BackgroundJob` | `max_concurrent: u32` | Background / scheduled jobs; a registration gate that carries a concurrency quota. | |

> **Contract for adding a capability.** `Capability::grant_name` is an exhaustive
> match with no wildcard arm, and the `every_variant_classified_exactly_once`
> test in `uni-plugin` asserts every variant is classified as grantable, quota,
> or internal. A new `Capability` variant therefore fails to compile / fails the
> test until it is classified here — this is what keeps the grant surface (and
> this table) from drifting.

## See also

- [Concepts](concepts.md) — the plugin model and lifecycle.
- [Trust & Capabilities](trust-and-capabilities.md) — the permission and trust model.
- [Loaders](loaders/index.md) — per-runtime loading guides.
- [Authoring](authoring.md) — writing your own plugin.
- Generated API docs: [Python API](../api/python/index.md), [Rust API](../api/rust/index.md).
