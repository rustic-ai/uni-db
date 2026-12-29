---
title: Authoring native (Rust) plugins
status: ga
---

# Authoring native (Rust) plugins

The sandboxed loaders ([WASM Component Model](loaders/wasm-components.md),
[Extism](loaders/extism.md), [Rhai](loaders/rhai.md), [PyO3](loaders/pyo3.md)) cover scalar
functions, aggregates, procedures, and graph algorithms. **Native Rust plugins** are the only kind
that can author the remaining extension surfaces — physical optimizer rules, label storage, CRDTs,
hooks, triggers, auth, CDC outputs, and more — because those surfaces are in-process Rust traits
with no cross-ABI wire format. Three surfaces (index kinds, collations, logical types) are refused
at registration for every plugin; see the [surface table](#surfaces-traits-and-registrar-methods).

A native plugin is a Rust type that implements the [`Plugin`](#the-plugin-trait) trait and is added
to the database with `Uni::add_plugin`. It is **trusted**: it runs in-process with no sandbox, so
only load native plugins you compiled or audited. It is part of the process and not of the
database: call `add_plugin` each time the database is opened.

## The `Plugin` trait

The trait is deliberately small — all per-surface detail lives in the capability traits. A plugin
is a *bundle* of registrations:

```rust
use uni_plugin::{Plugin, PluginManifest, PluginRegistrar, PluginError};

pub struct GeoPlugin {
    manifest: PluginManifest,
}

impl Plugin for GeoPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    fn register(&self, r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
        r.scalar_fn(/* qname, signature, impl */)?;
        Ok(())
    }

    // `init(&self, cx)` and `shutdown(&self)` have default no-op bodies; see below.
}
```

- **`manifest()`** returns the plugin's [`PluginManifest`](concepts.md#manifest-abi) — id (reverse-DNS),
  version, ABI range, declared capabilities, determinism, and an optional Ed25519 signature.
- **`register()`** is called once at load time with a `PluginRegistrar`. Every registration is
  capability-gated and staged; the registrar commits atomically only if `register()` returns `Ok`.
- **`init()` / `shutdown()`** have default no-op bodies. The host calls `init(&PluginInitContext)`
  once at install, after `register()` and the manifest checks and before any registration is
  visible, and calls `shutdown()` exactly once for every successful `init()`. See
  [Lifecycle](#lifecycle).

Add it to a database:

```rust
let db = Uni::in_memory().build().await?;
db.add_plugin(GeoPlugin::new())?;   // trust policy (signature) is enforced here
```

`Uni::add_plugin<P: Plugin>(&self, plugin: P) -> Result<()>` validates the manifest against the
host [trust policy](trust-and-capabilities.md), runs `register()`, checks the manifest against the
staged registrations, runs `init()`, and commits. The full order is in [Lifecycle](#lifecycle).

## Lifecycle

`Uni::add_plugin(plugin)` runs these steps in order. The first one that fails refuses the plugin
and installs nothing:

1. The trust policy (signature) is enforced.
2. The manifest's `abi` range must match a host ABI major (`uni_plugin::HOST_ABI_MAJORS`,
   currently `[1]`), else `AbiUnsupported`.
3. The manifest's `scope` must be `instance`. A `scope = session` manifest is refused
   (`ScopeUnsupported`); to load a Python plugin for one session use
   `Session::add_python_plugin`.
4. No plugin with the same id may be installed (`AlreadyInstalled`). To replace one, use
   `Uni::reload(handle, plugin)`, or `remove_plugin` it first.
5. Every non-optional `depends_on` entry must be installed at a version satisfying its
   `version_req` (`DependencyMissing`). Dependencies install first; there is no batch install, so
   dependency cycles cannot form.
6. `register()` stages the registrations (capability- and namespace-gated).
7. The manifest's `side_effects`, `determinism` and `provides` are checked against the staged
   registrations (`ManifestMismatch`; rules below).
8. `Plugin::init(&PluginInitContext)` runs. The context carries `effective_caps`, `plugin_id` and
   `host_abi_major`; it has no database handle, and nothing of the plugin is visible yet. A
   failing `init` (`InitFailed`) commits nothing and installs nothing.
9. The registrations commit atomically. If the commit fails after a successful `init`, the host
   calls the plugin's `shutdown()`.

Refusals are `UniError::PluginRefused { plugin, reason: PluginRefusal, message }`. The reasons are
`AlreadyInstalled`, `NotInstalled`, `AbiUnsupported`, `ScopeUnsupported`, `DependencyMissing`,
`InUse`, `InitFailed`, `SurfaceUnsupported`, `ManifestMismatch`, `GuestReload`,
`TriggerPredicate` and `LimitAboveHost` (guest plugins only);
`PluginRefusal::as_str()` gives the snake_case tag (`already_installed`, …).

**Shutdown.** `Plugin::shutdown()` is called exactly once per successful `init()`:

- at `Uni::remove_plugin`;
- at `Uni::reload`, on the old instance;
- when the commit after `init` fails;
- at database teardown (`Uni::shutdown` / `shutdown_in_place`, or when the last handle to the
  primary database is dropped), in reverse install order. Each call is panic-contained: a panic is
  logged and teardown continues. The built-in plugins are initialized at build and shut down last;
  they are not listed by `Uni::plugins()`.

Dropping a fork or snapshot view does not shut plugins down. After teardown `Uni::plugins()` is
empty.

**Remove.** `Uni::remove_plugin(handle)` is refused with `InUse` while another installed plugin
lists it as a non-optional dependency, and with `NotInstalled` for an unknown id.

**Reload.** `Uni::reload(handle, new)` runs the same checks as `add_plugin` on the new plugin, and
also requires its version to satisfy the `version_req` of every installed dependent (else
`InUse`). The new plugin's `register()` is staged and its `init()` runs while the old instance
still serves. Then the old registrations are evicted, the new ones commit, the CRDT compatibility
check runs, the old instance's `shutdown()` runs, and the generation is bumped. Neither `reload` nor
`remove_plugin` waits for statements that already resolved the old instance: they finish on it, so
`shutdown()` can run while they call it. Every refusal leaves the old plugin installed, registered and `Active` under its old
generation; a new instance whose `init()` succeeded is shut down. A plugin loaded through a guest
loader cannot be reloaded with a native object (`GuestReload`): remove it and load the new
artifact.

### Manifest consistency

At install (native plugins and built-ins alike) the manifest must agree with what `register()`
staged, or the plugin is refused with `ManifestMismatch`:

- `side_effects = read-only` admits only Read-mode procedures whose own `side_effects` is
  read-only; `writes` admits graph-writing procedures but not ones that declare external I/O;
  `external-io` admits all.
- `determinism = pure` admits only `Immutable` scalar, aggregate and window functions;
  `session-scoped` admits `Immutable` and `Stable`; `nondeterministic` admits all.
- A non-empty `provides` must list exactly what `register()` registers, per surface, by local
  name. Entries in `storage_backends`, `connectors`, `index_kinds` or `logical_types` are refused,
  since no plugin can register those. An empty `provides` is not checked.

A procedure's own `side_effects` is enforced too. The mode decides whether a procedure gets a
writer, so a `Read`-mode procedure declaring `Writes` is refused at registration
(`ProcedureSignatureInvalid`); a write procedure declares `ProcedureMode::Write`. A procedure
declaring `ExternalIo` acts outside the database, where no rollback reaches, so it is refused
(before it runs) in an `ASSUME` body and in a session-level Locy program, whose effects are
discarded or deferred to `tx.apply`; schema and administrative procedures are refused there for
the same reason. It runs in a transaction and in a plain query. Nondeterminism alone (a UUID
generator) is not a side effect: declare it `ReadOnly`.

## Surfaces, traits, and registrar methods

Each surface is a trait in `uni_plugin::traits` plus a `PluginRegistrar` method that registers an
implementation. The method requires the matching [capability](reference.md#extension-surfaces); a
plugin whose manifest didn't declare it fails registration with `PluginError::CapabilityRequired`.

| Surface | Trait | Registrar method |
|---|---|---|
| Scalar function | `ScalarPluginFn` | `scalar_fn(qname, sig, f)` |
| Aggregate function | `AggregatePluginFn` | `aggregate_fn(qname, sig, f)` |
| Window function | `WindowPluginFn` | `window_fn(qname, sig, f)` |
| Procedure | `ProcedurePlugin` | `procedure(qname, sig, p)` |
| Optimizer rule (physical only) | `OptimizerRuleProvider` | `optimizer_rule(r)` |
| Index kind (refused: `SurfaceUnsupported`) | `IndexKindProvider` | `index_kind(kind, p)` |
| Label storage | `Storage` | `label_storage(label, s)` |
| CRDT kind | `CrdtKindProvider` | `crdt_kind(kind, p)` |
| Session / query hook | `SessionHook` | `hook(h)` |
| Trigger | `TriggerPlugin` | `trigger(t)` |
| Graph algorithm | `AlgorithmProvider` | `algorithm(qname, p)` |
| Locy aggregate | `LocyAggregate` | `locy_aggregate(qname, a)` |
| Locy predicate | `LocyPredicate` | `locy_predicate(qname, sig, p)` |
| Locy generator | `LocyGenerator` | `locy_generator(qname, sig, g)` |
| Logical (Arrow extension) type (refused: `SurfaceUnsupported`) | `LogicalTypeProvider` | `logical_type(t)` |
| Authentication | `AuthProvider` | `auth_provider(p)` |
| Authorization | `AuthzPolicy` | `authz_policy(p)` |
| Collation (refused: `SurfaceUnsupported`) | `CollationProvider` | `collation(c)` |
| CDC output sink | `CdcOutputProvider` | `cdc_output(c)` |
| Catalog / virtual schema | `CatalogProvider` | `catalog(c)` |
| Replacement scan | `ReplacementScanProvider` | `replacement_scan(s)` |
| Background job | `BackgroundJobProvider` | `background_job(j)` |

An aggregate's accumulator receives each batch through
`PluginAccumulator::update_rows(values, rows)`: one array per argument, each
`rows` long. Its default forwards to `update_batch(values)`. An aggregate
declared with no arguments gets an empty `values` and must override
`update_rows` to see `rows`; one that implements only `update_batch` is
refused at its first non-empty batch rather than folding nothing. Arguments
passed to a zero-argument aggregate are refused at planning.

How to serve labels and relationship types from a table of your own, including what a node's id
is and what steps support, is in [Catalog providers](catalog-providers.md).

A label or edge type that a catalog resolves, and a label for which a replacement scan
returns a table, is read-only: every write and every declaration of the name is refused,
unless the schema already declares it. That holds for a replacement scan even in a session
that has replacement scans off. A catalog that resolves a name the schema declares fails to
register with `NameDeclared`. Both providers are asked about a written name once per
statement.

There are **22** surfaces (`SurfaceKind`). The list is asserted against the code in
`uni_plugin::surfaces` (`assert_eq!(kinds.len(), 22)`), so it cannot drift
silently. Three of them are refused at registration:

- **Index kind, collation, logical type.** `index_kind`, `collation` and `logical_type` always fail
  with `SurfaceUnsupported` (after the capability check), because no DDL, comparison, sort, cast or
  schema path consults them. To serve a vector index through a plugin, register an `IndexHandle`
  with `PluginRegistry::register_index_handle`.

Two more carry restrictions:

- **Optimizer rule.** Only physical rules are accepted. `optimizer_rule` refuses a provider whose
  `phase()` is `Logical` or `Both`, or a `Physical` provider whose `physical_rule()` is `None`,
  with `SurfaceUnsupported`. uni lowers Cypher and Locy into its own logical plan and builds the
  physical `ExecutionPlan` tree itself (`HybridPhysicalPlanner`); no DataFusion logical or physical
  optimizer pass runs, so a logical rule would never be applied. Registered physical rules run on
  every finished physical plan (the statement plan, every execution-time sub-plan such as a
  correlated subquery body or a Locy clause body, PROFILE's plan, and EXPLAIN's: EXPLAIN builds
  the physical plan to refuse what running would refuse and drops it, so a rule runs there, and a
  rule that breaks the schema fails EXPLAIN too, but EXPLAIN renders the logical plan, which no
  rule changes), in ascending `precedence()`
  (registration order among equals), before deadline guards and fetch pushdown. A rule may not
  change the plan's column names or types; when its `schema_check()` is `true` it may not change
  the schema at all. A violation fails the query with an error naming the rule. An operator a rule
  inserts that is not metered shows as unmeasured in PROFILE. `OptimizerRuleProvider::rule()` is
  deprecated.
- **Label storage.** Reads of the label come from the plugin's `Storage`. Writes to the label
  (`CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, and bulk `insert_vertices`) are refused with
  `UniError::InvalidArgument` naming the label, because a row written to native storage would
  never be read back once flushed. Write through the plugin's own store.

Session hooks: `on_parse` runs once for every statement that the authorization policies allowed, before
it runs: queries, writes, cursors, EXPLAIN, PROFILE, prepared statements and Locy programs, in a session
or a transaction. A statement that a procedure, a trigger or a Locy program runs is part of the one that
started it. `on_execute_end` runs once for each of them when it ends, also when it fails or is cancelled:
`ctx.source` is its text and `ctx.outcome` is `Completed`, `Failed` or `Cancelled`. A cursor ends when it is
exhausted, fails or is dropped; one dropped before its end is `Cancelled`. `Transaction::apply` is one
statement with the text `<locy-apply>`.

`on_parse` sees the query text and the parameters (`ctx.params`; read each with
`uni_plugin::convert::argument_value`). Return `false` from `reads_params` if the hook does not read
them, so that they are not converted for it. `on_execute_start` runs once per statement, after parse and logical planning and
right before execution (also for plan-cache hits, cursors and PROFILE; once per Locy program; not
for EXPLAIN, and not when parse or planning fails); `HookOutcome::Reject` stops the statement with
`UniError::HookRejected`. `on_abort` runs once when a transaction ends without committing, with
`ctx.reason` set to `"rollback"`, `"dropped without commit"` or `"commit failed: <error>"`.
`on_analyze` and `on_plan` are deprecated and never called; use `on_parse` / `on_execute_start`,
or a physical optimizer rule to rewrite plans.

### Algorithm slices

A native algorithm can state the **kernel slices** it needs in its `AlgorithmSignature`. A slice is
a versioned family of kernels. The host checks the list when the algorithm is registered, so a
plugin built for a newer host fails with a clear error (`0x86A`, naming the slice) instead of at the
first unknown kernel.

| Slice | Provides |
| --- | --- |
| `graph-compute@1` | The read-only coarse kernels over a projected graph: traversal, SpMV, set and edge-mask operations, sampling, similarity, emit. |
| `graph-arena@1` | Mutable session-local structure an algorithm **grows** during a call — search trees, residual networks, agent populations — plus `arena_freeze` to turn one into an ordinary graph. |

```rust
slices: vec![
    SliceReq { slice: "graph-compute".into(), version: 1 },
    SliceReq { slice: "graph-arena".into(),   version: 1 },
],
```

Leaving out a slice you use is not an error: the `GraphCompute` capability gates the kernels, the
list only buys the check. WASM, Extism, Rhai and Python algorithms have no place to declare slices
and get no such check.

!!! warning "Removed in 3.0"
    `OperatorProvider`, `StorageBackend`, `PregelProgramProvider` and `Connector`
    — and their registrar methods `operator()`, `pregel()`, `connector()` and
    `storage_backend()` — were **deleted** in 3.0 as dead registrable surfaces.
    Custom per-label storage now goes through `label_storage`.

Registrar methods return `Result<&mut Self, PluginError>`, so registrations chain:

```rust
// A plugin must register within its own namespace — the QName namespace has to
// match the manifest id (here `ai.example.geo`), or registration is rejected.
fn register(&self, r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
    r.scalar_fn(QName::new("ai.example.geo", "haversine"), sig_haversine(), Arc::new(Haversine))?
     .scalar_fn(QName::new("ai.example.geo", "bearing"), sig_bearing(), Arc::new(Bearing))?;
    Ok(())
}
```

A scalar implementation is an `Arc<dyn ScalarPluginFn>` that exposes its `FnSignature` and an
invoke method over Arrow batches. See the built-in `identity` scalar in
`crates/uni-plugin-builtin/src/scalar_fns/mod.rs` for the full shape, including `FnSignature`
(`ArgType` / `NullHandling`) and error reporting via `FnError`. The host converts each argument
to the `ArgType::Primitive` type the signature declares before `invoke` is called (see
[argument conversion](authoring.md#the-registered-qname-and-signature)), so `invoke` may downcast to it.

Build an `FnError` with `FnError::new(code, message)` (or `FnError::retryable`). When the failure
comes from another error, attach it with `.with_cause(err)`: a typed engine error behind it (a
`UniError` from a statement your plugin ran, an option refusal) then reaches the caller as its own
`UniError` variant and Python exception class instead of `UniQueryError` with your message.

```rust
let rows = run_statement(&host, cypher)
    .map_err(|e| FnError::new(0x100, format!("my.proc: statement failed: {e}")).with_cause(e))?;
```

!!! note "Window functions"
    `WindowPluginFn` is implementable today, but no built-in window function ships as a reference
    yet — model it on the scalar/aggregate built-ins.

## Built-in plugins are the reference

Every built-in in uni-db is itself a native plugin, so the source is the canonical worked example
for each non-trivial surface:

- **Index handle** — `crates/uni-plugin-builtin/src/index_vector.rs` (an exact-KNN vector index
  implementing the build / handle traits). It is not registered as an index kind; the type stays
  exported for direct use, and an `IndexHandle` is served through
  `PluginRegistry::register_index_handle`.
- **CRDTs** — `crates/uni-plugin-builtin/src/crdts.rs` (`lww-register`, `or-set`, `g-counter`,
  `mv-register`, `rga`; `CrdtKindProvider` + `CrdtState`).
- **Label storage** — `crates/uni-plugin-builtin/src/storage.rs` (`MemoryStorage`, an in-memory
  `Storage` implementation used by the conformance suite; registered per label with
  `PluginRegistrar::label_storage`). Lance storage is native, not a plugin registration.
- **Scalars** — `crates/uni-plugin-builtin/src/scalar_fns/mod.rs`.

## Capabilities and trust

A native plugin still declares capabilities in its manifest. `add_plugin` takes no host grant set:
the registrar admits exactly the manifest's declared capabilities, so a plugin that didn't declare
`Crdt` cannot call `crdt_kind`, even in-process. (There is no `declared ∩ granted` step on this
path; trust comes from the signature policy and from compiling the code in.) Host-import capabilities
(`Network`, `Filesystem`, `HostQuery`, `Kms`, `Secret`, `Config`) gate the host services a plugin
may call. See [Trust & Capabilities](trust-and-capabilities.md) for the signature policy and the
declared-∩-granted model, and [Reference](reference.md) for the full capability list.

## See also

- [Concepts](concepts.md) — the plugin / manifest / registrar / registry model.
- [Catalog providers](catalog-providers.md) — labels and relationship types served by a plugin.
- [Authoring (sandboxed loaders)](authoring.md) — WASM Component Model and Extism.
- [Trust & Capabilities](trust-and-capabilities.md) — signatures, trust roots, capability intersection.
- [Reference](reference.md) — load APIs, capability names, and resource quotas.
