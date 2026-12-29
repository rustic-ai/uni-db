# Plugin Concepts

Uni's extensibility is a single registry-backed plugin framework. Whether you are adding a scalar function, a custom aggregate, a Locy aggregate, a procedure, a label-storage provider, a physical optimizer rule, a CRDT, or an auth provider, the path is the same: you implement one of the framework's *surface traits*, describe your extension with a `PluginManifest`, register it through a `PluginRegistrar`, and the engine resolves it at call time from a shared `PluginRegistry`.

The whole model fits in two axes and one lifecycle:

- **Surfaces** — *what* you extend. There are 22 extension surfaces (scalar functions, aggregates, label storage, triggers, …), each gated by a capability; three of them (index kind, collation, logical type) are refused at registration. Picking a surface means picking which trait you implement.
- **Loaders** — *how* you author and sandbox the code. The same surface can be authored in native Rust, in WebAssembly (Component Model or Extism), in Rhai, or in Python via PyO3. The loader decides the language, the boundary, and the sandbox — not what the extension does.
- **Declare → register → resolve** — the lifecycle every plugin follows regardless of surface or loader. A manifest *declares* identity, surfaces, and capabilities; a registrar *registers* the surfaces (gated by trust); the planner and executor *resolve* them by name at query time.

Built-in functionality goes through this exact path — the CRDTs are ordinary `CrdtKindProvider` registrations, and Locy's `MNOR`/`MPROD` aggregates are ordinary `LocyAggregate` registrations. If the framework can't express a built-in, the framework is wrong.

This page is the mental model. For hands-on authoring see [Authoring](authoring.md); for loader specifics see [Loaders](loaders/index.md); for the security boundary see [Trust & Capabilities](trust-and-capabilities.md).

---

## Surfaces

A **surface** is a single extension point — one trait in `crates/uni-plugin/src/traits/`. There are 22 of them (the `SurfaceKind` variants), each `Send + Sync + 'static` and each speaking Arrow at its boundary. They group into three layers by *when* they run.

| Layer | Surface | Trait | Built-ins shipped |
|---|---|---|---|
| **Query-time** | Scalar function | `ScalarPluginFn` | 1 placeholder (`builtin.identity`); the built-in Cypher functions are native, not registrations |
| | Aggregate function | `AggregatePluginFn` + `PluginAccumulator` | — |
| | Window function | `WindowPluginFn` | — |
| | Procedure (`CALL`) | `ProcedurePlugin` + `ProcedureHost` | 38 APOC + schema/algo/search |
| | Locy aggregate | `LocyAggregate` + `LocyAggState` | **10** (see below) |
| | Locy predicate | `LocyPredicate` | — |
| | Locy generator | `LocyGenerator` | — |
| | Optimizer rule (physical only) | `OptimizerRuleProvider` | — |
| | Index kind | `IndexKindProvider` | — (refused at registration; serve a plugin vector index as an `IndexHandle` via `PluginRegistry::register_index_handle`) |
| **Engine** | Label storage | `Storage` | — (`MemoryStorage` reference implementation for the conformance suite; Lance storage is native, not a registration) |
| | Algorithm | `AlgorithmProvider` + `AlgorithmHost` | 44 qnames: the 37 `uni-algo` algorithms plus 7 providers (`algo.reachability`, `algo.pagerank`, `algo.sssp`, `path.expand`, `algo.gcpagerank`, `algo.gcwalks`, `algo.gcoverlap`); `algo.pageRank` and `algo.pagerank` both compute PageRank |
| | CRDT kind | `CrdtKindProvider` + `CrdtState` | 5 (LWW / OR-Set / G-Counter / MV-Register / RGA) |
| | Logical type | `LogicalTypeProvider` | — (refused at registration) |
| | Collation | `CollationProvider` | — (refused at registration) |
| **Lifecycle / integration** | Session hook | `SessionHook` | phased + legacy bridge |
| | Trigger | `TriggerPlugin` | 1 reference (`LabelAuditTrigger` on `_AuditMe`, async) |
| | Background job | `BackgroundJobProvider` + `JobHost` | ttl_sweep / compaction / statistics_refresh |
| | CDC output | `CdcOutputProvider` + `CdcStream` | — |
| | Catalog ([guide](catalog-providers.md)) | `CatalogProvider` + `CatalogTable` | 1 reference (`EmptyCatalog`) |
| | Replacement scan | `ReplacementScanProvider` | 1 reference (`NeverReplacementScan`, never replaces) |
| | Auth | `AuthProvider` | — |
| | Authz | `AuthzPolicy` | — |

The authoritative count is the **22** registrable surfaces asserted in
`uni_plugin::surfaces` (`assert_eq!(kinds.len(), 22)`). `OperatorProvider`,
`StorageBackend`, `PregelProgramProvider` and `Connector` were removed in 3.0.
`PluginRegistrar::index_kind`, `::collation` and `::logical_type` always fail with
`SurfaceUnsupported` (after the capability check), because no DDL, comparison, sort,
cast or schema path consults them; the built-in collation, logical-type and exact-KNN
types stay exported for direct use. `optimizer_rule` accepts only physical rules: uni
builds the physical plan itself and runs no DataFusion optimizer pass, so a logical
rule would never apply (see [Authoring native plugins](authoring-rust.md#surfaces-traits-and-registrar-methods)).
Registering a surface requires holding its capability. Capabilities are a
separate, larger enum: `uni_plugin::Capability` has 26 extension-surface variants
(for example `Procedure` is split into `Procedure`, `ProcedureWrites`,
`ProcedureSchema` and `ProcedureDbms`, and `GraphCompute` gates the kernels guest
algorithms drive) plus host-import and quota variants. (Neural predicates register through the `LocyPredicate` surface; rerankers are *not* a plugin surface — they are a separate subsystem.)

**Rust-only vs. loader-portable.** Only the native Rust loader can author the in-process surfaces. The sandboxed and scripted loaders (WASM Component Model, Extism, Rhai, PyO3) author four: **scalar function, aggregate, procedure, and graph algorithm** (algorithms drive the GraphCompute kernels; see [Graph Algorithms](graph-algorithms.md)). The remaining surfaces are deep in-process contracts — `&Expr` trees, async streams, trait objects — that are Rust-only in v1. So "what can a Python plugin do?" has a crisp answer: scalar fns, aggregates, procedures, and graph algorithms.

### Locy aggregates

The Locy logic engine plugs into the same `LocyAggregate` surface. Ten aggregates ship built-in — `MIN`, `MAX`, `SUM`, `MSUM`, `COUNT`, `COUNTALL`, `AVG`, `COLLECT`, `MNOR`, `MPROD` — each a registration, none hardcoded. Non-recursive Locy `FOLD` dispatches through `LocyAggState` rather than a name match (this was gap **G1**, now fixed), so a user-registered Locy aggregate is a first-class citizen in `FOLD`. The trait lives in `traits/locy.rs`; a `LocyAggregate` declares its semilattice and ingests Arrow index batches.

---

## Loaders

A **loader** turns plugin *bytes or source* into registered surfaces. All five loaders converge on the same `PluginRegistrar`, so a registered `Arc<dyn ScalarPluginFn>` looks identical to the executor regardless of where it came from.

| Loader | Language | Boundary | Sandbox |
|---|---|---|---|
| **Rust** | native Rust | native trait object | none (trusted, compile-time) |
| **WASM Component Model** | any WASM language | WIT bindings, Arrow IPC | wasmtime + WIT |
| **Extism** | any WASM language | Arrow IPC / JSON over linear memory | Extism host-fn ABI |
| **Rhai** | Rhai script | `rhai::Engine` | Rhai engine |
| **PyO3** | Python | Arrow C Data Interface (PyCapsule) | none (trusted, in-process) |

Pick Rust for hot paths, PyO3/Rhai for in-process ops and data-science authoring, and the WASM loaders for untrusted or polyglot third-party code. See [Loaders](loaders/index.md) for the full matrix and per-loader guides.

---

## QName resolution

Every registered extension is addressed by a **qualified name**: `QName { namespace, local }` (`crates/uni-plugin/src/qname.rs`). The `namespace` part is a reverse-DNS plugin id; the `local` part is the per-plugin item name. Written out, a qname looks like `ai.example.geo.haversine` — namespace `ai.example.geo`, local `haversine`.

Reverse-DNS namespacing keeps two plugins from colliding on a common local name (two vendors can both ship a `distance` without clashing). A handful of single-token ids are reserved for framework built-ins and migration aids (`builtin`, `apoc-core`, `custom`, `user.legacy`); third-party plugins must use reverse-DNS form.

Resolution happens at **query-plan time**, not at parse time and not by a hardcoded `match`. The planner and executor consult the registry by qname via point-lookups — there are zero hardcoded dispatch arms left. Cypher call sites match qnames case-insensitively; Locy call sites match case-sensitively. For procedures, the dispatcher tries the exact `namespace.local` first, then strips a leading `uni.` prefix and probes the conventional namespaces, falling back only if nothing resolves.

---

## Manifest & ABI

A plugin's `PluginManifest` (`crates/uni-plugin/src/manifest.rs`) is its self-description — read and validated *before* any surface is registered. It declares:

- **Identity** — `id` (reverse-DNS), `version` (semver), and the host `abi` range the plugin targets.
- **Surfaces** — `provides` (a `ProvidedSurfaces` inventory) enumerates exactly what `register()` will populate, so the host can validate and route before registration runs.
- **Capabilities** — the `CapabilitySet` the plugin *requests* at load time (see below).
- **Semantics & provenance** — `determinism` (`Pure` / `SessionScoped` / `Nondeterministic`), `side_effects`, `scope`, an optional Blake3 `hash`, and an optional Ed25519 `signature`.
- **Dependencies** — `depends_on`, a list of `{id, version_req, optional}`. A native plugin installs only when every non-optional dependency is installed at a matching version.

For native plugins and built-ins, `side_effects`, `determinism` and a non-empty `provides` are checked against what `register()` actually staged, and a mismatch refuses the plugin (`ManifestMismatch`). `scope` must be `instance`. See [Lifecycle](authoring-rust.md#lifecycle).

**The wire format for sandboxed loaders is Arrow IPC.** When a plugin runs outside the host process — WASM Component Model or Extism — columnar data crosses the boundary as Arrow IPC bytes: the host serializes input columns, the plugin deserializes, computes, and serializes results back. (The in-process loaders avoid the copy: PyO3 uses the Arrow C Data Interface, native Rust passes trait objects directly.) This is why cross-loader **byte-parity** is testable — the CM and Extism paths produce bit-identical results to the Rust reference.

The ABI range is a semver `VersionReq` (`^1`, `>=1, <99`, …) keyed off the host *major* version. A native plugin whose range matches none of `uni_plugin::HOST_ABI_MAJORS` (currently `[1]`) is refused (`AbiUnsupported`).

---

## The capability model

A capability is permission to do one thing — register a particular surface, or call a particular host service (network, KMS, secrets, GraphCompute), or consume a bounded resource. For WASM and Extism plugins the governing rule is one line:

> **effective = declared ∩ granted**

The manifest *declares* the capabilities the plugin wants; the host *grants* a set at load time; the plugin runs with the intersection, resource by resource: an allow-list reaches only what [both lists reach](trust-and-capabilities.md#allow-lists), and an empty one reaches nothing. A capability the plugin declared but the host did not grant is simply absent — and absence is enforced, not advisory. There is intentionally **no global `PluginConfig`**: every grant is a deliberate, per-load decision.

**Rhai, Python and native plugins differ.** A Rhai script has no way to declare host access, so the grant alone is the access. Python and native plugins run with the rights of the process, whatever is granted. [What each loader does](trust-and-capabilities.md#what-each-loader-does) compares them.

For the two WebAssembly loaders, absence takes effect like this:

- **Extism filters host functions at load.** Only the host functions for *granted* capabilities are linked into the plugin; an ungranted host function is never installed.
- **WASM Component Model** records the effective set and surfaces it as `effective_capabilities` / `denied_capabilities`. Alongside the always-available `host-log` and `host-trace-context`, the capability-gated `host-net` (HTTP GET/POST, added to the linker only when `Network` is granted) and `host-graph` / `host-arena` (added only when `GraphCompute` is granted) are wired today; `host-fs` is not yet exposed on the Component Model. Extism wires `uni_http_get` / `uni_http_post` (`Network`), `uni_kms_sign` / `uni_kms_verify` (`Kms`), `uni_secret_acquire` (`Secret`) and `uni_graph_call` (`GraphCompute`), each filtered in by its granting capability. Neither ABI has filesystem or host-query functions today.

In both, and for a native plugin, registering a surface without its capability fails the whole load; nothing of it is installed. The Rhai and Python loaders instead leave out the entries whose surface was not granted, register the rest, and name what is missing in `denied_capabilities`.

**Per-call resource limits.** The host limits the time, fuel, memory, output, call depth and concurrency of each call of a guest plugin, for the whole database (`plugin_limits`) and per load (`limits`); each runtime has defaults, 30 seconds per call among them. A manifest may lower a limit and is refused when it asks for more, and a load that sets a limit its runtime cannot enforce is refused. `GraphComputeWork` and `GraphComputeArenaBytes` cap a guest algorithm's kernel work and handle-arena bytes per call; they can be set only from Rust. See [Quotas](trust-and-capabilities.md#quotas).

See [Trust & Capabilities](trust-and-capabilities.md) for the full capability taxonomy, signing, and trust policy.

---

## Load → register → resolve

Every plugin, on every loader, flows through one lifecycle: the host loads bytes, the loader checks the artifact's hash pin, if there are pins, and validates the manifest, the registrar stages surfaces, the host checks the manifest against them and (for native plugins) runs `init()`, the staged surfaces commit into the registry, and — later, at query time — the planner resolves a qname and invokes the surface.

```mermaid
sequenceDiagram
    participant Host
    participant Loader
    participant Registrar
    participant Registry
    participant Planner as Planner / Executor

    Host->>Loader: load(bytes, granted_capabilities)
    Loader->>Loader: guests: check the hash pin
    Loader->>Loader: parse & validate the manifest
    Loader->>Loader: native plugins: verify the signature by policy
    Loader->>Loader: work out what is granted
    Loader->>Registrar: register() — one call per surface
    Registrar->>Registrar: gate each call vs. effective caps + namespace (staged)
    Registrar->>Registrar: check manifest side_effects / determinism / provides
    Registrar->>Registrar: Plugin::init() (native plugins)
    Registrar->>Registry: commit_to_registry() (atomic)
    Note over Registrar,Registry: any failure aborts the whole batch; nothing is installed
    Registry-->>Host: LoadOutcome (effective + denied caps, counts)

    Note over Planner,Registry: ── later, at query time ──
    Planner->>Registry: resolve(QName)
    Registry-->>Planner: Arc<dyn Surface>
    Planner->>Planner: invoke (Arrow data in / out)
```

Before staging, a native plugin's id must not already be installed and its non-optional dependencies must be installed. Guest plugins (Rhai, Python, WASM, Extism) get a registry entry too: `Uni::plugins()` lists them and `Uni::remove_plugin` unloads them. Guests export no `init`/`shutdown` hooks. A native plugin's `shutdown()` runs once per successful `init()`: at `remove_plugin`, on the old instance at `reload`, if the commit after `init` fails, and at database teardown in reverse install order.

The two halves are deliberately decoupled. **Load → register** happens once, eagerly, with full validation, **in every process that opens the database**: plugins are not stored with it. **Resolve → invoke** happens per query, as a cheap point-lookup against the registry — and because the registry hands back an `Arc`, a long-running query keeps invoking the version it started with even if the plugin is hot-reloaded underneath it.
