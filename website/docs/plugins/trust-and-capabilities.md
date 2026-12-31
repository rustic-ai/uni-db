# Trust & Capabilities

The host security model for plugins answers two independent questions. **Trust**
decides *whether, and whose,* code is allowed to load at all — by checking
manifest signatures, signing-key roots, and content hash-pins. **Capabilities**
decide *what a plugin, once loaded, is permitted to do* — the grant set that
gates each extension surface and host import, plus the resource quotas that bound
its execution.

These are deliberately separate axes. A plugin can be fully trusted (signed by a
key in your root) and still be granted nothing but a single scalar-function
surface; conversely, an unsigned plugin loaded under a permissive policy is still
subject to the capability set you grant it. This page covers both, and is precise
about what is enforced today versus deferred — see the [Scope note](#scope-note).

For the broader model, see [Concepts](concepts.md); for exact type signatures,
see [Reference](reference.md); for the per-loader details, see
[Loaders](loaders/index.md).

## Trust vs capabilities

| Concern | Question | Mechanism | Configured on |
| --- | --- | --- | --- |
| **Trust** | Whether/whom to load | Signature policy, trust root, artifact hash-pin | The host builder (`plugin_trust`) |
| **Capabilities** | What a loaded plugin may do | Grant set, quotas | The load call (`grants=[...]`) |

Trust is a per-instance, host-level decision: one signature policy and one trust
root govern the whole `Uni` instance. Capabilities are a per-load decision: every
plugin you load is granted its own set, and two loads of the same artifact may be
granted differently.

Neither is stored, and nor is a plugin: **plugins are not part of the database.** Each
process that opens the database loads them again, with the grants it chooses.

### What each loader does

| | WASM, Extism | Rhai | Python | Native Rust |
| --- | --- | --- | --- | --- |
| Isolation | sandboxed | sandboxed, in the process | **none**: runs with the rights of the process | none: part of the process |
| Host access (`Network`, `Filesystem`, …) | what the manifest declares **and** the host grants | **the grant alone**; a script cannot declare it | does not depend on grants | does not depend on grants |
| Surface declared, not granted | the load fails | skipped, listed in `denied_capabilities` | skipped, listed in `denied_capabilities` | not applicable: the manifest is the grant |
| Procedure that writes, without `ProcedureWrites` | the load fails | the load fails | the load fails | `add_plugin` fails unless its manifest declares it |
| Host function used, not granted | the load fails | loads; the call fails with `Function not found` | not applicable | not applicable |
| Manifest signature | not checked | not checked | not checked | checked by `add_plugin` and `reload` |
| Artifact hash pin | checked | checked | checked for a source string, **not** for decorators | not applicable |

A load refused for a surface or a procedure mode that was not granted raises
`UniError::InvalidArgument` (Python `UniInvalidArgumentError`) and names the missing
capability.

### What Python cannot set

Three things exist only in Rust, so a host written in Python runs without them:

- **Trust**: signature policy, trust root and hash pins. The Python `UniBuilder` has no
  such setting; nothing is verified there.
- **Narrow allow-lists**: a grant is a name in Python and in the CLI, and
  [the bare name is unlimited](#bare-names).
- **Four quotas**: `GraphComputeWork`, `GraphComputeArenaBytes`, `MaxResultRows` and
  `TotalMemoryBytes`. The other [limits](#quotas) can be set.

## Signature policy

`SignaturePolicy` (in `uni-plugin`, `crates/uni-plugin/src/verify.rs`) has three
levels, dialled up over time without changing call sites:

- **`Disabled`** — the default. Signature checks are skipped entirely; signed and
  unsigned manifests both pass *without inspection*. This is the back-compatible
  v1 behavior.
- **`WarnIfUnsigned`** — runs the verifier. A manifest with a signature is
  verified against the trust root; a manifest *without* one is accepted but emits
  a `tracing::warn!`. Use this to observe your plugin surface before enforcing.
- **`RequireSigned`** — runs the verifier and rejects anything that is not
  validly signed: an unsigned manifest, a signature whose `key_id` is not in the
  trust root, or a bad signature all produce a `PluginError`.

The policy concerns native plugins: `Uni::add_plugin` and `reload` check it. The
guest formats (WASM, Extism, Rhai, Python) carry no signature, so no policy refuses
them; [pin their hashes](#artifact-hash-pinning) instead.

The host sets the policy on the builder via `plugin_trust`, which exists only in Rust.

=== "Rust"

    ```rust
    use std::sync::Arc;
    use uni_db::Uni;
    use uni_db::api::plugin_trust::PluginTrustConfig;
    use uni_plugin::verify::{SignaturePolicy, TrustRoot};

    let mut root = TrustRoot::new();
    root.allow_with_key("release-2026", release_pubkey_bytes); // [u8; 32]

    let db = Uni::open("./db")
        .plugin_trust(PluginTrustConfig::new(
            SignaturePolicy::RequireSigned,
            root,
        ))
        .build()
        .await?;
    ```

    The default — equivalent to omitting `plugin_trust` entirely — is
    `SignaturePolicy::Disabled` with an empty trust root, which accepts every
    plugin. `PluginTrustConfig::default()` constructs exactly that.

## Trust root & keys

A `TrustRoot` is the set of signing keys the host accepts. You build it
explicitly:

```rust
let mut root = TrustRoot::new();
root.allow_with_key("ops@example.com", pubkey_bytes); // 32-byte Ed25519 key
```

`allow_with_key(key_id, public_key)` binds a key id to its 32-byte Ed25519 public
key; the related `allow(key_id)` adds a key id *without* key material, which is
useful for shape-only verification and tests.

Cryptographic verification of a signed manifest (`verify_signed_manifest` /
`verify_ed25519`) is **always compiled** — there is no Cargo feature gating it
and no degraded shape-only fallback. `ed25519-dalek` is an unconditional
dependency of `uni-plugin`, whose only feature is `otel`. The verifier is also
fail-closed: a `key_id` present in the trust root but carrying no public-key
bytes (the `allow()` shape-only path) is **rejected**, not waved through.

### Signing a manifest

No tool signs a manifest; the publisher does it with an Ed25519 key. The signed
bytes are

1. the text `uni-plugin-manifest-sig:v1` and one zero byte, then
2. the whole manifest as compact JSON, with every field present, the keys of every
   object sorted, and `signature` set to `null`.

The signature covers every field, so a change to a capability breaks it as a change
to `hash` does. It is stored in the manifest as standard base64:

```rust
use base64::Engine;
use ed25519_dalek::{Signer, SigningKey};
use uni_plugin::PluginManifest;
use uni_plugin::manifest::ManifestSignature;

/// Signs `manifest` with `key`, which hosts know as `key_id`.
fn sign(
    mut manifest: PluginManifest,
    key: &SigningKey,
    key_id: &str,
) -> serde_json::Result<PluginManifest> {
    manifest.signature = None;
    let mut bytes = b"uni-plugin-manifest-sig:v1\0".to_vec();
    // By way of `Value`, whose maps are sorted. The `preserve_order` feature of
    // `serde_json` would change that: do not enable it here.
    bytes.extend(serde_json::to_vec(&serde_json::to_value(&manifest)?)?);
    let signature = base64::engine::general_purpose::STANDARD.encode(key.sign(&bytes).to_bytes());
    manifest.signature = Some(ManifestSignature {
        algorithm: "ed25519".to_owned(),
        key_id: key_id.to_owned(),
        value: signature,
    });
    Ok(manifest)
}
```

The host puts the matching public key, `key.verifying_key().to_bytes()`, into its trust
root under the same `key_id`. A manifest signed for a release before 7.0.0 has to be
signed again: its signed form was another one.

### Artifact hash-pinning

`PluginTrustConfig::pinned_artifacts` is an optional set of Blake3 hex digests.
With `None` (the default) pinning is off. With a set, every loader entry point
that receives the plugin itself — a WASM component, an Extism module, a Rhai script,
a Python source string — rejects one whose digest is not in it, before it is
instantiated and before any capability is granted. An empty set refuses every
artifact. Python functions registered with decorators have no source to pin and are
**not checked**.

`b3sum` prints the digest. It is not a SHA-256: a value from `sha256sum` never matches,
and then every load is refused.

```bash
b3sum ./plugin.wasm
# af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262  ./plugin.wasm
```

```rust
let mut trust = PluginTrustConfig::default();
trust.pinned_artifacts = Some(BTreeSet::from([
    "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262".to_string(),
]));
```

The pin is deliberately **external** to the artifact. A digest carried inside a
plugin's own manifest is self-certifying — anyone able to rewrite the payload can
rewrite the digest beside it — so an embedded `hash` field is only meaningful
when a [signature](#signing-a-manifest) covers the whole manifest.

### Why it is not in `UniConfig`

`TrustRoot` holds raw public-key material and is intentionally **neither `Clone`
nor `Serialize`**. The serializable `UniConfig` is cloned into every session and
fork, so a non-`Clone`, non-`Serialize` object cannot live there. If you go
looking for a `trust_root` field in [Configuration](../reference/configuration.md),
you will not find one — by design.

Instead the trust policy is a *builder-level runtime object*: you pass
`PluginTrustConfig` to `UniBuilder::plugin_trust`, it is stored on the instance's
internal state (`UniInner`), wrapped in an `Arc` so it can be shared across
`at_snapshot` / `at_fork` clones, and consulted at every plugin-load site. There
is intentionally no global, serializable plugin-config struct.

## Grants & capabilities

The authority of a WASM or Extism plugin is its **effective capability set**, the
intersection of what its manifest *declares* and what the host *grants*:

```text
effective = declared ∩ granted
```

A capability such a plugin never declared is not given to it, and one the host did
not grant is left out even if declared.

!!! warning "For Rhai the grant alone is the access"

    A Rhai manifest has no place to declare host access, so there is nothing to
    intersect. With `grants=["ScalarFn", "Filesystem"]` **every** script can read and
    write files, whether or not it says so, and no field of the result shows that it
    can. Grant `Filesystem`, `Network`, `Kms` or `Secret` only to a script you have
    read.

A Python plugin runs in the interpreter of the process and can do whatever the
process can. Grants decide only what it registers.

On the load APIs, the `grants` argument is a list of capability *name* strings.
Common grants:

| Grant | Surface |
| --- | --- |
| `ScalarFn` | Register Cypher scalar functions |
| `AggregateFn` | Register Cypher aggregate functions |
| `Procedure` | Register Cypher procedures (read-only) |
| `Algorithm` | Register graph algorithms |
| `GraphCompute` | Drive the GraphCompute coarse kernels (guest-authored graph algorithms) |
| `Filesystem` | Filesystem read/write host import |
| `Network` | HTTP egress host import |
| `HostQuery` | Project a graph for `GraphCompute`: which labels and relationship types an algorithm may read. No loader has a host function that runs a query |
| `Kms` | KMS sign/verify host import |
| `Secret` | Acquire named secret handles |

The full grantable set — 21 extension registration-gates plus 7 allow-list host
surfaces — is the single source of truth in `uni_plugin::Capability`; see the
[reference](reference.md#capability-names) for the complete tables. A
guest-authored graph algorithm needs the triple `Algorithm` + `GraphCompute` +
`HostQuery`.

### Allow-lists

`Network`, `Filesystem`, `HostQuery`, `Kms`, `Secret` and `Config` carry lists of
what they reach. An empty or omitted list reaches **nothing**; `["**"]` (or
`["*"]`) alone reaches **everything**. The two are different values
(`AllowList::nothing()` and `AllowList::everything()` in Rust), and a pattern that
does not parse refuses the manifest or the grant.

The effective list admits only what both the plugin's and the host's list admit.
Two lists with nothing in common leave the capability in the effective set
reaching nothing, and it is reported in `denied_capabilities`. When two patterns
overlap without one containing the other (`*-eu` and `prod-*`), the overlap is not
granted: write the narrower pattern on one side.

```rust
use uni_plugin::{AllowList, Capability, CapabilitySet};

let grants = CapabilitySet::from_iter_of([
    Capability::Network {
        allow: AllowList::only(["https://api.example.com/v1/**"])?,
    },
    Capability::HostQuery {
        read_only: true,
        scopes: AllowList::only(["Person", "KNOWS"])?,
    },
]);
```

#### Bare names

!!! danger "A bare `Filesystem` or `Network` is unlimited"

    Python and the CLI take names only, and a name without a list stands for
    `["**"]`. `grants=["Filesystem"]` is **the whole disk, read and write**, with the
    rights of the process, and `"Network"` is every address the process can reach,
    private ones included. `"HostQuery"` is every label and relationship type.

    Do not give these to code you do not trust. To allow one directory or one host,
    load the plugin from Rust with an `AllowList`.

#### URL patterns

`Network` patterns are written `scheme://host[:port][/path]`. A URL is parsed once,
by the parser the HTTP client uses, and each part is matched on its own.

| Part | Write | Matches |
| --- | --- | --- |
| Scheme | `http`, `https` | That scheme. No other scheme can be granted. |
| Host | `api.example.com`, `10.0.0.1`, `[::1]` | That host. |
| | `*.example.com`, `api-*.example.com` | `*` stays inside one label: `eu.example.com`, not `a.eu.example.com`. |
| | `**.example.com` | One or more labels in front, not `example.com` itself. |
| | `**` | Any host, addresses included. |
| Port | nothing | The scheme's default port only. |
| | `:8443`, `:*` | That port; any port. |
| Path | nothing | `/` only. |
| | `/v1/*/items` | `*` stays inside one segment. |
| | `/v1/**` | Anything below `/v1/`. `**` must be the last segment. |

- Hosts are compared after normalization: letter case, one final dot,
  internationalized names, and every way to write an IPv4 address
  (`0x7f.1` is `127.0.0.1`). A wildcard never matches an address.
- Paths are compared after `.` and `..` are resolved. A URL whose path would gain a
  `..` when decoded again (`..%2f`, `%252e%252e`) is refused, and `*` does not match a
  segment holding an escaped `/`.
- A URL with a user name or password is refused. The query string is not
  matched.
- Redirects are not followed; the plugin gets the redirect response.

!!! warning "Names are not resolved"

    The check is on the name, not on the address it resolves to. A permitted name
    that resolves to a private or link-local address is requested, and so is one
    whose address changes between two requests. Grant names whose DNS you trust,
    and block private ranges in the network the process runs in if plugins must not
    reach them. `**` as a host, and `["**"]`, include private addresses.

#### Other patterns

- **`Filesystem`** patterns are absolute paths. `*` stays inside one segment
  (`/data/*.csv`) and a final `**` is everything below (`/data/**`). A path is matched
  as written, then again after its links are followed, and is opened without
  following any link, so one put in its place meanwhile is refused. A link to a path
  that does not exist and anything but a regular file are refused. Hard links and
  mounts inside the granted directory are not detected. On Windows a pattern names
  its drive (`C:/data/**` or `C:\data\**`); one without a drive matches no file
  there, and network paths (`\\server\share`) are refused. On Windows only the last
  part of the path is protected from being replaced during the call.
- **`HostQuery` `scopes`** are prefixes of label and edge-type names, compared with
  case: `Person` admits `Person` and `PersonArchive`. Under a list, a projection must
  name both `nodeLabels` and `edgeTypes`, because leaving one out reads them all.
- **`Kms`, `Secret`, `Config`** patterns are plain text where `*` matches any run of
  characters.

### What is *not* grantable from a string

Two classes of capability are deliberately unreachable through the `grants` list:

- **Resource quotas** carry a numeric value. Six of them are set with the `limits` of
  the load (see [Quotas](#quotas)); [four others](#other-quotas), `GraphComputeWork`
  among them, only from Rust. A bare name such as `"FuelPerCall"` is accepted only
  where the runtime has a default for it, and stands for that default. A quota the host
  sets holds for the plugin whether or not its manifest names it.
- **Internal / first-party** capabilities (`Auth`, `Authz`, `Cdc`, `Catalog`,
  `PluginDeclare`) are never granted to a guest; only host code constructs them.

Grant names are case-insensitive and accept the PascalCase variant name or the
kebab-case tag: `HostQuery` and `host-query` resolve identically. Only `-` is
folded, so `host_query` is an unknown name. Every load method of Python raises
`ValueError` on an unknown or internal name and on a quota without a default. The CLI
prints a warning and goes on without it.

### How withheld capabilities take effect

The [table above](#what-each-loader-does) has the outcome per loader. In detail:

- **Rhai and Python** — entries of a surface that is not granted are left out, the rest
  is registered, and the load succeeds. **Read `denied_capabilities`**: a load with the
  wrong grants can register nothing at all. A procedure of mode `write`, `schema` or
  `dbms` is the exception: without `ProcedureWrites`, `ProcedureSchema` or
  `ProcedureDbms` the load fails, so that it is never registered as something less.
- **Extism** — the host-function set is filtered at load: only the host functions
  for granted capabilities are linked into the plugin.
- **WASM Component Model** — the loader computes the effective set and reports it
  as `effective_capabilities` / `denied_capabilities`. The capability-gated
  `host-net` import (HTTP GET/POST) is added to the linker only when `Network` is
  granted — a plugin importing it without the grant fails at link time. The
  always-available `host-log` and `host-trace-context` imports are linked
  unconditionally. (`host-fs` is not yet exposed on the Component Model. Extism
  wires `uni_http_get`, `uni_http_post`, `uni_kms_sign`, `uni_kms_verify`,
  `uni_secret_acquire` and `uni_graph_call`; neither ABI has filesystem or
  host-query functions.)

=== "Python"

    <!-- doc-run: skip reason="the wheel has no WebAssembly loaders" -->

    ```python
    from uni_db import Uni

    db = Uni.open("./db")

    with open("geo_component.wasm", "rb") as f:
        outcome = db.load_wasm_component(f.read(), grants=["ScalarFn"])

    # Extism plugins use the same grants list. (Shown on a second instance:
    # both geo builds register `ai.example.geo.haversine`, and a qname can be
    # registered only once per instance.)
    db2 = Uni.temporary()
    with open("geo_extism.wasm", "rb") as f:
        outcome = db2.load_wasm_extism(f.read(), grants=["ScalarFn"])
    ```

    Both methods exist only in a build with the `wasm-plugins` /
    `extism-plugins` features; the published wheels omit them.

    Passing `grants=["ScalarFn"]` grants exactly the scalar-function surface and
    nothing else — no network or key-management host imports are linked.

## Authorizing statements

Trust and capabilities bound what a plugin may do. What a **user** may do is
decided by the `AuthzPolicy` plugins you register: each is asked before a
session's or transaction's statement runs, with the session's `Principal`
(`Uni::session_with_credentials`, `Session::with_principal`), an action verb and
the labels, relationship types and operations the statement names. Policies are
registered from Rust. With none registered nothing is checked.

A policy registered on the database (`Uni::plugin_registry`) judges every session. One
registered on a session (`Session::plugin_registry`) judges that session as well:
both are asked and any refusal wins, so a session policy can restrict the session
further but never allow what the database's policies refuse. It applies to the session's
statements, transactions, prepared statements, Locy programs and commit streams, also
those already open, and a fork opened from the session starts with it. Other sessions
are not affected.

| Statement or operation | Verbs |
| --- | --- |
| `MATCH … RETURN`, `SHOW …`, a `READ` procedure, a Locy query | `read` |
| `session.watch()` | `read`, for each label and edge type as a commit is delivered |
| `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, `FOREACH`, a `WRITE` procedure | `write` |
| `bulk_insert_*`, `bulk_writer`, `appender`, `update_vertex_properties`, `delete_vertex_by_vid` | `write` |
| `CHECKPOINT`, `Session::flush` (Python `session.flush()`) | `write` |
| Locy `DERIVE` | `read` and `write` |
| `uni.plugin.declare*`, `uni.periodic.*` | `write`, and what the body or statement they are given needs |
| `CREATE` / `ALTER` / `DROP` of a label, edge type, index of any kind or constraint | `schema` |
| `uni.schema.create*` / `drop*`, a `SCHEMA` procedure | `schema` |
| `fork_schema()`, `build_fork_local_index` | `schema` |
| `VACUUM`, `uni.admin.*`, a `DBMS` procedure | `dbms` |
| `BACKUP`, `COPY … TO` | `read` and `dbms` |
| `COPY … FROM` | `write` and `dbms` |
| Creating a fork (opening one needs nothing) | `dbms` |
| Loading a Python plugin into a session | `dbms` |
| `EXPLAIN`, `.explain()` | what the statement it plans needs |
| Methods of `Uni` itself | not judged |

`uni.admin.compactionStatus` and `uni.admin.snapshot.list` are reads.

- **A statement needs every verb it uses**, and the policy is asked once for
  each. `COPY Person TO 'f.csv'` needs `read` and `dbms`; a `CREATE` followed by
  `CALL uni.schema.createLabel(...)` needs `write` and `schema`. `write` covers
  what the same statement reads.
- **`EXPLAIN` and `.explain()` need what the statement needs**, though they do
  not run it.
- **Verbs come from the parsed statement.** Comments, casing, `UNION`,
  `CALL { }` and parameters do not change them, and text that does not parse is
  refused.
- **A procedure counts as its declared mode**, and a declared procedure's body
  may do no more than that mode. Declaring a procedure or trigger also needs the
  rights its body uses, because the body later runs without being judged again; a
  trigger also needs `read` on what its event filter names. A trigger whose action
  names a label by an expression, or calls a declared or Python procedure, needs
  every label, because the action runs for no principal.
- **Labels are found wherever they are named**: in a pattern, as an argument
  of `uni.vector.query`, `uni.fts.query`, `uni.search`, `uni.sparse.query`,
  `uni.algo.*`, `uni.graph.project` or `uni.schema.*`, or behind the name of an
  index, a constraint or a stored projection. One given by a parameter or an
  expression is judged when the call runs, before the procedure starts, with the
  path `CALL <procedure>`.
- **A stored projection keeps the labels it was built from.** Using it needs them,
  whoever built it. When its `nodeQuery` or `edgeQuery` does not show them all (a
  computed label, another stored projection, a rerouted, declared or Python
  procedure), using it needs every label and edge type. Write the labels in the
  queries to share a projection with a restricted principal.
- **Names are given as the statement writes them.** Case matters in labels and
  edge types: `MATCH (s:secret)` reads vertices labelled `secret` and nothing of
  `Secret`, and a policy sees `secret`. A rule for `Secret` says nothing about
  `secret`; if both exist, list both. A "did you mean `Secret`?" hint is given only
  to a principal that may read `Secret`.
- **A rerouted call is judged as the procedure that runs.** When a
  `ReplacementScanProvider` replaces an unknown procedure name, the policy is asked
  about the replacement and its arguments, with the path `CALL <replacement>`,
  before it starts. A label served by a provider is not in the catalog and is sent
  as written.
- **Loads of edges name the labels of the vertices they join**:
  `bulk_insert_edges`, `bulk_writer().insert_edges` and `COPY … FROM` of an edge
  type. A `COPY … FROM` is asked about those when it has read the file, before it
  writes a row. A vertex without a label, or one that does not exist, counts as
  every label.
- **A pattern with no label touches every label.** `MATCH (n)`, `(:Doc)-->(x)`, a
  variable-length path and an algorithm without `nodeLabels` send `"*"` and every
  declared label (edge type). A principal barred from a label must name the labels
  it reads. A policy that bars a label the schema does not declare must refuse
  `"*"` itself.
- **A variable narrows a pattern only while it holds a vertex or relationship of the
  graph.** `MATCH (n:Doc) … EXISTS { (n)-[:LIKES]->(:Doc) }` reads `Doc`. A name a
  `WITH` has dropped, a loop variable, a parameter, a value returned by a procedure
  and a variable that may hold something else than an element do not narrow: the
  pattern counts as every label or type. Repeat the label in the pattern, as in
  `EXISTS { (n:Doc)-[:LIKES]->(:Doc) }`.
- **`session.watch()` shows what the principal may read.** Names a policy refuses
  are left out of a commit (`redacted` is then true, and `mutation_count` 0), and
  a commit with nothing left is not delivered. CDC outputs and native triggers are
  installed by the application and see every row.
- **A procedure of your own** says what it reads: `ProcedureSignature::reads`, and
  `NamedArgType::names` for each argument that names a label, an edge type or a
  projection. Declare `GraphReads::Unlisted` when it runs Cypher or reads data the
  signature does not list, and `Nothing` only when it reads none.
- **Methods of the `Uni` handle are not judged** (`schema()`, `load_schema`,
  snapshots, `drop_fork`, `promote_from_fork`): they have no principal. Give users
  sessions, not the handle.

A policy should deny verbs it does not know.

`Resource::properties` lists only the keys of property maps written in a pattern
(`MATCH (n:Doc {t: 1})`). It does not list `n.t`, so do not build a rule on it.

An error can still tell a principal that something exists: `DELETE n` (without
`DETACH`) fails when `n` has a relationship of any type, and `REMOVE n:Doc` when one
requires the label. Neither names a type the principal may not read.

The order of rows can do the same. Without `ORDER BY` it is not specified, and after an
`OPTIONAL MATCH` it can differ when a node has a barred relationship, though the rows are the
same. Add `ORDER BY` where that matters.

### Declared procedures, functions and triggers

What `uni.plugin.declare*` declares belongs to the principal that declared it
(`declared_by` in `uni.plugin.listDeclared()`):

- **Only the declarer, or a principal with `dbms`, may replace or drop it.**
  Anyone else gets `AuthorizationDenied`. The replacement belongs to whoever
  replaced it. With no policy registered everyone has `dbms`.
- **A session without a principal is one declarer, `anonymous`**, not all of them.
  A trigger's action is a different one, `anonymous (unattended)`.
- **Names that differ in case only are one name.** Declare it again with the
  spelling it has, or drop it first.
- **Built-in and natively registered names cannot be declared**, by anyone and in
  any case: everything under `uni.`, the built-in functions, and the functions and
  procedures of loaded plugins.
- **The part after the dot is a second name of a declared function** (`price()` for
  `acme.price()`), unless a built-in, a native or another declared function has it.
  Call it by its full name.

**What you trust when you call someone else's declaration.** The body of a
procedure runs with *your* rights, not its declarer's:

- Its declarer, or a principal with `dbms`, can replace the body at any time.
- The declarer needed the rights the body showed when it was declared. A label
  computed when the body runs is judged then, for you. If you may read `Secret` and
  the declarer may not, such a body can copy what you read to where the declarer
  reads it.
- A declared function or aggregate computes a value from its arguments; it reads
  and writes nothing.

So call only procedures of principals you trust with everything you may read and
write. Have shared procedures declared by one administrative principal.

## Quotas

Every call into a plugin loaded from Rhai, WebAssembly, Extism or Python runs
under limits the host sets. Native Rust plugins are part of the process and are
not limited.

| Limit | Quota capability | Rhai | WASM, Extism | Python |
| --- | --- | --- | --- | --- |
| `call_timeout` | `WallClockMillisPerCall` | 30 s | 30 s | 30 s |
| `fuel_per_call` | `FuelPerCall` | 10,000,000 operations | not metered | refused |
| `max_memory_bytes` | `MemoryBytes` | per value: 64 MiB of text, 4,194,304 array entries, 1,048,576 map entries | 1 GiB per instance | refused |
| `max_output_bytes` | `MaxOutputBytes` | 1 GiB | 1 GiB | 1 GiB |
| `max_call_depth` | `MaxCallDepth` | 64, which is also the most | refused | refused |
| `max_concurrent_calls` | `ConcurrentInstances` | not limited | the number of cores, at least 16 | not limited |

The table shows what holds when nothing is set. "Refused" means that the runtime
cannot enforce the limit: a load that sets it fails, so a limit is never accepted
and then ignored. Zero is refused too.

A call is one batch of rows of a scalar function or an aggregate, or one run of a
procedure or algorithm. The operations of a Rhai script count per script function
call, so per row for a scalar function that is not vectorized.

### Setting limits

=== "Python"

    <!-- doc-run: setup
    script = '''
    fn uni_manifest() {
        #{ id: "ai.example.ledger", version: "0.1.0",
           scalar_fns: [#{ name: "total", args: ["int"], returns: "int" }] }
    }
    fn total(x) { x }
    '''
    -->

    ```python
    import uni_db

    db = (
        uni_db.UniBuilder.open("./graph")
        # The default and the ceiling of every plugin load.
        .config({"plugin_limits": {"call_timeout": 10.0}})
        .build()
    )
    outcome = db.load_rhai_plugin(
        script,
        grants=["Algorithm", "GraphCompute", "HostQuery"],
        # For this plugin.
        limits={"fuel_per_call": 200_000_000, "call_timeout": 5.0},
    )
    print(outcome["limits"])  # what is in force
    ```

    Every `load_*` method and `finalize_plugin` takes `limits`, on the sync and
    the async classes. `call_timeout` is in seconds or a `timedelta`.

=== "Rust"

    ```rust
    let db = Uni::open("./graph")
        .config(UniConfig {
            plugin_limits: PluginLimits {
                call_timeout: Some(Duration::from_secs(10)),
                ..PluginLimits::default()
            },
            ..UniConfig::default()
        })
        .build()
        .await?;
    let grants = CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::FuelPerCall(200_000_000),
        Capability::WallClockMillisPerCall(5_000),
    ]);
    db.load_rhai_plugin(&RhaiLoader::new(), script, &grants)?;
    ```

=== "CLI"

    ```bash
    # Checks that the script loads under these limits. The plugin is not stored:
    # each process that opens the database loads it again.
    uni plugin --path ./graph install ./ledger.rhai --fuel-per-call 200000000 --call-timeout-ms 5000
    ```

Three places set a limit, and the lowest holds:

1. `UniConfig::plugin_limits` is the default and the ceiling of the database. A
   load that asks for more fails with `UniError::InvalidArgument`. Unset, a load
   may choose any value.
2. The limits of the load replace the runtime's default, upward or downward.
3. The plugin's manifest may ask for less. A manifest that asks for more than
   the host allows is refused: `UniError::PluginRefused` with the reason
   `limit_above_host`, in Python `UniPluginError`.

A plugin states its limits in a `limits` map (Rhai), in `fuel_per_call`,
`timeout_ms` and `memory_max_pages` (WASM, Extism), or as quota entries of its
`capabilities`. A Python module has no such place.

### One runtime apart

`plugin_limits` applies to every runtime. A limit there that a runtime cannot
enforce, such as `fuel_per_call` for Python, refuses every plugin of that runtime,
and the error says how to go on. `plugin_runtime_limits` makes the exception:

=== "Python"

    ```python
    config = {
        "plugin_limits": {"fuel_per_call": 50_000_000},
        "plugin_runtime_limits": {
            "python": {"fuel_per_call": None},          # lifted
            "wasm": {"fuel_per_call": 5_000_000_000},   # another ceiling
        },
    }
    ```

=== "Rust"

    ```rust
    let config = UniConfig {
        plugin_limits: PluginLimits {
            fuel_per_call: Some(50_000_000),
            ..PluginLimits::default()
        },
        plugin_runtime_limits: PluginRuntimeLimits {
            python: RuntimeLimits {
                fuel_per_call: LimitOverride::Lift,
                ..RuntimeLimits::default()
            },
            wasm: RuntimeLimits {
                fuel_per_call: LimitOverride::Set(5_000_000_000),
                ..RuntimeLimits::default()
            },
            ..PluginRuntimeLimits::default()
        },
        ..UniConfig::default()
    };
    ```

The runtimes are `rhai`, `wasm`, `extism` and `python`. A limit that is not named
is the one of `plugin_limits`. A lifted one is the runtime's own default, which for
Python fuel is none, and a load may then choose any value the runtime can enforce.

### What happens at a limit

The statement fails with `UniError::PluginLimitExceeded { plugin, limit, message }`,
in Python `UniPluginLimitError` with `.plugin` and `.limit`, the name in the first
column. If it wrote, its transaction is rollback-only. The database and the plugin
stay usable. An algorithm that runs out of time fails with
`UniError::GraphComputeIncomplete` and the reason `timeout`, as it does when its
kernels use up the time.

Cancelling a statement, or its timeout, also stops the guest code it is running,
with `UniError::Cancelled` or `UniError::Timeout`.

### Waiting for a place

A call over `max_concurrent_calls` waits until another call of the plugin ends, in
the order of arrival. It waits no longer than `call_timeout`, and stops waiting when
its statement is cancelled or times out. The time of the call itself starts after
the wait. A query calls a function from one thread per partition, so its own
partitions may wait for each other under a low limit.

Two calls do not wait. They fail at once with `UniError::PluginLimitExceeded` and
the limit `max_concurrent_calls` when every place is taken:

- A call made inside another call of the same plugin, such as a function whose host
  function runs a query that calls the plugin again. The outer call holds a place
  and waits for the inner one. A plugin that does this needs a place for each level.
- A call on a single-threaded runtime whose thread a running call needs.

A guest that starts a thread of its own and runs a query there is not seen as the
outer call, and neither are two plugins that call each other. Such calls wait, and
fail after `call_timeout`.

### What cannot be stopped

- **Python** is interrupted with `KeyboardInterrupt` between two bytecodes. A call
  inside a C function, such as one long `time.sleep` or an extension that keeps the
  interpreter lock, ends only when that function returns. A guest that catches
  `BaseException` in a loop is not stopped. Run code you do not trust in WebAssembly.
- **Host functions** that block, such as an HTTP request, end by their own timeout,
  which a `call_timeout` you set also bounds. The guest is stopped when they return.
- **Rhai memory** is bounded per value, not in total: a script may hold several
  values of the largest size. With `max_memory_bytes = n` a string holds `n` bytes,
  an array about `n / 16` entries and a map `n / 64`. The script's manifest is held
  to it too.
- **The Haskell runtime of an Extism plugin** (`hs_init`) starts before the timed
  call. Such a plugin counts fuel even when `fuel_per_call` is not set, and its start
  is stopped by a fixed amount of it. The start code of every other Extism plugin is
  part of the call and of its time.

### Other quotas

These are set only from Rust, as capabilities in the grant set
(`Capability::GraphComputeWork(..)`). Python's `limits`
and the CLI do not take them.

| Quota | Bounds |
| --- | --- |
| `GraphComputeWork` | Maximum GraphCompute kernel work per algorithm call |
| `GraphComputeArenaBytes` | Maximum GraphCompute handle-arena bytes per algorithm call |
| `MaxResultRows` | Rows one procedure call may return |
| `TotalMemoryBytes` | Memory of all instances of a WASM or Extism plugin together: it lowers `max_memory_bytes` and `max_concurrent_calls`. Refused for Rhai and Python |

`WallClockMillisPerCall` is also the GraphCompute deadline of an algorithm and the
ceiling on the timeouts of host HTTP requests.

## Scope note

!!! warning "Signatures protect native plugins only"

    The signature policy and trust root are enforced where a native plugin is
    registered: `Uni::add_plugin` and `reload`.

    The manifests of WASM components, Extism modules, Rhai scripts and Python plugins
    **carry no signature**, and `RequireSigned` does not refuse them. Their integrity
    is checked only by the host's [artifact hash-pins](#artifact-hash-pinning), when
    `pinned_artifacts` is set, and not at all for Python decorators.

    Grants take effect on every load, as [described above](#what-each-loader-does).
