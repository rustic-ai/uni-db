# Rhai Plugins

The Rhai loader runs [Rhai](https://rhai.rs) scripts as uni-db extensions. Rhai
is a sandboxed, pure-Rust scripting language embedded directly in the host
process, so a plugin is just script source — there is no build toolchain, no
WASM wrapper, and no separate runtime to install.

!!! note "Scope"
    The Rhai loader is loadable from both Rust (`Uni::load_rhai_plugin`) and
    Python (`Uni.load_rhai_plugin(script, grants=...)`, or its awaitable
    `AsyncUni` counterpart). It authors scalar / aggregate / procedure surfaces
    and graph algorithms in v1. See [Scope & limitations](#scope-limitations).

## Overview

Rhai fills the "dynamic *and* sandboxed" quadrant of the [loader
matrix](../concepts.md): you get quick custom scalars, aggregates, and
procedures written as plain script, without compiling a WASM component or
maintaining a C toolchain. The engine builds anywhere uni-db builds.

Choose Rhai when you want to:

- add a small custom scalar or aggregate without a WASM build step;
- ship logic as source the host can review and load at runtime;
- run untrusted or semi-trusted snippets under a sandbox, **with no host grants**.

!!! danger "For Rhai the grant alone is the access"

    A script cannot declare that it wants files or the network, so nothing shows that it
    uses them. With `grants=["ScalarFn", "Filesystem"]` a script can read and overwrite
    **every file** the process can: from Python and the CLI the grant is a bare name, and
    [a bare name is unlimited](../trust-and-capabilities.md#bare-names). Do not give
    `Filesystem`, `Network`, `Kms` or `Secret` to a script you have not read. To allow
    one directory or host, load it from Rust with an `AllowList`.

The sandbox is a property of the language: Rhai has **no built-in I/O**. Every
effectful operation comes from a host-registered function, and registering one
is opt-in. The loader registers a capability-gated host function (for example
`uni_fs_read`) on a plugin's engine **only when** the host granted the matching
capability. Host-function registration follows the host's grant set, not the
manifest: a Rhai manifest derives its declared capabilities from its entry
kinds alone (scalar, aggregate, procedure, algorithm), and that intersection
gates only which surfaces may register. A plugin without `Capability::Filesystem`
cannot call the filesystem host fn: the script loads, and the call fails with
`Function not found`. This *import-absence* posture makes Rhai the
untrusted-script counterpart to the trusted, in-process [PyO3 loader](pyo3.md).

This contrasts with [WASM components](wasm-components.md): Rhai trades the strong
process/memory isolation of WASM for zero build friction and a smaller surface,
relying on the language's lack of ambient I/O plus first-class engine resource
limits (time, operations, call depth, string/array/map sizes).

## Authoring

A Rhai plugin is a single script that exports a `uni_manifest()` function
describing what it provides, plus the implementation functions themselves. The
manifest is a Rhai object map; the loader calls `uni_manifest()` once at load
time to discover the declared entries.

The worked example in `examples/example-rhai-geo/geo.rhai` declares one scalar,
`haversine`, that computes the great-circle distance between two
latitude/longitude points in kilometres:

```rhai
fn uni_manifest() {
    #{
        id: "ai.dragonscale.geo",
        version: "0.3.1",
        determinism: "pure",
        scalar_fns: [
            #{ name: "haversine",
               args: ["float", "float", "float", "float"],
               returns: "float" },
        ],
    }
}

const R = 6371.0;  // Earth radius in km

fn haversine(lat1, lon1, lat2, lon2) {
    let rlat1 = lat1.to_radians();
    let rlat2 = lat2.to_radians();
    let dlat = (lat2 - lat1).to_radians();
    let dlon = (lon2 - lon1).to_radians();
    let a = (dlat / 2.0).sin() ** 2
          + rlat1.cos() * rlat2.cos() * (dlon / 2.0).sin() ** 2;
    global::R * 2.0 * a.sqrt().asin()
}
```

How the script declares its surface:

- **`id`** and **`version`** identify the plugin; `id` becomes the namespace of
  every registered name (the scalar above registers as
  `ai.dragonscale.geo.haversine`).
- **`determinism`** (for example `"pure"`) flags whether the function is
  repeatable, which the host carries onto the registered signature. It is
  `"pure"`, `"session"` or `"nondeterministic"`; anything else is refused.
- **`scalar_fns`** lists scalar entries. Each entry gives the function `name`
  (matching a `fn` in the script), the argument type names, and the `returns`
  type. The loader maps these type names to the registered Arrow signature.

A manifest key the loader does not know is refused, not ignored.

### Types

| Write | Also accepted | In Rhai |
| --- | --- | --- |
| `"float"` | `"float64"`, `"double"`, `"f64"` | `f64` |
| `"float32"` | `"f32"` | `f64` |
| `"int"` | `"int64"`, `"long"`, `"i64"` | `i64` |
| `"int32"` | `"i32"` | `i64` |
| `"string"` | `"utf8"`, `"str"` | string |
| `"bool"` | `"boolean"` | bool |
| `"null"` | `"void"`, `"()"` | `()` |

There are no dates, durations, lists or maps, and no type for "any value". Convert in
Cypher, `toString(n.born)` for example. The arguments of an algorithm may also be
`"value"` or `"list"`.

### Aggregates and procedures

An aggregate named `spread` is four functions, `spread_init`, `spread_accumulate`,
`spread_merge` and `spread_finalize`, and none called `spread`:

| Function | Returns |
| --- | --- |
| `${name}_init()` | the state of an empty group, any Rhai value |
| `${name}_accumulate(state, x, …)` | the state with one row added |
| `${name}_merge(a, b)` | one state for two parts of a group; it runs when a query works on a group in parts |
| `${name}_finalize(state)` | the result |

A procedure returns an array of maps, one for each row. `yields` lists its columns as
`"name:type"`; a bare type makes a column `col0`, `col1` and so on. `mode` is `"read"`
(the default), `"write"`, `"schema"` or `"dbms"`. A row that leaves a yield out returns
`NULL` for it; a row that leaves one out and carries a key no yield declares is an error,
since that is a misspelled yield.

```python
from uni_db import Uni

script = '''
fn uni_manifest() {
    #{
        id: "ai.example.stats",
        version: "0.1.0",
        determinism: "pure",
        aggregate_fns: [
            #{ name: "spread", args: ["float"], returns: "float" },
        ],
        procedures: [
            #{ name: "countdown", args: ["int"], yields: ["step:int", "label:string"] },
        ],
    }
}

// The difference between the largest and the smallest value of a group.
fn spread_init() { #{ low: (), high: () } }

fn spread_accumulate(state, x) {
    if state.low == () || x < state.low { state.low = x; }
    if state.high == () || x > state.high { state.high = x; }
    state
}

fn spread_merge(a, b) {
    if b.low == () { return a; }
    let merged = spread_accumulate(a, b.low);
    spread_accumulate(merged, b.high)
}

fn spread_finalize(state) {
    if state.low == () { () } else { state.high - state.low }
}

fn countdown(n) {
    let rows = [];
    for i in 0..n {
        rows.push(#{ step: n - i, label: "T-" + (n - i) });
    }
    rows
}
'''

db = Uni.temporary()
db.load_rhai_plugin(script)
session = db.session()

rows = session.query("UNWIND [3.0, 9.5, 4.0] AS v RETURN ai.example.stats.spread(v) AS spread")
assert rows[0]["spread"] == 6.5

rows = session.query("CALL ai.example.stats.countdown(3) YIELD step, label RETURN step, label")
assert [row["label"] for row in rows] == ["T-3", "T-2", "T-1"]
```

A function that is missing or misspelled is not found when the script is loaded: the first
call fails. So call every entry once in a test.

### Nulls

`null_handling` says what a null argument does, on any entry:

| Entry | `"propagate"` | `"user_handled"` | Default |
|---|---|---|---|
| scalar | the result is null; the function is not called | called with `()` | `"propagate"` |
| aggregate | the row is skipped | accumulated with `()` | `"propagate"` |
| procedure | the call yields no rows | called with `()` | `"user_handled"` |

An aggregate declared with `args: []` has its `${name}_accumulate(state)` called
once per row of the group, with the state alone.

### Host functions

What a script can call beside the language itself follows the grants of the load:

| Function | Grant | Returns |
| --- | --- | --- |
| `uni_fs_read(path)` | `Filesystem` | the text of the file |
| `uni_fs_write(path, data)` | `Filesystem` | nothing; replaces the file |
| `uni_http_get(url)` | `Network` | the body as text |
| `uni_http_post(url, body)` | `Network` | the body as text |
| `uni_kms_sign(key, data)` | `Kms` | the signature in hex |
| `uni_kms_verify(key, data, signature)` | `Kms` | true or false |
| `uni_secret_acquire(id)` | `Secret` | a handle of the secret |

Only the two file functions work in a script loaded from Python or the CLI. The others need
a service of the host: there they fail, `uni_http_get` with "no HTTP egress configured". A
Rust host calls `uni_plugin_rhai::host_fn_impls::register_default_host_fns(&mut loader)`
and gives the loader its services with `with_http`, `with_kms` and `with_secret_store`.

## Loading

A Rhai plugin is loaded directly from its script source. The loader reads the
manifest, registers each entry whose surface you granted, and returns a `LoadOutcome` reporting the resolved
plugin id, version, the names that were registered, and any capabilities the
script needs for its entries but the host did not grant. **Check
`denied_capabilities`**: those entries were skipped. The plugin is not saved in the
database; load it again each time the database is opened.

=== "Python"

    The sync `Uni.load_rhai_plugin(script, grants=None, limits=None)` method takes the Rhai
    script as a string and a list of capability grant names (defaulting to
    `ScalarFn` / `AggregateFn` / `Procedure` when omitted). It returns a dict
    with `plugin_id`, `version`, `scalars_registered`, `aggregates_registered`,
    `procedures_registered`, `algorithms_registered`, `denied_capabilities` and `limits`.
    Unknown, quota and internal grant names raise `ValueError`. The plugin is registered
    on the instance, so every session sees it. `AsyncUni` exposes an awaitable
    `load_rhai_plugin` with the same signature and return shape.

    <!-- doc-run: setup
    from pathlib import Path

    Path("geo.rhai").write_text('''
    fn uni_manifest() {
        #{ id: "ai.dragonscale.geo", version: "0.3.1",
           scalar_fns: [#{ name: "haversine", args: ["float", "float", "float", "float"],
                           returns: "float" }] }
    }
    fn haversine(lat1, lon1, lat2, lon2) { 0.0 }
    ''')
    -->

    ```python
    from uni_db import Uni

    db = Uni.open("graph.uni")
    with open("geo.rhai") as f:
        outcome = db.load_rhai_plugin(f.read(), grants=["ScalarFn"])

    print(outcome["plugin_id"], outcome["scalars_registered"])
    # then call ai.dragonscale.geo.haversine(...) from Cypher
    ```

=== "Rust"

    The host method `Uni::load_rhai_plugin` takes a constructed `RhaiLoader`, the
    script, and a `CapabilitySet`.

    ```rust
    use uni_db::Uni;
    use uni_plugin::{Capability, CapabilitySet, QName};
    use uni_plugin_rhai::RhaiLoader;

    const SCRIPT: &str = include_str!("../geo.rhai");

    let db = Uni::in_memory().build().await?;
    let loader = RhaiLoader::new();

    // `registrar_caps` is both the registration gate (it must include the
    // extension-surface caps the script declares) and the host-fn grant set.
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let outcome = db.load_rhai_plugin(&loader, SCRIPT, &caps)?;

    println!(
        "loaded `{}` v{} ({} scalar fn(s))",
        outcome.plugin_id.as_str(),
        outcome.version,
        outcome.scalars_registered.len(),
    );

    // The scalar is now resolvable by its qualified name.
    let qn = QName::new("ai.dragonscale.geo", "haversine");
    let entry = db.plugin_registry().scalar_fn(&qn).expect("registered");
    ```

On the Rust path, `registrar_caps` plays a dual role: it must contain the
extension-surface
capability for each declared entry (`Capability::ScalarFn`, `AggregateFn`, or
`Procedure`), and it is the grant set that decides which host functions get
registered on the engine. Entries whose surface the host does not grant are
skipped, and the missing capability is listed in
`LoadOutcome::denied_capabilities` rather than failing the load. A procedure of mode
`write`, `schema` or `dbms` without `ProcedureWrites`, `ProcedureSchema` or
`ProcedureDbms` does fail it.

Rhai-backed functions match the native implementation closely: the cross-loader
parity test confirms the `haversine` scalar agrees with the native computation
to **within 4 ULP** on the canonical inputs (Rhai uses its own math package, so
trig functions differ by at most a few ULP).

A load creates a registry entry under the manifest's plugin id: `Uni::plugins()` /
`Uni::plugin(id)` list it (Python: `db.plugins()`), and `Uni::remove_plugin` unloads it and
everything it registered (Python: `db.remove_plugin(plugin_id)`). Loading an id that is already
installed is refused (`PluginRefused`, reason `AlreadyInstalled`; Python `UniPluginError`). Guest
plugins export no `init` / `shutdown` hooks. A guest-loaded plugin cannot be reloaded with a
native object; remove it and load the new artifact.

## Operation budget and other limits

A script function may use 10,000,000 operations per call and a call may take 30
seconds. A function that goes over fails its statement with
`UniError::PluginLimitExceeded` (`UniPluginLimitError` in Python). The host raises
or lowers the budget of one plugin on its load:

=== "Python"

    ```python
    outcome = db.load_rhai_plugin(
        script,
        grants=["Algorithm", "GraphCompute", "HostQuery"],
        limits={"fuel_per_call": 200_000_000, "call_timeout": 60.0},
    )
    assert outcome["limits"]["fuel_per_call"] == 200_000_000
    ```

=== "Rust"

    ```rust
    let caps = CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::FuelPerCall(200_000_000),
        Capability::WallClockMillisPerCall(60_000),
    ]);
    db.load_rhai_plugin(&loader, script, &caps)?;
    ```

`AsyncUni.load_rhai_plugin` takes the same arguments. The grant `"FuelPerCall"`
without a number stands for the default budget. `plugin_limits` in the database
config is the ceiling of every load.

A script may lower its own limits, never raise them:

```rhai
fn uni_manifest() {
    #{
        id: "ai.example.ledger",
        version: "0.1.0",
        scalar_fns: [#{ name: "total", args: ["int"], returns: "int" }],
        limits: #{ call_timeout_ms: 500, fuel_per_call: 100000 },
    }
}
```

The keys are `call_timeout_ms`, `fuel_per_call`, `max_memory_bytes`,
`max_output_bytes`, `max_call_depth` and `max_concurrent_calls`. See
[Quotas](../trust-and-capabilities.md#quotas) for what each bounds.

## Scope & limitations

!!! note "Sandboxed, v1 surface"
    - **Loadable from Rust and Python.** Use `Uni::load_rhai_plugin` from Rust,
      or `Uni.load_rhai_plugin(script, grants=...)` from Python — `AsyncUni`
      exposes an awaitable counterpart.
    - **Scalar / aggregate / procedure / algorithm.** v1 lets a script author
      scalar functions, aggregate functions, procedures, and graph algorithms
      (see [Graph Algorithms](../graph-algorithms.md)). Other extension surfaces
      are not yet supported.
    - **Sandboxed posture.** Rhai has no ambient I/O; all effects flow through
      capability-gated host functions, and ungranted host fns are simply not
      registered on the engine. A granted one is unlimited unless a Rust host narrows
      it. This is the untrusted-script posture, distinct
      from the trusted, in-process PyO3 loader. See
      [Trust & capabilities](../trust-and-capabilities.md) for how grants are
      decided and enforced.

## See also

- [PyO3 loader](pyo3.md) — trusted, in-process Python source plugins.
- [WASM components](wasm-components.md) — Component Model plugins with strong
  isolation.
- [Authoring plugins](../authoring.md) — manifests, surfaces, and signatures.
- [Plugin reference](../reference.md) — API and type reference.
