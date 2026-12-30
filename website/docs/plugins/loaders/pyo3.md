# PyO3 Plugins

The PyO3 loader runs **trusted, in-process Python** functions as uni-db plugins:
scalars, aggregates, procedures and graph algorithms authored in Python and called from the query
engine at native-ish speed. It is the only loader that can run a *vectorized*
Python scalar — one call per RecordBatch over zero-copy PyArrow arrays — but it
is also the only loader with **no sandbox**: the callable is a live Python object
in the host interpreter.

## Overview

!!! warning "PyO3 plugins are TRUSTED — there is no sandbox"
    A PyO3 plugin is a Python callable living in the host's embedded interpreter.
    It runs at **full host process privilege**: it can open files, make network
    calls, and import any module the host can. Capabilities (`ScalarFn`,
    `AggregateFn`, `Procedure`) are *declared metadata* enforced at the registry
    gate — they gate *what kind of plugin gets registered*, not what the Python
    code may do once running. This is unlike the
    [WASM Component Model](wasm-components.md), Extism, and [Rhai](rhai.md)
    loaders, which execute guest code inside a structural sandbox. Only load
    Python you trust as much as your own host code. See
    [Trust & capabilities](../trust-and-capabilities.md).

The distinguishing capability of the PyO3 loader is **vectorized scalars**. With
`vectorized=True`, the host marshals each input column to a PyArrow array via the
[Arrow PyCapsule interface](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html)
(zero-copy), the Python function runs **once per batch**, and the result array is
marshaled back to Arrow. This avoids per-row Python call overhead and lets a
NumPy/PyArrow-style function reach multi-million-rows/sec throughput. Without the
flag (`vectorized=False`, the default), the function is called **once per row**
with native Python argument values — simpler to write, roughly an order of
magnitude slower.

Both modes serialize on the Python GIL: the host holds the GIL across the rows of
a batch, so a multi-partition DataFusion scan running a PyO3 UDF collapses to
single-core throughput. That GIL serialization is the dominant operational
concern for PyO3 UDFs.

Choose the PyO3 loader when you want **Python logic at native-ish speed and you
trust the code** — for example, internal analytics functions that depend on the
scientific-Python stack. Choose a sandboxed loader instead
([WASM Component Model](wasm-components.md), Extism, or [Rhai](rhai.md)) when the
plugin is third-party or untrusted and must be isolated from the host.

For parity, the PyO3 `haversine` scalar matches the native Rust implementation to
within **4 ULP** (both row-by-row and vectorized), the same tolerance Rhai meets;
Component Model and Extism agree byte-for-byte.

## Authoring

A PyO3 plugin is a Python module. Entries are declared with **decorator calls** at
module-execution time against a `db` global the loader injects into the module
namespace before running it: `db.set_plugin_id(...)`, `db.set_version(...)`, and
`@db.scalar_fn(...)` / `@db.aggregate_fn(...)` / `@db.procedure(...)`. Each
decorator records into a manifest builder, and the loader drains the builder into
the host registry once the module finishes executing. (This decorator surface is
the PyO3 analogue of Rhai's `uni_manifest()` function and the JSON `manifest`
export read by Extism / Component Model.)

The worked example is `examples/example-pyo3-geo/geo.py`, a great-circle distance
scalar:

<!-- doc-run: skip reason="a plugin module: the loader gives it `db`" -->

```python
import math

db.set_plugin_id("ai.dragonscale.geo")
db.set_version("0.3.1")

R = 6371.0  # Earth radius in km


@db.scalar_fn(
    "haversine",
    args=["float", "float", "float", "float"],
    returns="float",
    determinism="pure",
)
def haversine(lat1, lon1, lat2, lon2):
    """Great-circle distance in km using the asin-form haversine."""
    if lat1 is None or lon1 is None or lat2 is None or lon2 is None:
        return None
    rlat1 = math.radians(lat1)
    rlat2 = math.radians(lat2)
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = math.sin(dlat / 2.0) ** 2 + math.cos(rlat1) * math.cos(rlat2) * math.sin(dlon / 2.0) ** 2
    return R * 2.0 * math.asin(math.sqrt(a))
```

The decorator metadata is the manifest:

- `args` — argument type names, drawn from `"float"`, `"int"`, `"string"`,
  `"bool"`, `"date"`, `"localtime"`, `"time"`, `"localdatetime"`, `"datetime"` and
  `"duration"`.
- `returns` — the result type name in the same naming.
- `determinism` — `"pure"`, `"session"`, or `"nondeterministic"`; anything else is
  refused.
- `null_handling` — what a null argument does. With `"propagate"`, the default for
  functions and aggregates, a function's result is null and an aggregate skips the row,
  without a call. With `"user_handled"`, the default for procedures, the callable gets
  `None`. A procedure with `"propagate"` yields no rows for a null argument.
- `vectorized` — defaults to `False` (one call per row). Set `vectorized=True`
  to receive each argument as a **PyArrow array** and return a PyArrow array,
  running once per batch. It takes no dates, times or durations.

The function above is row-by-row: it takes scalar floats. To see `None` it declares
`null_handling="user_handled"`. A vectorized variant would instead accept and return
PyArrow arrays. Aggregates are declared with `@db.aggregate_fn(...)` and supply
`init` / `accumulate` / `merge` / `finalize` callables (an aggregate declared with
`args=[]` has `accumulate(state)` called once per row); procedures with
`@db.procedure(...)` return an iterable of dicts.
A dict that leaves a yield out returns `NULL` for it; one that leaves a yield out and
carries a key no yield declares is an error, since that is a misspelled yield. See
[Authoring](../authoring.md) for the cross-loader contract.

### Dates, times and durations

They arrive as the [types a query returns](../../reference/python-api.md#dates-times-and-durations):
a `datetime.date`, a `timedelta`, or a subclass that adds the nanoseconds.
A `"duration"` may have months, and is then a `uni_db.CalendarDuration`, which has no arithmetic with dates: how long a month is
depends on the date it is added to. Add it in Cypher (below). Nothing is
converted between types: a string where a `"date"` is declared, or a `datetime`
without a zone returned for a `"datetime"`, is a type error (that one is a
`"localdatetime"`).

<!-- doc-run: skip reason="a part of a plugin module" -->

```python
from datetime import timedelta

@db.scalar_fn("due", args=["datetime", "duration"], returns="datetime")
def due(at, by):
    if not isinstance(by, timedelta):  # it has months
        raise ValueError("due() takes a duration without months or years")
    return by + at   # in this order, nanoseconds are kept
```

For a duration that may have months, let the query do the arithmetic and hand over the
result: `my.plugin.remind(n.start + duration('P1M'))`.

The state of an aggregate may hold them too. A Rust host whose interpreter has no
`uni_db` package gets an error for a value that needs one of its types.

## Loading

!!! note "Where the Python load path lives — `Uni` or `Session`"
    PyO3 plugins load on the instance or on a session. `Uni.load_python_plugin(...)`
    / `AsyncUni.load_python_plugin(...)` register the plugin for every session
    of the database. `Session.load_python_plugin(...)` (sync) and
    `AsyncSession.load_python_plugin(...)` (async) — obtained via `db.session()`
    — plus the `@session.scalar_fn` / `aggregate_fn` / `procedure` decorator
    surface finalized with `session.finalize_plugin(...)`, register
    **session-scoped**. The Rust host API exposes the same loader on the
    instance via `Uni::load_python_plugin`.

    A session-scoped plugin is visible to everything that session runs:
    `query`, `run`, `query_with` (rows, cursor, `explain`, `profile`), its
    transactions (`session.tx()`, their statements, prepared statements and
    Locy programs), its prepared statements, its Locy programs and rule
    registrations. Each resolves a name in the session's registry first,
    then the instance's, so a session plugin shadows an instance plugin of
    the same name for that session. Other sessions do not see it.

### From Python

Load the module source on the database (instance-wide) or on a session
(session-scoped). `load_python_plugin(module_src, module_name, grants=None, limits=None)`
returns a dict with `plugin_id`, `version`, `scalars_registered`,
`aggregates_registered`, `procedures_registered`, `algorithms_registered`,
`denied_capabilities` and `limits`. An unknown or internal grant name raises `ValueError`.
Entries whose surface was not granted are skipped and named in `denied_capabilities`.

The plugin is not saved in the database: load it again each time the database is opened.

<!-- doc-run: setup
from pathlib import Path

Path("geo.py").write_text('''
db.set_plugin_id("ai.dragonscale.geo")

@db.scalar_fn("haversine", args=["float"] * 4, returns="float")
def haversine(lat1, lon1, lat2, lon2):
    return 0.0
''')
-->

```python
from uni_db import Uni

db = Uni.open("graph.uni")

with open("geo.py") as f:
    src = f.read()

# Instance-wide: visible to every session of `db`.
outcome = db.load_python_plugin(
    src,
    "ai.dragonscale.geo",   # module name / default plugin id
    grants=["ScalarFn"],
)
print(outcome["plugin_id"], outcome["scalars_registered"])

# Or session-scoped:
session = db.session()
outcome = session.load_python_plugin(src, "ai.dragonscale.geo", grants=["ScalarFn"])
```

The async forms are identical on `AsyncUni` and `AsyncSession`, awaited:
`outcome = await db.load_python_plugin(...)`.
Alternatively, build the plugin with decorators and finalize it:

```python
session = db.session()

@session.scalar_fn("haversine", args=["float"] * 4, returns="float")
def haversine(lat1, lon1, lat2, lon2):
    ...

outcome = session.finalize_plugin("ai.dragonscale.geo", grants=["ScalarFn"])
```

### From Rust

The Rust entry point is `Uni::load_python_plugin`. You construct a
`PythonPluginLoader` (giving it a default plugin id used when the module omits
`db.set_plugin_id(...)`), declare the capability set the registrar will admit,
and call `load_python_plugin` under the GIL. From
`examples/example-pyo3-geo/src/main.rs`:

```rust
use pyo3::Python;
use uni_db::Uni;
use uni_plugin::{Capability, CapabilitySet, QName};
use uni_plugin_pyo3::PythonPluginLoader;

const MODULE_SRC: &str = include_str!("../geo.py");

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    Python::initialize();

    let db = Uni::in_memory().build().await?;
    let loader = PythonPluginLoader::with_default_plugin_id("ai.dragonscale.geo");
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);

    // module_src = Python source, module_name = simulated `__name__`.
    let outcome = Python::attach(|py| {
        db.load_python_plugin(py, &loader, MODULE_SRC, "ai.dragonscale.geo", &caps)
    })?;
    println!(
        "loaded `{}` v{} ({} scalar fn(s))",
        outcome.plugin_id.as_str(),
        outcome.version,
        outcome.scalars_registered.len()
    );

    // Look the registered scalar up by qualified name and invoke it.
    let qn = QName::new("ai.dragonscale.geo", "haversine");
    let entry = db.plugin_registry().scalar_fn(&qn).expect("registered");
    // entry.function.invoke(&columnar_args, n_rows) -> ColumnarValue
    Ok(())
}
```

`load_python_plugin` executes `module_src` against a fresh module namespace, drains
the decorator-built manifest, and commits the scalar / aggregate / procedure
adapters onto the instance's `PluginRegistry` atomically. It returns a
`LoadOutcome` carrying the resolved `plugin_id`, `version`, and the lists of
registered scalar / aggregate / procedure / algorithm names. Requires the `pyo3-plugins`
feature on `uni-db` (and `pyo3` on `uni-plugin-pyo3`). A capability the registrar
was not given is skipped at registration and listed in `denied_capabilities`: without
`Capability::ScalarFn` the haversine scalar would not register. A procedure of mode
`write` without `ProcedureWrites` fails the load with `UniInvalidArgumentError`, as those
of mode `schema` and `dbms` do without their capability.

To run the worked example:

```bash
cd examples/example-pyo3-geo
cargo run --release
```

## Scope & limitations

!!! note "PyO3 loader scope"
    - **Trusted / not sandboxed.** Plugins run at host process privilege in the
      embedded interpreter; capabilities are gating metadata, not isolation. Do
      not load untrusted Python — use a sandboxed loader for that. See
      [Trust & capabilities](../trust-and-capabilities.md).
    - **Loadable from Python and Rust.** From Python, load on the instance
      (`Uni.load_python_plugin(...)` / `AsyncUni.load_python_plugin(...)`) or on a
      session (`Session.load_python_plugin(...)` /
      `AsyncSession.load_python_plugin(...)`, or the `@session.scalar_fn`
      decorators + `finalize_plugin(...)`). From Rust, the same loader is on the
      instance via `Uni::load_python_plugin`.
    - **Plugin kinds:** scalar, aggregate, procedure, and graph algorithm
      (`@db.algorithm(...)`; see [Graph Algorithms](../graph-algorithms.md)).
    - **Limits.** A call, or the module body, that runs longer than 30 seconds
      is interrupted with `KeyboardInterrupt` and fails its statement with
      `UniPluginLimitError`; cancelling the statement interrupts it too. Set
      another time with `limits={"call_timeout": 5.0}` on the load, and the bytes
      a call may return with `max_output_bytes`. Fuel, memory and call depth
      cannot be enforced for Python, so setting one fails the load. Code inside a
      C function stops only when it returns. See
      [Quotas](../trust-and-capabilities.md#quotas).
    - **GIL serialization.** Both vectorized and row-by-row modes hold the GIL
      across a batch, so concurrent partitions running a PyO3 UDF do not scale
      across cores. Sub-interpreter / free-threaded parallelism is deferred.
    - **Scope depends on the entry point.** The Python session methods register
      **session-scoped**; `Uni.load_python_plugin` / `AsyncUni.load_python_plugin`
      and the Rust `Uni::load_python_plugin` register on the instance registry:
      `Uni.plugins()` lists them and `Uni.remove_plugin(plugin_id)` unloads them
      (Rust: `Uni::plugins()`, `Uni::remove_plugin`). Loading an id that is
      already installed is refused (`UniPluginError`, reason
      `already_installed`). Rust code can load a Python plugin for one session
      with `Session::add_python_plugin`.

## See also

- [Rhai plugins](rhai.md) — sandboxed scripting loader (also ≤ 4 ULP parity).
- [WASM Component Model plugins](wasm-components.md) — sandboxed, byte-identical
  parity.
- [Authoring plugins](../authoring.md) — the cross-loader authoring contract.
- [Plugin reference](../reference.md) — capabilities, types, and registry API.
