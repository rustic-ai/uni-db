#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team
"""Source-pattern guard for Rust code (RFC 2026-12-19, section 5.3).

Each rule names a pattern that may appear only where an allowlist says, every
allowlist entry carrying its reason. The rules:

  failpoint-registry  every `fail_point!("name")` and `fail::eval("name", ..)`
                      in non-test code is listed in
                      crates/uni/tests/common/fault_model/failpoints.txt, and
                      every listed name is still in source. The fault model
                      draws its `ArmFailpoint` targets from that list, so an
                      unlisted seam is one no fault-model run ever arms.

  fresh-construction  a planner or executor built from scratch
                      (`QueryPlanner::new(`, `PlannerEnv::detached(`,
                      `Executor::root(`, `Executor::root_with_writer(`)
                      appears in non-test code only in the factory files of
                      CONSTRUCTION_ALLOWLIST, at most as often as listed.
                      Anywhere else it builds a planner or executor that
                      silently lacks the database's configuration (the
                      #362-#365 class K3: a subquery planner without the
                      plugin registry, PROFILE without parameters or
                      statistics, Locy without the L0 manager). Derive from
                      `PlannerEnv::planner()`, `QueryPlanner::child()` or
                      `Executor::child()` instead. The same holds for
                      `IndexManager::new(`: four built by hand did not know
                      that they served a fork and wrote primary's postings.
                      Ask `StorageManager::index_manager` or
                      `StorageManager::rebuild_index_manager`.
  exhaustive-match    every function listed in scripts/ci/exhaustive_fns.txt
                      still exists and carries
                      `#[deny(clippy::wildcard_enum_match_arm)]` among the
                      attributes directly above it. Clippy enforces the lint
                      only where the attribute is; deleting the attribute (or
                      renaming the function) would silently drop the guarantee
                      that a new `LogicalPlan` / `Clause` / `Expr` variant
                      fails to compile until these matches classify it
                      (RFC 2026-12-19, section 5.1, class K2).

  crdt-decode         a `Crdt` is decoded (`serde_json::from_*::<Crdt>`,
                      `rmp_serde::from_*::<Crdt>`, `Crdt::from_msgpack(`, or a
                      `let x: Crdt = serde_json::from_*` / `rmp_serde::from_*`)
                      in non-test code only inside `uni_crdt::decode`
                      (crates/uni-crdt/src/decode.rs). That function validates
                      every invariant and applies `CrdtDecodeMode`; any other
                      decode site checks syntax only (the #369 class K6b: 13
                      decode sites, 6 of which bypassed the documented entry
                      point, accepted a CRDT a client could craft to defeat
                      later removes).
  function-dispatch   what a function is called, takes and returns is in one
                      table (`FUNCTIONS` in uni-query-functions/src/
                      functions.rs). Outside of it, no `match` of the query
                      crates or of the declared plugins has arms for
                      DISPATCH_NAMES or more of the table's names, except
                      those of DISPATCH_ALLOWLIST. Five evaluators had such a
                      match, with other names, other aliases and other
                      answers in each. Not seen: a chain of `if name == ..`.
  silent-truth        in the same crates, no `.as_bool().unwrap_or(..)`,
                      `.unwrap_or_default()` or `== Some(true)`: a condition
                      that is no boolean is an error, never false. Read one
                      with `uni_common::semantics::truth`.
  constraint-key      which key a row has under a UNIQUE or NODE KEY
                      constraint is decided only in
                      crates/uni-store/src/runtime/constraints.rs:
                      `serialize_constraint_key(` and `.unique_properties(` in
                      other non-test code of uni-store, uni-bulk and the
                      executor need an entry in CONSTRAINT_KEY_ALLOWLIST. Five
                      validators built keys in three encodings, and dates,
                      lists and compacted edges could be duplicated.
  value-key           which values are equal, equivalent or in order is decided
                      only in crates/uni-common/src/semantics.rs. In other
                      non-test code of the crates that evaluate or store
                      values, a function named like a key or an equality of
                      values, `ScalarKey`, `RowConverter::new` or `.to_bits()`
                      needs a line in scripts/ci/value_key_sites.txt with its
                      exact count: a copy too many is a new one, and a copy too
                      few means the line is out of date. About thirty copies
                      gave different answers for 1 and 1.0, for one instant in
                      two zones, and for lists that hold null.
  expression-text     `Expr::to_string_repr` is text for people: `(a + b) * c`
                      and `a + b * c` have one, as do 1 and 1.0. In non-test
                      code each use needs a line in
                      scripts/ci/expression_text_sites.txt with its exact
                      count and where the text is shown. An expression is told
                      apart by `Expr::is_same` or `Expr::identity`, and its
                      column named by `Expr::column_name`: two aggregates of
                      one text were one column, and a sum was returned for
                      another.
  value-decode        a value is turned into an Arrow cell and back only in
                      crates/uni-common/src/arrow_value.rs. In other non-test
                      code, a `Value` made of an array's `.value(..)`, a
                      function named like such a conversion, or JSON bytes
                      appended to a column needs a line in
                      scripts/ci/value_decode_sites.txt with its exact count.
                      About twenty copies read a date as a map, a number they
                      did not know as null and a list of small integers as
                      bytes.
  temporal-arith      text becomes a date, a time or a datetime, and one moves
                      by a duration, only in uni_common::datetime. In other
                      non-test code: no `parse_from_rfc3339(` or
                      `parse_from_str(`; no `timestamp_nanos_opt()` or
                      `num_nanoseconds()` that ends in a default; and no
                      chrono duration made of anything but a literal, which
                      panics past its range. uni-btic reads interval literals
                      of its own. Five parsers took different forms, and an
                      epoch past the year 2262 became 1970 or a wrapped date.
  metered-operator    every `impl ExecutionPlan for T` in non-test code has a
                      `fn metrics(` inside its impl block, and its file
                      builds an `OperatorMeter::new(` (the shared
                      `uni_plugin::metered` wrapper that produces the
                      `MeteredStream`). An operator without metrics reads as
                      unmeasured in PROFILE (#363), and one that times itself
                      with a hand-held `BaselineMetrics` timer charges its
                      children's time to itself (class K5, RFC section 4.5).
                      Exceptions go in METERED_ALLOWLIST with a reason.

  plugin-scope        the plugin task-locals are installed and read only
                      through `uni_query::PluginContext` /
                      `resolve_plugin_in_scope`: a direct
                      `scoped_with_session_context(`, `scoped_with_locy_context(`,
                      `scoped_with_session_plugin_registry(`,
                      `maybe_scope_with_principal(`,
                      `current_session_plugin_registry(` or
                      `current_instance_plugin_registry(` in non-test code
                      appears only where PLUGIN_SCOPE_ALLOWLIST says. An entry
                      point that hand-rolled its scope installed the session
                      registry, the instance registry or the principal and
                      forgot another (a transaction saw no session plugins,
                      EXPLAIN planned with none, Locy compiled against the
                      instance registry), and a lookup that read the task-local
                      itself picked its own order (aggregates and window
                      functions resolved instance-first).
  statement-thread    no bare `std::thread::spawn` / `scope` / `Builder`,
                      `tokio::spawn`, `spawn_blocking`, `.spawn(` or `JoinSet`
                      in non-test code that runs statements (uni-query,
                      uni-query-functions, uni/src/api) outside
                      THREAD_ALLOWLIST. A statement's principal and session
                      plugins, its CRDT read mode and its room on the stack
                      are found through the running thread or task; a thread
                      started without them judged a call as the anonymous
                      principal's, and refused a CRDT the database is
                      configured to read. Start it with
                      `StatementScope::on_thread`.
  statement-runner    an executor of the database's (`.statement_executor(`)
                      is taken in non-test code only where
                      RUNNER_ALLOWLIST says: the statement runner
                      (crates/uni/src/api/statement.rs), the strata of a Locy
                      program and background work. Eight functions each ran a
                      statement their own way, and each lost another part of
                      it: the transaction's snapshot, the program's limits, the
                      warnings, the timings. Describe the statement as a
                      `StatementRun` and call a terminal of the runner.
  text-classifier     no `fn <name>_from_message(` in non-test code: a typed
                      error is never re-parsed from its text. A layer that
                      adds context keeps the error as the source of what it
                      returns (`uni_common::carry`, `FnError::with_cause`,
                      `LocyError::Engine`), and the API reads the variant
                      from the source chain (`UniError::recover`). Twelve
                      such classifiers recovered only the variants whose
                      display carried a parseable tag; every other variant
                      (`AuthorizationDenied` among them) reached the caller
                      as `Query` (w13).

  discarded-field     no `let _ = &value.field;` in non-test code outside
                      DISCARD_ALLOWLIST: it reads nothing, and hides from the
                      compiler and from consumed-inputs that nothing does. The
                      property list of a trigger subscription was ignored
                      behind one. Use the field, refuse it or remove it.

  query-text          statement and filter text is not built from values.
                      In non-test code: (a) no `.replace(..)` of a backtick or
                      a single quote outside `uni_common::cypher_text` and the
                      storage filter renderer (a second copy of an escaping
                      rule is how one got it wrong); (b) `FilterExpr::Raw(..)`,
                      a storage filter nothing checks, only as often as
                      RAW_FILTER_ALLOWLIST says; (c) a `format!` / `write!`
                      whose text is a statement with a placeholder in it only
                      as often as STATEMENT_TEXT_ALLOWLIST says, with what
                      makes each placeholder safe; (d) in the OGM, no
                      `re.compile(r"^..$")`: `$` also matches before a trailing
                      newline, so a name check uses `fullmatch`. The mirror of
                      declared plugins escaped a body for one kind of quote and
                      wrapped it in another, so a declared body ran as Cypher.
                      Not seen: text put together from parts in variables.
  swallowed-lookup    a fallible lookup is never turned into "nothing there".
                      In non-test code, the result of an `.await` is not
                      discarded: no `.await.unwrap_or(..)`,
                      `.unwrap_or_default()`, `.unwrap_or_else(|_| ..)` (unless
                      it yields an `Err` or panics), `.ok()`, `.is_ok()`,
                      `.is_err()`, `.map_or(..)`; no `if let Ok(..) = ...await`
                      or `let Ok(..) = ...await else`; no `let _ = ...await;`.
                      Nor does an `Err(_) =>` arm (or one that only logs) yield
                      false, true, None, 0, NULL, an empty collection or
                      `continue`, nor `if let Ok(..)` skip a failed
                      `cypher_value_codec::decode`, nor an `if let Err(e)` do
                      nothing but log the failure of an awaited `load_*`,
                      `read_*`, `warm_*` or `rebuild_*`. A transient
                      `table_exists(..)` failure read as `false` made adjacency
                      compaction replace a type's stored edges with the pending
                      deltas alone. Propagate the error (match a genuine
                      absence by variant: `store_utils::is_not_found`,
                      `is_dataset_not_found`); a site where the failure is
                      harmless, or is not a lookup at all, goes in
                      SWALLOW_ALLOWLIST by file and function with its reason.
                      Not seen: any other error that is only logged by
                      `if let Err(e) = ..` (a failed cleanup, mostly), and a
                      `Result` first stored in a variable.
  open-path-panic     no `.expect(`, `.unwrap()`, `panic!`, `unreachable!`,
                      `todo!` or `unimplemented!` in the files an open runs
                      through (OPEN_PATH_FILES), a poisoned lock aside. What an
                      open reads was written by another process, maybe another
                      release, and may be damaged: it must fail with an error
                      that names the file (`store_utils::parse_stored`). The
                      stored declarations were read below an `expect` that spoke
                      of the built-in functions, so a cut file was a panic at
                      every open. A site that no stored data reaches is in
                      OPEN_PATH_ALLOWLIST by file and function with its reason.
  silent-default      a trait of SILENT_DEFAULT_TRAITS (the storage backend, its
                      branching half, Locy's fact source) has no default body
                      that succeeds quietly: a default refuses (`bail!`,
                      `Err(`) or is listed in SILENT_DEFAULT_ALLOWLIST. A
                      backend wrapper that forgot such a method compiled, and
                      ran without the write fence, the table lock or the read
                      cut.

  consumed-inputs     every input is consumed by name or refused. Driven by
                      scripts/ci/consumed_inputs.txt, one entry per line:
                      `destructure FILE FN STRUCT`: FN destructures STRUCT
                      with a struct pattern that names every field (no `..`,
                      no `field: _` / `field: _x`), so a new field fails to
                      compile and an unread one is an `unused_variables`
                      error under `clippy -D warnings`; `ignore FILE FN
                      STRUCT.FIELD` permits one `_` binding with its reason.
                      `pending FILE FN STRUCT`: a site that cannot be made
                      exhaustive until the named issue is resolved; the
                      function must still exist, and a pending site whose
                      patterns already name every field is refused (make it
                      a `destructure` entry). `options FILE FN`: FN builds
                      a `uni_common::options::OptionMap`, calls `.finish()`,
                      has no `return Ok(` before the first `.finish()`, and
                      reads no key with a raw `.get("..")` /
                      `.contains_key("..")` / `.remove("..")` (a static
                      approximation of "finish() runs on every path that
                      accepts the input": it reads text order, not control
                      flow). `live FILE STRUCT`: every `pub` field of a wide
                      shared struct is read somewhere in non-test code under
                      crates/, not counting its definition, mechanical trait
                      impls (Debug, Clone, Default, PartialEq, serde) and the
                      struct's own methods that nothing calls; bindings/ is
                      not counted, since a Python getter echoes a value
                      without using it. `#[deprecated]` fields are exempt.
                      `dead STRUCT.FIELD`: a field known dead, with the
                      issue that removes or wires it; the entry must be
                      removed once the field is read. A field name shared
                      with an unrelated struct can hide a dead field (the
                      check matches `.field`, not types).

  binding-lock        a blocking `Mutex<..>` field (std or parking_lot, not
                      tokio) in bindings/uni-db/src appears only in shared.rs
                      and at the fields of BINDING_LOCK_ALLOWLIST. A guard
                      held while the interpreter lock is released and taken
                      back deadlocks the interpreter (two threads on one
                      writer or appender froze it at 16 sites); `Shared<T>`
                      hands out no guard, so it cannot be.

  binding-future      no `tokio::future_into_py(` of pyo3_async_runtimes in
                      bindings/uni-db/src: `crate::completion::future_into_py`
                      counts the threads inside Python, and the exit waits for
                      them. One it did not wait for crashed the process.

  pyclass-borrow      in bindings/uni-db/src, no `.borrow(..)` / `.borrow_mut(..)`
                      of a Python object, and no method with `&mut self` or
                      `mut slf` that releases the interpreter lock, except the
                      three of EXCLUSIVE_DETACH_ALLOWLIST. The borrow flag of a
                      Python class is no lock: a second thread is refused, or
                      panics with an exception that `except Exception` does not
                      catch. `Session.cancel()` could not stop a query, and
                      leaving a transaction's block did not roll it back.

  cancel-lock         in bindings/uni-db/src/async_api.rs, `cancel`,
                      `cancellation_token` and `__aexit__` of AsyncSession and
                      AsyncTransaction await no lock before they have
                      cancelled: the statement to cancel holds that lock until
                      it ends (`AsyncSession.cancel()` returned once the query
                      it should have stopped had finished).

  notify-order        in a file that calls `notify_waiters(`, every
                      `.notified()` is followed by `.enable()` within
                      NOTIFY_ENABLE_LINES lines. `notify_waiters` wakes only
                      registered waiters, so a condition checked before
                      `enable` can change unseen, and the wait then lasts
                      until its timeout. A waiter in another file than its
                      `notify_waiters` is not seen by this rule.

  name-lookup         a label or relationship type is looked up only by
                      `Schema::resolve_label`, `resolve_edge_type` and the
                      functions built on them (crates/uni-common/src/core/
                      schema.rs): no `schema.labels.get(..)`, no
                      `schema.edge_types.contains_key(..)`, and no comparison
                      of a label or type that ignores case. Case matters in
                      these names; 16 lookups ignored it and about 90 did not,
                      so one name meant different things by route, and a policy
                      asked about `secret` guarded a read of `Secret`.

  free-variables      `Expr::free_variables` does not list what a subquery or a
                      pattern comprehension reads, and says so in `complete`.
                      In non-test code, except where it is defined and in
                      `uni_cypher::visit`, a function that calls it looks at
                      `complete` too. Without that a filter was moved below the
                      step that binds what it reads. Ask `visit::reads_of`,
                      `may_read`, `reads_only` or `unbound_name`.

  write-target        in the executor of the write clauses (executor/write.rs)
                      an `if let` that takes a target or a map apart
                      (`Expr::Property(..)`, `Value::Map(..)`) has an `else`.
                      `SET n.a.b = 1` and `CREATE (a)-[:R $p]->(b)` with a `$p`
                      that is no map reported success and wrote nothing. Take
                      them with `property_target` and `pattern_properties`.

  file-name           a path in a store or a file system is built from anything
                      but a constant (`Path::from(..)`, `Path::parse(..)`,
                      `PathBuf::from(..)`, `PathPart`, `.join(..)`, `uri_path(..)`,
                      `with_file_name(..)`, a `format!` that ends in the
                      extension of a file) only in the functions of
                      FILE_NAME_ALLOWLIST, each with what makes its parts safe.
                      A name of the user (a label, a property, a fork) needs
                      `backend/table_names.rs`: `StoredNames` for tables and
                      indexes, `record_file` for the rest. The marker of a
                      label's backfill took the whole label in hex, so a label
                      of 128 bytes could not be declared. `Path::from` also
                      percent-encodes, so it finds nothing of a stored path
                      with an `\u00e9` or a `|`: such a path takes `Path::parse`.
                      Nor does a table get a name made from another table's
                      (`format!("{table}_copy")`): labels may have any name, so
                      it is the name of another label's table. The table of
                      label `X_staging` was dropped as an old copy of `X`'s.

  ogm-state           in bindings/uni-pydantic/src, what a session knows of an
                      entity (unsaved, pending, clean, changed, to be deleted)
                      is written only in _core.py and base.py: no assignment to
                      or mutation of `_identity_map`, `_pending_*`, `_changed`,
                      `_created_nodes`, `_dirty`, `_writing`, `_waits_in` or
                      `_vid`, and no call of the entity's own state methods
                      elsewhere. Each session method kept its own part of that
                      state, so 38 of 62 combinations of state and operation
                      stored an entity twice, lost a change or kept a wrong
                      state.
  name-split          `QName::parse(` and `.rsplit_once('.')` only at the
                      sites of NAME_SPLIT_ALLOWLIST. A dotted name given as
                      text does not say which dot ends its namespace, and the
                      registrations differ in it: a lookup that split
                      `uni.system.ttl_sweep` at the last dot never found the
                      job registered as `uni` + `system.ttl_sweep`, and a drop
                      left `acme.geo.dbl` callable. Compare whole names with
                      `QName::same_name`, or try `QName::candidate_splits`.

  user-wait           `Instant::now() + ..` only with a constant, a
                      `Duration::from_*` or `uni_common::deadline::bounded_wait`,
                      and a timer (`tokio::time::interval(`) only at the sites of
                      USER_WAIT_ALLOWLIST, each with what bounds its interval.
                      Both panic on a duration the clock cannot hold, a timer on
                      zero too, and `Duration::MAX` is how a caller says "no
                      limit". In a background task the panic is seen by nobody:
                      the database went on without its flushes.

  answer-bound        every integer constant of crates/uni-algo/src and
                      crates/uni-query/src with MAX, LIMIT, CAP or BOUND in its
                      name has a line in scripts/ci/answer_bounds.txt that says
                      what reaching it does: `error`, `warning`, or `plan only`
                      when it never changes the answer. A thousand circuits, a
                      thousand vector candidates and 20 abduced changes were
                      cut without a word.

  raw-seconds         no `from_secs_f64(` / `from_secs_f32(` in
                      bindings/uni-db/src, and `try_from_secs_f64(` only in
                      convert.rs (`duration_from_seconds`). The plain
                      constructor panics on a negative, NaN, infinite or huge
                      value, and a panic reaches Python as an exception that
                      `except Exception` does not catch (40 sites).

  gated-test          a `#[test]` / `#[tokio::test]` compiled only with
                      `feature = "failpoints"` (its own attribute, an
                      enclosing `mod`, the file's `#![cfg]`, or the gate on
                      its `mod` line) has a path that ci.yml's failpoints job
                      selects, in a package the job builds. The filter is read
                      from ci.yml, and the runbook's copy must equal it. An
                      ignored test may be selected by nightly.yml's failpoints
                      command instead. A gated test outside the filter is
                      compiled by one job and run by none (48 were).

For failpoint-registry, the Rust test
`fault_model::registry::failpoint_registry_is_complete` checks the same thing
from inside the test binary; this guard runs without a build,
in ci.yml's static-guards job. Both skip `tests/`, `benches/`, `examples/`,
`fuzz/` and `target/` directories, the rest of a file after its first
`#[cfg(test)] mod`, and a match that follows `//` on its line.

    python3 scripts/ci/check_source_patterns.py
    python3 scripts/ci/check_source_patterns.py --root DIR --registry FILE \
        --exhaustive FILE --consumed FILE

`--root`, `--registry`, `--exhaustive` and `--consumed` exist for the negative control
(scripts/ci/test_source_patterns.py), which points the guard at a fixture
tree that must trip every rule.

Exit status: 0 when every rule holds, 1 otherwise.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
REGISTRY = Path("crates/uni/tests/common/fault_model/failpoints.txt")
EXHAUSTIVE = Path("scripts/ci/exhaustive_fns.txt")
DENY_WILDCARD = "#[deny(clippy::wildcard_enum_match_arm)]"
SCAN_ROOTS = ("crates", "bindings")
SKIP_DIRS = {"tests", "benches", "examples", "fuzz", "target"}

# `fail_point!("name"[, closure])`, and a direct `fail::eval("name", closure)`,
# which always has a closure. Knowing only the macro left every `fail::eval`
# seam out of the registry, so the fault model never armed it.
FAIL_POINT = re.compile(r'(?:fail_point!|fail::eval)\s*\(\s*"([^"]*)"\s*(,)?')
TEST_MOD = re.compile(r"#\[cfg\(test\)\]\s*(?:pub(?:\(crate\))?\s+)?mod\s")

# Constructors that build a planner, an executor or an index manager without
# inheriting anything.
CONSTRUCTION = re.compile(
    r"\b(QueryPlanner::new|PlannerEnv::detached|Executor::root_with_writer"
    r"|Executor::root|IndexManager::new)\s*\("
)

# (path, constructor) -> (allowed occurrences, reason). Every other non-test
# occurrence of a CONSTRUCTION pattern is a violation, and so is an allowlisted
# file holding more occurrences than listed.
CONSTRUCTION_ALLOWLIST: dict[tuple[str, str], tuple[int, str]] = {
    ("crates/uni-query/src/query/planner.rs", "QueryPlanner::new"): (
        1,
        "PlannerEnv::planner, the one root-planner constructor (QueryPlanner::new is private)",
    ),
    ("crates/uni/src/api/mod.rs", "Executor::root"): (
        1,
        "build_executor_template: the database handle's one root executor; every statement "
        "executor is a copy of it (UniInner::statement_executor)",
    ),
    ("crates/uni-query/src/query/executor/procedure_host.rs", "Executor::root"): (
        1,
        "execute_inner_query on a host built from components with no parent executor "
        "(QueryProcedureHost::from_components in low-level tests); every database path "
        "sets one with with_parent_executor",
    ),
    ("crates/uni-store/src/storage/manager.rs", "IndexManager::new"): (
        1,
        "StorageManager::index_manager, which the rebuild's manager derives from",
    ),
}


# Every spelling of "decode a `Crdt`" that bypasses `uni_crdt::decode`.
CRDT_DECODE = re.compile(
    r"(serde_json::from_(?:value|str|slice|reader)::<\s*(?:uni_crdt::|crate::)?Crdt\s*>"
    r"|rmp_serde::from_(?:slice|read)::<\s*(?:uni_crdt::|crate::)?Crdt\s*>"
    r"|\bCrdt::from_msgpack\s*\("
    r"|:\s*(?:uni_crdt::|crate::)?Crdt\s*=\s*(?:serde_json|rmp_serde)::from_)"
)

# path -> reason. Every other non-test CRDT_DECODE match is a violation.
CRDT_DECODE_ALLOWLIST: dict[str, str] = {
    "crates/uni-crdt/src/decode.rs": "uni_crdt::decode, the one validating CRDT decoder",
}

# Escaping a quote or a backtick by hand.
QUOTING = re.compile(r"""(\.replace\s*\(\s*(?:'`'|"`"|'\\''|"'"))""")
QUOTING_FILES = {
    # Cypher text.
    "crates/uni-common/src/cypher_text.rs",
    # Lance SQL literals: `FilterExpr::to_sql`.
    "crates/uni-store/src/backend/types.rs",
}

RAW_FILTER = re.compile(r"(\bFilterExpr::Raw)\s*\(")

# path -> (allowed occurrences, reason).
RAW_FILTER_ALLOWLIST: dict[str, tuple[int, str]] = {
    "crates/uni-store/src/backend/filter_text.rs": (
        1,
        "FilterExpr::from_text, which parses a caller's text first",
    ),
    "crates/uni-store/src/backend/types.rs": (1, "to_sql: a match arm"),
    "crates/uni-store/src/backend/eval.rs": (1, "the refusal of an unparsed filter: a match arm"),
    "crates/uni-store/src/runtime/columnar_scan.rs": (
        2,
        "the planner's pushdown, rendered from a FilterExpr by to_sql",
    ),
    "crates/uni-query/src/query/df_graph/scan.rs": (
        1,
        "the planner's pushdown, rendered from a FilterExpr by to_sql",
    ),
}

FORMATTED = re.compile(
    r"(?:format!|write!|writeln!)\s*\((?:[^\"();]*,)?\s*(?:r#*)?\"((?:[^\"\\]|\\.)*)\"", re.S
)
STATEMENT = re.compile(
    r"\b(?:MATCH|MERGE|CREATE)\s+[({]|\bUNWIND\s+[${]|^\s*CALL\s+uni\.|^\{\w+\} RETURN\b"
)
PLACEHOLDER = re.compile(r"(?<!\{)\{\w*(?::[^{}]*)?\}")

# path -> (allowed occurrences, what makes the placeholders safe).
STATEMENT_TEXT_ALLOWLIST: dict[str, tuple[int, str]] = {
    "crates/uni/src/api/fork_admin.rs": (1, "a label through quote_identifier"),
    "crates/uni/src/api/schema.rs": (2, "a label or type through quote_identifier"),
    "crates/uni/src/api/transaction.rs": (
        2,
        "write_system_record: the label is a `&'static str` of the engine's",
    ),
    "crates/uni-query/src/procedures_plugin/schema.rs": (1, "a label through quote_identifier"),
    "crates/uni-query/src/query/df_graph/locy_abduce.rs": (
        1,
        "names through quote_identifier, and a limit that is a number",
    ),
    "crates/uni-query/src/query/executor/copy.rs": (2, "a name through quote_identifier"),
    "crates/uni-query/src/query/executor/write.rs": (5, "names through quote_identifier"),
    "crates/uni-plugin-builtin/src/procedures/periodic.rs": (
        4,
        "periodic.iterate: column names, labels and types through quote_identifier, "
        "aliases made of integer indexes, ids bound in $_batch_rows; the action is a "
        "statement the caller wrote, run as the caller",
    ),
    "crates/uni-fork/src/diff.rs": (
        99,
        "labels and types through quote_identifier, ids that are integers, and a "
        "caller's predicate parsed as one expression (`predicate`)",
    ),
    "crates/uni-query/src/query/df_graph/locy_ast_builder.rs": (1, "an error message"),
    "crates/uni-locy-oracle/src/generator.rs": (2, "test oracle: programs it generates"),
    "crates/uni-locy-oracle/src/surface.rs": (1, "test oracle: programs it generates"),
    "crates/uni-locy-tck/src/steps/then_evaluate.rs": (9, "test harness: names of a feature file"),
}

OGM_SOURCES = "bindings/uni-pydantic/src"
DOLLAR_ANCHOR = re.compile(r"re\.(?:compile|match|search)\(\s*r?[\"'][^\"'\n]*\$[\"']")

OGM_STATE_HOME = ("_core.py", "base.py")
OGM_STATE_FIELD = (
    r"\._(?:identity_map|pending_\w+|changed|created_nodes|dirty|writing|waits_in|vid)"
)
# `= $` is a parameter in Cypher text.
OGM_STATE = re.compile(
    rf"({OGM_STATE_FIELD})(?:\[[^\]\n]*\])?(?::[^=\n]*)?\s*(?:[-+|&]|)=(?!=|\s*\$)"
    rf"|\bdel\s+[\w.]+({OGM_STATE_FIELD})\b"
    rf"|({OGM_STATE_FIELD})\.(?:append|extend|insert|remove|clear|pop|popitem|add|discard"
    r"|update|setdefault)\("
    r"|(\._(?:mark_clean|attach_session|detach_session|begin_write|end_write))\("
)

# Building a constraint key, or taking a constraint apart to build one.
CONSTRAINT_KEY = re.compile(r"(serialize_constraint_key|\.unique_properties)\s*\(")
CONSTRAINT_KEY_ROOTS = (
    "crates/uni-store/",
    "crates/uni-bulk/",
    "crates/uni-query/src/query/executor/",
)

# (path, spelling) -> (allowed occurrences, reason).
CONSTRAINT_KEY_ALLOWLIST: dict[tuple[str, str], tuple[int, str]] = {
    ("crates/uni-store/src/runtime/constraints.rs", "serialize_constraint_key"): (
        2,
        "the one key builder: its definition and `key_over`",
    ),
    ("crates/uni-store/src/runtime/constraints.rs", ".unique_properties"): (
        99,
        "the one place that reads a constraint's key members",
    ),
    ("crates/uni-query/src/query/executor/write.rs", "serialize_constraint_key"): (
        1,
        "the implicit MERGE guard: a key of the MERGE pattern, not of a constraint",
    ),
    ("crates/uni-query/src/query/executor/write.rs", ".unique_properties"): (
        1,
        "check_constraint_holds: whether the rule has keys, which `key_of` then builds",
    ),
}

# Direct installation or reading of the plugin task-locals.
PLUGIN_SCOPE = re.compile(
    r"\b(scoped_with_session_context|scoped_with_locy_context"
    r"|scoped_with_session_plugin_registry|maybe_scope_with_principal"
    r"|current_session_plugin_registry|current_instance_plugin_registry)\s*\("
)

# Files that define the plugin context; every match in them is allowed.
PLUGIN_SCOPE_FILES: dict[str, str] = {
    "crates/uni-query/src/query/df_udfs_plugin.rs": "defines the task-locals and PluginContext",
    "crates/uni-plugin/src/host/principal.rs": "defines the principal task-local",
}

# (path, function) -> (max count, reason).
PLUGIN_SCOPE_ALLOWLIST: dict[tuple[str, str], tuple[int, str]] = {
    ("crates/uni-query/src/query/df_graph/locy_fold.rs", "current_session_plugin_registry"): (
        3,
        "the task-local wrappers of the explicit `*_in` Locy aggregate lookups",
    ),
    ("crates/uni-query/src/query/executor/read.rs", "current_session_plugin_registry"): (
        1,
        "registers the session registry's scalars as DataFusion UDFs (session last, so it wins)",
    ),
    ("crates/uni-query/src/query/executor/function_names.rs", "current_session_plugin_registry"): (
        1,
        "registers the session registry's scalars on the session that confirms an unknown "
        "function name before a row-evaluated statement runs, as read.rs does for execution",
    ),
    ("crates/uni-query/src/query/df_planner.rs", "current_session_plugin_registry"): (
        1,
        "physical optimizer rules apply from both registries (a union, not a lookup)",
    ),
}

# `impl ExecutionPlan for Name` (generic parameters allowed).
EXEC_IMPL = re.compile(r"\bimpl(?:<[^>]*>)?\s+ExecutionPlan\s+for\s+([A-Za-z_][A-Za-z0-9_]*)")
METER_CTOR = "OperatorMeter::new("

# (path, type) -> reason. An `ExecutionPlan` listed here may skip the meter.
METERED_ALLOWLIST: dict[tuple[str, str], str] = {}


BINDING_SRC = "bindings/uni-db/src"
# A field or binding whose type holds a blocking mutex: `name: Arc<std::sync::Mutex<`.
BINDING_LOCK = re.compile(
    r"\b(\w+)\s*:\s*(?!:)[^,;={}()]*?(?<!tokio::sync::)\b(?:Fair|Reentrant)?Mutex\s*<"
)
# An async call whose threads the exit of the interpreter does not wait for.
BINDING_FUTURE = re.compile(r"\btokio::(?:local_)?future_into_py(?:_with_locals)?\b")
# file -> reason; every field in it is allowed.
BINDING_LOCK_FILES: dict[str, str] = {
    f"{BINDING_SRC}/shared.rs": "Shared<T>, the wrapper itself",
    f"{BINDING_SRC}/completion.rs": "guards a count, and is never held while Python is waited for",
}
# (path, field) -> reason.
BINDING_LOCK_ALLOWLIST: dict[tuple[str, str], str] = {
    (f"{BINDING_SRC}/sync_api.rs", "live"): (
        "Transaction only looks at the slot or takes it, with the interpreter lock held"
    ),
    (f"{BINDING_SRC}/types.rs", "lazy"): (
        "PyLocyResult copies or takes the handle without releasing the interpreter lock"
    ),
}

PY_BORROW = re.compile(r"\.borrow(?:_mut)?\(")
EXCLUSIVE_FN = re.compile(r"\bfn\s+(\w+)\s*(?:<[^>]*>)?\(\s*(?:&(?:'\w+\s+)?mut\s+self\b|mut\s+slf\s*:)")
DETACH = re.compile(r"\.detach\(")
# (path, method) -> reason.
EXCLUSIVE_DETACH_ALLOWLIST: dict[tuple[str, str], str] = {
    (f"{BINDING_SRC}/builders.rs", name): (
        "the engine re-pins a session through `&mut`; refused while a statement runs, since "
        "waiting would deadlock a function that calls back into its session"
    )
    for name in ("pin_to_version", "pin_to_timestamp", "refresh")
}

CANCEL_FILE = f"{BINDING_SRC}/async_api.rs"
CANCEL_TYPES = ("AsyncSession", "AsyncTransaction")
CANCEL_FNS = ("cancel", "cancellation_token", "__aexit__")
LOCK_AWAIT = re.compile(r"\.(?:lock|read|write|lock_owned)\(\)\s*\.await")
CANCEL_CALL = re.compile(r"\.cancel\(\)")

NOTIFIED = re.compile(r"(\.notified\(\))")
NOTIFY_ENABLE_LINES = 6

TEMPORAL_ARITH = re.compile(
    r"\b(parse_from_(?:rfc3339|str)(?=\s*\()"
    r"|(?:timestamp_nanos_opt|num_nanoseconds)\(\)\s*\.unwrap_or(?:_default|_else)?(?=\s*\()"
    r"|(?:Duration|TimeDelta)::(?:weeks|days|hours|minutes|seconds)(?=\s*\(\s*[^\s\d]))"
)
TEMPORAL_HOME = ("crates/uni-common/src/datetime.rs", "crates/uni-common/src/datetime/", "crates/uni-btic/")
# (path, spelling) -> (count, reason).
TEMPORAL_ALLOWLIST: dict[tuple[str, str], tuple[int, str]] = {
    ("crates/uni-common/src/value.rs", "TimeDelta::seconds"): (
        1,
        "an `i32` offset added to an instant of 64-bit nanoseconds, far inside chrono's range",
    ),
}

RAW_SECONDS = re.compile(r"\b((?:try_)?from_secs_f(?:32|64))\s*\(")
RAW_SECONDS_FILE = f"{BINDING_SRC}/convert.rs"


# A string or a constant as the only argument, up to the closing parenthesis.
CONSTANT_ARG = r'(?:"(?:[^"\\]|\\.)*"|(?:\w+::)*[A-Z][A-Z0-9_]*)\s*\)'
FILE_NAME = re.compile(
    r"(\b\w*Path(?:Buf|Part)?::(?:from|parse|from_iter|from_url_path|from_absolute_path)"
    rf"(?=\s*\(\s*(?!{CONSTANT_ARG}))"
    r"|\bwith_file_name(?=\s*\()|\buri_path(?=\s*\()"
    r"|\bfs::\w+(?=\s*\(\s*&?format!)"
    r'|\bformat!(?=\s*\(\s*"[^"]*\{[^"]*(?:\.(?:lance|json|tmp|wal|parquet)"|/tree/)))'
)
# A part joined to a path. Lists of text are joined too, so only in a file that
# handles paths, and not by a separator in quotes.
JOINED_PATH = re.compile(rf"(\.(?:join|child))(?=\s*\(\s*(?!\)|'|{CONSTANT_ARG}))")
HANDLES_PATHS = re.compile(r"\bobject_store\b|\bPathBuf\b|\bstd::(?:fs|path)\b|\btokio::fs\b")
FILE_NAME_SKIP = ("crates/uni-tck/", "crates/uni-locy-tck/")
# The name of a table with something after it, in the crates that name tables.
DERIVED_TABLE = re.compile(
    r"\b(format!)(?=\s*\(\s*\"(?:"
    r"\{(?:\w*table\w*|name)\}_[a-z]"
    r"|\{\}_[a-z][^\"]*\"\s*,\s*&?(?:self\.)?(?:\w*table\w*(?:\([^)]*\))?|name)\s*\)))"
)
TABLE_NAME_CRATES = ("crates/uni-store/", "crates/uni-bulk/", "crates/uni-fork/")
TABLE_NAMES_FILE = "crates/uni-store/src/backend/table_names.rs"

ID = "the id of a fork, snapshot, load or WAL, which the engine makes"
CALLER = "a location that the caller gives in full"
STORED = "from `StoredNames`"
# (path, function) -> (allowed occurrences, what makes the path safe).
FILE_NAME_ALLOWLIST: dict[tuple[str, str], tuple[int, str]] = {
    ("bindings/uni-db/build.rs", "clang_runtime_archive"): (1, "a directory of the compiler"),
    ("crates/uni-bulk/src/endpoint_check.rs", "fork_record_path"): (2, ID),
    ("crates/uni-bulk/src/flush_intent.rs", "intent_path"): (2, ID),
    ("crates/uni-bulk/src/flush_intent.rs", "marker_paths"): (1, ID),
    ("crates/uni-bulk/src/flush_intent.rs", "receipt_path"): (2, ID),
    ("crates/uni-common/src/config.rs", "validate_path"): (1, CALLER),
    ("crates/uni-common/src/confined.rs", "resolve"): (1, CALLER),
    ("crates/uni-common/src/core/schema.rs", "load"): (1, CALLER),
    ("crates/uni-plugin/src/capability.rs", "attenuate_host_query"): (2, "joins scopes, not paths"),
    ("crates/uni-plugin/src/capability.rs", "host_query_scopes"): (1, "joins scopes, not paths"),
    ("crates/uni-store/src/backend/lance.rs", "discard_staged"): (
        1,
        "a data file that Lance named",
    ),
    ("crates/uni-store/src/backend/lance.rs", "publish_staged_record"): (
        1,
        "a data file that Lance named",
    ),
    ("crates/uni-store/src/storage/index_rebuild.rs", "queue_path"): (2, ID),
    ("crates/uni-store/src/backend/lance_branch.rs", "dataset_uri"): (3, STORED),
    ("crates/uni-store/src/backend/lance_branch.rs", "branch_or_zombie_exists"): (
        1,
        "a branch, whose name `fork::branch_name` makes",
    ),
    ("crates/uni-store/src/backend/lance_branch.rs", "discard_on_branch"): (
        1,
        "a data file that Lance named",
    ),
    ("crates/uni-store/src/backend/lance_branch.rs", "publish_recorded_on_branch"): (
        1,
        "a data file that Lance named",
    ),
    ("crates/uni-store/src/backend/lance_directory.rs", "dataset_uri"): (1, STORED),
    ("crates/uni-store/src/backend/lance_directory.rs", "index_paths"): (
        1,
        "a path the store listed, taken as it is",
    ),
    ("crates/uni-store/src/backend/lance_directory.rs", "table_path"): (2, STORED),
    ("crates/uni-store/src/backend/lance_fork_files.rs", "inspect_branch"): (
        1,
        "the address of a missing branch, shown in a report and never opened",
    ),
    ("crates/uni-store/src/backend/lance_fork_files.rs", "local_dir"): (
        1,
        "the address of a dataset, as Lance recorded it",
    ),
    ("crates/uni-store/src/backend/lance_fork_files.rs", "names"): (
        2,
        "constant folders and the id of an index, below a dataset's own path",
    ),
    ("crates/uni-store/src/backend/lance_refs.rs", "in_place"): (
        1,
        "the path of a ref, as it was before Lance encoded it",
    ),
    ("crates/uni-store/src/backend/table_names.rs", "uid_index"): (1, "`StoredNames` itself"),
    ("crates/uni-store/src/cloud.rs", "copy_store_prefix"): (
        1,
        "a path the store listed, taken as it is",
    ),
    ("crates/uni-store/src/fork/id_alloc.rs", "id_allocator_path"): (2, ID),
    ("crates/uni-store/src/fork/mod.rs", "delete_fork_artifacts"): (1, ID),
    ("crates/uni-store/src/fork/registry.rs", "schema_overlay_path"): (2, ID),
    ("crates/uni-store/src/fork/registry.rs", "tombstone_path"): (2, ID),
    ("crates/uni-store/src/fork/wal.rs", "wal_prefix"): (1, ID),
    ("crates/uni-store/src/location.rs", "apply_aws_profile"): (2, CALLER),
    ("crates/uni-store/src/location.rs", "get_optional"): (1, "called with constants"),
    ("crates/uni-store/src/location.rs", "holds_database"): (1, "called with constants"),
    ("crates/uni-store/src/location.rs", "object_handle"): (1, CALLER),
    ("crates/uni-store/src/location.rs", "parse_uri"): (2, CALLER),
    ("crates/uni-store/src/location.rs", "prefix_path"): (2, CALLER),
    ("crates/uni-store/src/location.rs", "resolve"): (1, CALLER),
    ("crates/uni-store/src/location.rs", "without_verbatim_drive"): (1, CALLER),
    ("crates/uni-store/src/runtime/wal.rs", "check_log_directory"): (
        1,
        "the prefix of the WAL, a constant or of a fork",
    ),
    ("crates/uni-store/src/runtime/wal.rs", "flush_inner"): (
        3,
        "a sequence number and a random id",
    ),
    ("crates/uni-store/src/runtime/wal.rs", "set_aside_torn_tail"): (
        4,
        "the time, and the name of a segment",
    ),
    ("crates/uni-store/src/runtime/wal_lineage.rs", "set_aside"): (2, ID),
    ("crates/uni-store/src/runtime/writer.rs", "create_snapshot"): (1, ID),
    ("crates/uni-store/src/runtime/writer.rs", "replace_state"): (1, ID),
    ("crates/uni-store/src/snapshot/backup.rs", "backup_store"): (1, "constants"),
    ("crates/uni-store/src/snapshot/backup.rs", "copy_if_present"): (2, "called with constants"),
    ("crates/uni-store/src/snapshot/manager.rs", "compaction_horizon_path"): (2, ID),
    ("crates/uni-store/src/snapshot/manager.rs", "fsync_catalog_files"): (1, ID),
    ("crates/uni-store/src/snapshot/manager.rs", "fsync_snapshot_pointer"): (2, ID),
    ("crates/uni-store/src/snapshot/manager.rs", "local_prefix"): (1, ID),
    ("crates/uni-store/src/snapshot/manager.rs", "sync_manifest"): (2, ID),
    ("crates/uni-store/src/snapshot/manager.rs", "latest_ptr_path"): (1, ID),
    ("crates/uni-store/src/snapshot/manager.rs", "list_snapshots"): (1, ID),
    ("crates/uni-store/src/snapshot/manager.rs", "load_snapshot"): (2, ID),
    ("crates/uni-store/src/snapshot/manager.rs", "manifest_path"): (2, ID),
    ("crates/uni-store/src/snapshot/manager.rs", "named_snapshots_path"): (2, ID),
    ("crates/uni-store/src/snapshot/manager.rs", "property_change_intent_path"): (1, ID),
    ("crates/uni-store/src/snapshot/manager.rs", "restore_intent_path"): (2, ID),
    ("crates/uni-store/src/snapshot/manager.rs", "restore_point_path"): (2, ID),
    ("crates/uni-store/src/snapshot/restore.rs", "uri"): (
        1,
        "a path the store listed, from `index_datasets::list`",
    ),
    ("crates/uni-store/src/storage/index.rs", "uri"): (1, STORED),
    ("crates/uni-store/src/storage/index_datasets.rs", "delete"): (
        1,
        "a path the store listed, taken as it is",
    ),
    ("crates/uni-store/src/storage/index_datasets.rs", "list"): (1, "constants"),
    ("crates/uni-store/src/storage/index_datasets.rs", "uri"): (
        1,
        "a path the store listed, from `list`",
    ),
    ("crates/uni-store/src/storage/inverted_index.rs", "postings_path"): (1, STORED),
    ("crates/uni-store/src/storage/json_index.rs", "uri"): (1, STORED),
    ("crates/uni-store/src/storage/manager.rs", "label_backfill_marker_path"): (
        1,
        "`table_names::record_file`",
    ),
    ("crates/uni-store/src/storage/manager.rs", "old_label_backfill_marker_path"): (
        1,
        "only looked for, and only where it fits",
    ),
    ("crates/uni-store/src/storage/sparse_index.rs", "postings_path"): (1, STORED),
    ("crates/uni/src/api/mod.rs", "build_holding"): (2, CALLER),
}


def check_file_names(root: Path) -> list[str]:
    problems = []
    seen: set[tuple[str, str]] = set()
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if rel.startswith(FILE_NAME_SKIP) or path.name == "tests.rs":
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        if rel.startswith(TABLE_NAME_CRATES) and rel != TABLE_NAMES_FILE:
            problems += [
                f"file-name: `{spelling}` at {rel}:{line} makes a table's name from another's"
                for spelling, line in production_matches(text, DERIVED_TABLE)
            ]
        hits = production_matches(text, FILE_NAME)
        if HANDLES_PATHS.search(text):
            hits += production_matches(text, JOINED_PATH)
        starts = [
            (text.count("\n", 0, m.start()) + 1, m.group(1))
            for m in re.finditer(r"\bfn\s+(\w+)", text)
        ]
        by_fn: dict[str, list[tuple[str, int]]] = {}
        for spelling, line in sorted(hits, key=lambda hit: hit[1]):
            owner = next((name for at, name in reversed(starts) if at <= line), "?")
            by_fn.setdefault(owner, []).append((spelling, line))
        for owner, found in by_fn.items():
            seen.add((rel, owner))
            allowed, _reason = FILE_NAME_ALLOWLIST.get((rel, owner), (0, ""))
            if len(found) == allowed:
                continue
            where = ", ".join(f"`{spelling}` at {rel}:{line}" for spelling, line in found)
            problems.append(
                f"file-name: {where} in `{owner}` builds a path from what is no constant"
                + (f" (the allowlist has {allowed})" if allowed else "")
            )
    if root == ROOT:
        problems += [
            f"file-name: the allowlist entry for `{owner}` in {rel} matches nothing; remove it"
            for rel, owner in sorted(set(FILE_NAME_ALLOWLIST) - seen)
        ]
    return problems


def source_files(root: Path):
    for scan in SCAN_ROOTS:
        base = root / scan
        if not base.is_dir():
            continue
        for path in base.rglob("*.rs"):
            rel = path.relative_to(root).parts
            if any(part in SKIP_DIRS for part in rel[:-1]):
                continue
            yield path


def failpoints_in(text: str) -> list[tuple[str, bool, int]]:
    """(name, has_closure, line) for every production `fail_point!` in text."""
    cut = TEST_MOD.search(text)
    end = cut.start() if cut else len(text)
    out = []
    for m in FAIL_POINT.finditer(text, 0, end):
        line_start = text.rfind("\n", 0, m.start()) + 1
        if "//" in text[line_start : m.start()]:
            continue
        out.append((m.group(1), m.group(2) is not None, text.count("\n", 0, m.start()) + 1))
    return out


def production_matches(text: str, pattern: re.Pattern[str]) -> list[tuple[str, int]]:
    """(group 1, line) for every match of `pattern` in the production part of text."""
    cut = TEST_MOD.search(text)
    end = cut.start() if cut else len(text)
    out = []
    for m in pattern.finditer(text, 0, end):
        line_start = text.rfind("\n", 0, m.start()) + 1
        if "//" in text[line_start : m.start()]:
            continue
        out.append((m.group(1), text.count("\n", 0, m.start()) + 1))
    return out


def check_fresh_construction(root: Path) -> list[str]:
    counts: dict[tuple[str, str], list[int]] = {}
    for path in source_files(root):
        text = path.read_text(encoding="utf-8", errors="replace")
        rel = path.relative_to(root).as_posix()
        for ctor, line in production_matches(text, CONSTRUCTION):
            counts.setdefault((rel, ctor), []).append(line)
    problems = []
    for (rel, ctor), lines in sorted(counts.items()):
        allowed, _reason = CONSTRUCTION_ALLOWLIST.get((rel, ctor), (0, ""))
        if len(lines) <= allowed:
            continue
        where = ", ".join(f"{rel}:{n}" for n in lines)
        if allowed == 0:
            what = "an index manager" if ctor == "IndexManager::new" else "a planner/executor"
            problems.append(
                f"fresh-construction: `{ctor}(` at {where} builds {what} from "
                "scratch outside the factory files"
            )
        else:
            problems.append(
                f"fresh-construction: `{ctor}(` appears {len(lines)} times in {rel} "
                f"({where}); the allowlist permits {allowed}"
            )
    return problems


def check_crdt_decode(root: Path) -> list[str]:
    problems = []
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if rel in CRDT_DECODE_ALLOWLIST:
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        for spelling, line in production_matches(text, CRDT_DECODE):
            spelling = " ".join(spelling.split())
            problems.append(
                f"crdt-decode: `{spelling}` at {rel}:{line} decodes a CRDT outside "
                "uni_crdt::decode"
            )
    return problems


def check_constraint_keys(root: Path) -> list[str]:
    counts: dict[tuple[str, str], list[int]] = {}
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if not rel.startswith(CONSTRAINT_KEY_ROOTS):
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        for name, line in production_matches(text, CONSTRAINT_KEY):
            counts.setdefault((rel, name), []).append(line)
    problems = []
    for (rel, name), lines in sorted(counts.items()):
        allowed, _reason = CONSTRAINT_KEY_ALLOWLIST.get((rel, name), (0, ""))
        if len(lines) > allowed:
            where = ", ".join(f"{rel}:{n}" for n in lines)
            problems.append(
                f"constraint-key: `{name}(` at {where} builds a constraint key outside "
                f"runtime/constraints.rs ({allowed} allowed)"
            )
    return problems


FUNCTION_TABLE = "crates/uni-query-functions/src/functions.rs"
QUERY_CRATES = (
    "crates/uni-query/",
    "crates/uni-query-functions/",
    "crates/uni-plugin-custom/",
)
DISPATCH_NAMES = 4
# The names of an entry: `row!("abs", &["abs"], ..)`, `interval!("a", "b", ..)`.
FUNCTION_NAMES = re.compile(
    r"\w+!\(\s*(\"[^\"]+\",\s*(?:&\[[^\]]*\]|\"[^\"]+\"))"
)
MATCH = re.compile(r"\bmatch\b[^{};]*\{")
ARM_NAMES = re.compile(r"((?:\"[^\"\n]*\"\s*\|\s*)*\"[^\"\n]*\")\s*(?:if\b[^=]*)?=>")
FN_NAME = re.compile(r"\bfn\s+(\w+)")

# (path, function) -> why its `match` over function names is not a second table.
DISPATCH_ALLOWLIST: dict[tuple[str, str], str] = {
    ("crates/uni-query-functions/src/datetime.rs", "eval_datetime_function"): "a kernel of the table, by the function's name in it",
    ("crates/uni-query-functions/src/datetime.rs", "now_value"): "a kernel of the table, by the function's name in it",
    ("crates/uni-query-functions/src/datetime.rs", "component"): "the components of a time, which some functions share a name with",
    ("crates/uni-query-functions/src/datetime.rs", "eval_truncate"): "units of time",
    ("crates/uni-query-functions/src/datetime.rs", "truncate_adjustment"): "units of time",
    ("crates/uni-query-functions/src/datetime.rs", "truncate_datetime_to_unit"): "units of time",
    ("crates/uni-query-functions/src/datetime.rs", "truncate_time_to_unit"): "units of time",
    ("crates/uni-query-functions/src/df_expr.rs", "translate_planned_function"): "the batch forms the table marks `Batch::Planner`",
    ("crates/uni-query-functions/src/expr_eval.rs", "eval_bitwise_function"): "a kernel of the table, by the function's name in it",
    ("crates/uni-query-functions/src/expr_eval.rs", "eval_entity_function"): "a kernel of the table, by the function's name in it",
    ("crates/uni-query-functions/src/expr_eval.rs", "eval_btic_function"): "a kernel of the table, by the function's name in it",
    (
        "crates/uni-query-functions/src/expr_eval.rs",
        "eval_btic_binary_predicate",
    ): "a kernel of the table, by the function's name in it",
    ("crates/uni-query-functions/src/key_bounds.rs", "from_name"): "the relations of intervals an index key bounds",
    ("crates/uni-query/src/query/executor/write.rs", "parse_data_type"): "type names",
}

SILENT_TRUTH = re.compile(
    r"(\.as_bool\(\)\s*(?:\.unwrap_or(?:_default|_else)?\b|==\s*Some\())"
)


def check_function_dispatch(root: Path) -> list[str]:
    table = root / FUNCTION_TABLE
    if not table.is_file():
        return [f"function-dispatch: {FUNCTION_TABLE} does not exist"]
    names = {
        name.lower()
        for entry in FUNCTION_NAMES.findall(table.read_text(encoding="utf-8"))
        for name in re.findall(r'"([^"]+)"', entry)
    }
    if len(names) < DISPATCH_NAMES:
        return [f"function-dispatch: no function names were found in {FUNCTION_TABLE}"]
    found: dict[tuple[str, str], tuple[int, int]] = {}
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if not rel.startswith(QUERY_CRATES) or rel == FUNCTION_TABLE:
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        code = blank_literals(text)
        cut = TEST_MOD.search(text)
        end = cut.start() if cut else len(text)
        for m in MATCH.finditer(code, 0, end):
            body = text[m.end() : block_end(code, m.end() - 1)]
            arms = {
                name.lower()
                for arm in ARM_NAMES.findall(body)
                for name in re.findall(r'"([^"]+)"', arm)
            }
            if len(arms & names) >= DISPATCH_NAMES:
                owner = [f.group(1) for f in FN_NAME.finditer(code, 0, m.start())]
                key = (rel, owner[-1] if owner else "")
                line = text.count("\n", 0, m.start()) + 1
                # An outer `match` holds the arms of those in it; name the innermost.
                found[key] = (len(arms & names), line)
    problems = []
    for (rel, owner), (count, line) in sorted(found.items()):
        if (rel, owner) not in DISPATCH_ALLOWLIST:
            problems.append(
                f"function-dispatch: `{owner}` at {rel}:{line} has arms for {count} "
                f"functions of {FUNCTION_TABLE}"
            )
    for rel, owner in sorted(set(DISPATCH_ALLOWLIST) - set(found)):
        if (root / rel).is_file():
            problems.append(
                f"function-dispatch: the allowlist entry for `{owner}` in {rel} matches "
                "nothing; remove it"
            )
    return problems


def check_silent_truth(root: Path) -> list[str]:
    problems = []
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if not rel.startswith(QUERY_CRATES):
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        for _spelling, line in production_matches(text, SILENT_TRUTH):
            problems.append(
                f"silent-truth: {rel}:{line} takes a value that is no boolean for a truth value"
            )
    return problems


# A function that builds a key of a value or compares two values, or one of the
# primitives such a function is made of.
VALUE_KEY = re.compile(
    r"(\bfn\s+\w*(?:"
    r"canonical_(?:key|row|value|cypher|float|number|numeric|temporal|params|f(?:32|64)\b)"
    r"|distinct_(?:key|value)|values?_(?:may_)?equal|(?:cypher|item|aware|value)_eq\b"
    r"|cypher_(?:not_)?equal|equality_key|equivalence_(?:group_)?key"
    r"|exact_(?:native_)?key|(?:sort|order|join|group|value|scalar)_key|(?:fact|row)_hash"
    r")\w*(?=\s*[<(])"
    r"|\bScalarKey\b|\bRowConverter::new\b|\.to_bits\(\))"
)
VALUE_KEY_FILE = "crates/uni-common/src/semantics.rs"
VALUE_KEY_ROOTS = (
    "crates/uni-bulk/src/",
    "crates/uni-common/src/",
    "crates/uni-fork/src/",
    "crates/uni-plugin-custom/src/",
    "crates/uni-query-functions/src/",
    "crates/uni-query/src/",
    "crates/uni-store/src/",
    "crates/uni/src/",
)
VALUE_KEY_SITES = Path("scripts/ci/value_key_sites.txt")
# Who removes a site; `stays` is for one that decides no equality of values.
VALUE_KEY_OWNERS = {"B2", "B3", "B4b", "stays"}


def read_value_sites(
    path: Path, rule: str = "value-key", owners: set[str] = VALUE_KEY_OWNERS
) -> tuple[dict[tuple[str, str], int], list[str]]:
    """((file, spelling) -> count, malformed lines) of the listing."""
    sites: dict[tuple[str, str], int] = {}
    problems = []
    for n, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        fields = [f.strip() for f in line.split("|", 4)]
        if (
            len(fields) != 5
            or not fields[2].isdigit()
            or fields[3] not in owners
            or not fields[4]
            or (fields[0], fields[1]) in sites
        ):
            problems.append(
                f"{rule}: line {n} of the listing is not a new "
                "`file | spelling | count | owner | reason`"
            )
            continue
        sites[(fields[0], fields[1])] = int(fields[2])
    return sites, problems


def check_value_keys(root: Path, listing: Path) -> list[str]:
    return check_value_sites(
        root,
        read_value_sites(listing),
        "value-key",
        VALUE_KEY,
        VALUE_KEY_FILE,
        VALUE_KEY_ROOTS,
        "compares or keys values",
    )


ANSWER_BOUND = re.compile(
    r"\bconst ((?:[A-Z0-9]+_)*(?:MAX|LIMIT|CAP|BOUND)(?:_[A-Z0-9]+)*)\s*:\s*[ui](?:size|\d+)\b"
)
ANSWER_BOUND_ROOTS = ("crates/uni-algo/src/", "crates/uni-query/src/")
ANSWER_BOUNDS = Path("scripts/ci/answer_bounds.txt")
ANSWER_BOUND_EFFECTS = {"error", "warning", "plan only"}


def check_answer_bounds(root: Path, listing: Path) -> list[str]:
    """Every constant that may cut an answer is listed with what reaching it does."""
    listed: set[tuple[str, str]] = set()
    problems = []
    for n, raw in enumerate(listing.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        fields = [f.strip() for f in line.split("|", 3)]
        if (
            len(fields) != 4
            or fields[2] not in ANSWER_BOUND_EFFECTS
            or not fields[3]
            or (fields[0], fields[1]) in listed
        ):
            problems.append(
                f"answer-bound: line {n} of the listing is not a new "
                "`file | constant | error, warning or plan only | reason`"
            )
            continue
        listed.add((fields[0], fields[1]))
    seen: set[tuple[str, str]] = set()
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if not rel.startswith(ANSWER_BOUND_ROOTS):
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        for name, line in production_matches(text, ANSWER_BOUND):
            seen.add((rel, name))
            if (rel, name) not in listed:
                problems.append(f"answer-bound: `{name}` at {rel}:{line} is not listed")
    problems += [
        f"answer-bound: `{name}` is listed for {rel} but is not there"
        for rel, name in sorted(listed - seen)
    ]
    return problems


EXPRESSION_TEXT = re.compile(r"\b(to_string_repr)\b")
EXPRESSION_TEXT_FILE = "crates/uni-cypher/src/ast.rs"
EXPRESSION_TEXT_ROOTS = ("crates/", "bindings/")
EXPRESSION_TEXT_SITES = Path("scripts/ci/expression_text_sites.txt")
EXPRESSION_TEXT_OWNERS = {"shown"}


def check_expression_text(root: Path, listing: Path) -> list[str]:
    return check_value_sites(
        root,
        read_value_sites(listing, "expression-text", EXPRESSION_TEXT_OWNERS),
        "expression-text",
        EXPRESSION_TEXT,
        EXPRESSION_TEXT_FILE,
        EXPRESSION_TEXT_ROOTS,
        "uses the text an expression is shown as",
    )


# The cell of an array made a `Value`, a function named like a conversion
# between the two, or JSON appended to a column of bytes.
VALUE_DECODE = re.compile(
    r"(\bValue::(?:Int|Float|String|Bool|Bytes)(?=\s*\([^;{}]{0,80}?\.value\s*\()"
    r"|\bfn\s+\w*(?:(?:arrow|scalar|array|cell|columnar|column)\w*_to_(?:json|values?)"
    r"|(?:json|values?)_to_(?:arrow|\w*scalar|\w*array|\w*column|large_binary)"
    r"|cv_array_to_|\w*_to_cv_array)\w*(?=\s*[<(])"
    r"|\b(?:append_value|LargeBinaryArray::from)(?=\s*\([^;{}]{0,80}?serde_json::to_(?:vec|string)))"
)
VALUE_DECODE_FILE = "crates/uni-common/src/arrow_value.rs"
VALUE_DECODE_ROOTS = ("crates/", "bindings/uni-db/src/")
VALUE_DECODE_SITES = Path("scripts/ci/value_decode_sites.txt")
VALUE_DECODE_OWNERS = {"B3", "stays"}


def check_value_decode(root: Path, listing: Path) -> list[str]:
    return check_value_sites(
        root,
        read_value_sites(listing, "value-decode", VALUE_DECODE_OWNERS),
        "value-decode",
        VALUE_DECODE,
        VALUE_DECODE_FILE,
        VALUE_DECODE_ROOTS,
        "converts between values and Arrow",
    )


def check_value_sites(
    root: Path,
    listed: tuple[dict[tuple[str, str], int], list[str]],
    rule: str,
    pattern: re.Pattern[str],
    home: str,
    roots: tuple[str, ...],
    does: str,
) -> list[str]:
    """Every match of `pattern` outside `home` is listed with its exact count."""
    counts: dict[tuple[str, str], list[int]] = {}
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if not rel.startswith(roots) or rel == home:
            continue
        # A file of unit tests is test code as a `mod tests` block is.
        if path.name == "tests.rs":
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        for name, line in production_matches(text, pattern):
            counts.setdefault((rel, " ".join(name.split())), []).append(line)
    sites, problems = listed
    for (rel, name), lines in sorted(counts.items()):
        allowed = sites.get((rel, name), 0)
        where = ", ".join(f"{rel}:{n}" for n in lines)
        if len(lines) > allowed:
            problems.append(
                f"{rule}: `{name}` at {where} {does} outside "
                f"{home} ({allowed} listed)"
            )
        elif len(lines) < allowed:
            problems.append(
                f"{rule}: `{name}` appears {len(lines)} times in {rel}, and {allowed} "
                "are listed: lower the count"
            )
    for rel, name in sorted(sites.keys() - counts.keys()):
        problems.append(
            f"{rule}: `{name}` is no longer in {rel}: remove its line from the listing"
        )
    return problems


def check_plugin_scope(root: Path) -> list[str]:
    counts: dict[tuple[str, str], list[int]] = {}
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if rel in PLUGIN_SCOPE_FILES:
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        for name, line in production_matches(text, PLUGIN_SCOPE):
            counts.setdefault((rel, name), []).append(line)
    problems = []
    for (rel, name), lines in sorted(counts.items()):
        allowed, _reason = PLUGIN_SCOPE_ALLOWLIST.get((rel, name), (0, ""))
        if len(lines) <= allowed:
            continue
        where = ", ".join(f"{rel}:{n}" for n in lines)
        if allowed == 0:
            problems.append(
                f"plugin-scope: `{name}(` at {where} installs or reads the plugin task-locals "
                "directly"
            )
        else:
            problems.append(
                f"plugin-scope: `{name}(` appears {len(lines)} times in {rel} ({where}); "
                f"the allowlist permits {allowed}"
            )
    return problems


THREAD_ROOTS = ("crates/uni-query/src/", "crates/uni-query-functions/src/", "crates/uni/src/api/")
THREAD_START = re.compile(
    r"(\bthread::(?:spawn|scope|Builder)\b|\btokio::(?:task::)?spawn(?:_blocking)?\b"
    r"|\.spawn(?:_blocking|_scoped)?(?=\s*\()|\bJoinSet\b)"
)
# The one place that starts a statement's threads.
THREAD_FILE = "crates/uni-query/src/query/statement_scope.rs"
# path -> (allowed occurrences, reason). None of them runs a caller's statement.
THREAD_ALLOWLIST: dict[str, tuple[int, str]] = {
    "crates/uni/src/api/mod.rs": (
        4,
        "background tasks of the database: scratch claim, flush timer, deferral timer and tick",
    ),
    "crates/uni/src/api/bulk_events.rs": (1, "delivery of a recovered load's events"),
    "crates/uni/src/api/writer_lock.rs": (2, "the lease's release and its heartbeat"),
}


def check_statement_threads(root: Path) -> list[str]:
    problems = []
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if not rel.startswith(THREAD_ROOTS) or rel == THREAD_FILE or path.name == "tests.rs":
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        found = production_matches(text, THREAD_START)
        allowed, _reason = THREAD_ALLOWLIST.get(rel, (0, ""))
        if len(found) > allowed:
            where = ", ".join(f"`{name}` at {rel}:{line}" for name, line in found)
            problems.append(
                f"statement-thread: {where} starts a thread or task without the statement's "
                f"scope ({allowed} allowed)"
            )
    return problems


RUNNER = re.compile(r"\.(statement_executor)\s*\(")
# path -> (allowed occurrences, reason).
RUNNER_ALLOWLIST: dict[str, tuple[int, str]] = {
    "crates/uni/src/api/statement.rs": (
        2,
        "the runner: `begin` for a statement that runs, `explain_ast` to check one that does not",
    ),
    "crates/uni/src/api/impl_locy.rs": (
        1,
        "LocyEngine::program_executor, the strata of a program, which are no statement",
    ),
    "crates/uni/src/api/impl_query.rs": (
        1,
        "background_executor, for work no statement owns",
    ),
}


def check_statement_runner(root: Path) -> list[str]:
    problems = []
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        found = production_matches(path.read_text(encoding="utf-8", errors="replace"), RUNNER)
        allowed, _reason = RUNNER_ALLOWLIST.get(rel, (0, ""))
        if len(found) > allowed:
            where = ", ".join(f"{rel}:{line}" for _, line in found)
            problems.append(
                f"statement-runner: `.statement_executor(` at {where} runs a statement outside "
                f"the runner ({allowed} allowed)"
            )
    return problems


TEXT_CLASSIFIER = re.compile(r"\bfn\s+(\w+_from_message)\s*[<(]")


def check_query_text(root: Path) -> list[str]:
    problems = []
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if path.name == "tests.rs":
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        if rel not in QUOTING_FILES:
            for call, line in production_matches(text, QUOTING):
                problems.append(f"query-text: `{call}` at {rel}:{line} escapes text by hand")
        raw = production_matches(text, RAW_FILTER)
        allowed, _reason = RAW_FILTER_ALLOWLIST.get(rel, (0, ""))
        if len(raw) > allowed:
            where = ", ".join(str(line) for _, line in raw)
            problems.append(
                f"query-text: `FilterExpr::Raw(` appears {len(raw)} times in {rel} "
                f"(lines {where}); the allowlist permits {allowed}"
            )
        built = [
            line
            for body, line in production_matches(text, FORMATTED)
            if STATEMENT.search(body) and PLACEHOLDER.search(body)
        ]
        allowed, _reason = STATEMENT_TEXT_ALLOWLIST.get(rel, (0, ""))
        if len(built) > allowed:
            where = ", ".join(str(line) for line in built)
            problems.append(
                f"query-text: {rel} formats a statement from values {len(built)} times "
                f"(lines {where}); the allowlist permits {allowed}"
            )
    ogm = root / OGM_SOURCES
    for path in sorted(ogm.rglob("*.py")) if ogm.is_dir() else []:
        text = path.read_text(encoding="utf-8", errors="replace")
        for m in DOLLAR_ANCHOR.finditer(text):
            line = text.count("\n", 0, m.start()) + 1
            problems.append(
                f"query-text: `{m.group(0)}` at {path.relative_to(root).as_posix()}:{line} "
                "accepts a trailing newline"
            )
    return problems


def check_ogm_state(root: Path) -> list[str]:
    problems = []
    ogm = root / OGM_SOURCES
    for path in sorted(ogm.rglob("*.py")) if ogm.is_dir() else []:
        if path.name in OGM_STATE_HOME:
            continue
        rel = path.relative_to(root).as_posix()
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            for m in OGM_STATE.finditer(line.split("#", 1)[0]):
                found = next(filter(None, m.groups()))
                problems.append(
                    f"ogm-state: `{found}` at {rel}:{number} changes the state of an entity "
                    "outside the session core"
                )
    return problems


NAME_LOOKUP_HOME = "crates/uni-common/src/core/"
NAME_LOOKUP = re.compile(
    r"((?:schema(?:\(\))?\s*\.\s*(?:labels|edge_types)\s*\.\s*(?:get|contains_key)"
    r"|\b\w*(?:label|edge_type|rel_type)(?:_name)?(?:\.as_str\(\))?"
    r"\.(?:eq_ignore_ascii_case|to_lowercase|to_ascii_lowercase)))\("
)


def check_name_lookups(root: Path) -> list[str]:
    problems = []
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if rel.startswith(NAME_LOOKUP_HOME):
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        for found, line in production_matches(text, NAME_LOOKUP):
            found = re.sub(r"\s+", "", found)
            problems.append(
                f"name-lookup: `{found}(` at {rel}:{line} looks a label or relationship type up "
                "beside the catalog's lookup"
            )
    return problems


FREE_VARIABLES_HOME = ("crates/uni-cypher/src/ast.rs", "crates/uni-cypher/src/visit.rs")
FREE_VARIABLES = re.compile(r"\.(free_variables)\(\)")


def check_free_variables(root: Path) -> list[str]:
    problems = []
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if rel in FREE_VARIABLES_HOME:
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        lines = text.splitlines()
        for _name, line in production_matches(text, FREE_VARIABLES):
            # The rest of the function, by the indentation of its last brace.
            head = next(
                (n for n in range(line - 1, -1, -1) if re.match(r"\s*(pub\S* )?(async )?fn ", lines[n])),
                line - 1,
            )
            indent = re.match(r"\s*", lines[head]).group(0)
            end = next(
                (n for n in range(line, len(lines)) if lines[n].rstrip() == indent + "}"),
                len(lines),
            )
            if ".complete" not in "\n".join(lines[line - 1 : end]):
                problems.append(
                    f"free-variables: `.free_variables()` at {rel}:{line} is read without "
                    "`complete`"
                )
    return problems


WRITE_FILE = "crates/uni-query/src/query/executor/write.rs"
WRITE_TARGET = re.compile(r"(?:\bif|&&)\s+let\s+(Expr::Property|Value::Map)\(")


def check_write_targets(root: Path) -> list[str]:
    path = root / WRITE_FILE
    if not path.exists():
        return []
    text = path.read_text(encoding="utf-8", errors="replace")
    code = blank_literals(text)
    cut = TEST_MOD.search(text)
    problems = []
    for m in WRITE_TARGET.finditer(code, 0, cut.start() if cut else len(code)):
        open_at = code.find("{", m.end())
        if open_at < 0 or re.match(r"\s*else\b", code[block_end(code, open_at) :]):
            continue
        line = code.count("\n", 0, m.start()) + 1
        problems.append(
            f"write-target: `if let {m.group(1)}(..)` at {WRITE_FILE}:{line} has no `else`"
        )
    return problems


DISCARDED_FIELD = re.compile(r"\blet\s+_\s*=\s*(&?\s*\w+(?:\s*\.\s*(?!await\b)\w+)+)\s*;")
DISCARD_ALLOWLIST = {
    # The probe checks only that reading the field does not fail.
    ("crates/uni-plugin-conformance/src/lib.rs", "&manifest.capabilities"),
}


def check_discarded_fields(root: Path) -> list[str]:
    problems = []
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        text = path.read_text(encoding="utf-8", errors="replace")
        for found, line in production_matches(text, DISCARDED_FIELD):
            found = re.sub(r"\s+", "", found)
            if (rel, found) not in DISCARD_ALLOWLIST:
                problems.append(
                    f"discarded-field: `let _ = {found};` at {rel}:{line} hides that nothing "
                    "reads the field"
                )
    return problems


def check_text_classifiers(root: Path) -> list[str]:
    problems = []
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        text = path.read_text(encoding="utf-8", errors="replace")
        for name, line in production_matches(text, TEXT_CLASSIFIER):
            problems.append(
                f"text-classifier: `{name}` at {rel}:{line} parses a typed error back out of "
                "its message"
            )
    return problems


def binding_files(root: Path):
    """(relative path, production text with literals blanked) of the binding."""
    for path in sorted((root / BINDING_SRC).rglob("*.rs")):
        text = path.read_text(encoding="utf-8", errors="replace")
        cut = TEST_MOD.search(text)
        yield (
            path.relative_to(root).as_posix(),
            blank_literals(text[: cut.start()] if cut else text),
        )


def check_binding_locks(root: Path) -> list[str]:
    problems = []
    seen: set[tuple[str, str]] = set()
    present: set[str] = set()
    for rel, code in binding_files(root):
        present.add(rel)
        if rel in BINDING_LOCK_FILES:
            continue
        for m in BINDING_LOCK.finditer(code):
            field = m.group(1)
            seen.add((rel, field))
            if (rel, field) not in BINDING_LOCK_ALLOWLIST:
                line = code.count("\n", 0, m.start()) + 1
                problems.append(
                    f"binding-lock: `{field}` at {rel}:{line} is a blocking mutex a method can "
                    "hold while it waits for the interpreter lock"
                )
    for rel, field in sorted(set(BINDING_LOCK_ALLOWLIST) - seen):
        if rel in present:
            problems.append(f"binding-lock: allowlisted `{field}` is no longer a mutex in {rel}")
    return problems


def check_binding_futures(root: Path) -> list[str]:
    return [
        f"binding-future: `{m.group(0)}` at {rel}:{code.count(chr(10), 0, m.start()) + 1} is a "
        "call the exit does not wait for; use crate::completion::future_into_py"
        for rel, code in binding_files(root)
        for m in BINDING_FUTURE.finditer(code)
    ]


def check_pyclass_borrows(root: Path) -> list[str]:
    problems = []
    seen: set[tuple[str, str]] = set()
    present: set[str] = set()
    for rel, code in binding_files(root):
        present.add(rel)
        for m in PY_BORROW.finditer(code):
            line = code.count("\n", 0, m.start()) + 1
            problems.append(
                f"pyclass-borrow: `{m.group(0)}` at {rel}:{line} panics while another thread "
                "uses the object"
            )
        for m in EXCLUSIVE_FN.finditer(code):
            name = m.group(1)
            line = code.count("\n", 0, m.start()) + 1
            # `fn_bodies` searches from the start of what it is given.
            start, end = fn_bodies(code[m.start() :], name)[0]
            if not DETACH.search(code[m.start() :], start, end):
                continue
            seen.add((rel, name))
            if (rel, name) not in EXCLUSIVE_DETACH_ALLOWLIST:
                problems.append(
                    f"pyclass-borrow: `{name}` at {rel}:{line} borrows its object exclusively "
                    "while other threads run"
                )
    for rel, name in sorted(set(EXCLUSIVE_DETACH_ALLOWLIST) - seen):
        if rel in present:
            problems.append(
                f"pyclass-borrow: allowlisted `{name}` no longer detaches exclusively in {rel}"
            )
    return problems


def check_cancel_locks(root: Path) -> list[str]:
    problems = []
    for rel, code in binding_files(root):
        if rel != CANCEL_FILE:
            continue
        for owner in CANCEL_TYPES:
            for fn in CANCEL_FNS:
                spec = f"{owner}::{fn}"
                bodies = fn_bodies_for(code, spec)
                if not bodies:
                    problems.append(f"cancel-lock: `{spec}` is no longer defined in {rel}")
                for start, end in bodies:
                    cancelled = CANCEL_CALL.search(code, start, end)
                    for m in LOCK_AWAIT.finditer(code, start, end):
                        if cancelled and cancelled.start() < m.start():
                            continue
                        line = code.count("\n", 0, m.start()) + 1
                        problems.append(
                            f"cancel-lock: `{spec}` at {rel}:{line} waits for a lock the "
                            "statement it should cancel may hold"
                        )
    return problems


def check_notify_order(root: Path) -> list[str]:
    problems = []
    for path in source_files(root):
        text = path.read_text(encoding="utf-8", errors="replace")
        if "notify_waiters(" not in text:
            continue
        cut = TEST_MOD.search(text)
        code = blank_literals(text[: cut.start()] if cut else text)
        if "notify_waiters(" not in code:
            continue
        lines = code.splitlines()
        rel = path.relative_to(root).as_posix()
        for _what, line in production_matches(code, NOTIFIED):
            if not any(".enable()" in later for later in lines[line : line + NOTIFY_ENABLE_LINES]):
                problems.append(
                    f"notify-order: `.notified()` at {rel}:{line} is not enabled before the "
                    "condition is checked"
                )
    return problems


def check_temporal_arith(root: Path) -> list[str]:
    problems = []
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if rel.startswith(TEMPORAL_HOME):
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        found: dict[str, list[int]] = {}
        for spelling, line in production_matches(text, TEMPORAL_ARITH):
            found.setdefault(re.sub(r"\s+", "", spelling), []).append(line)
        for spelling, lines in found.items():
            allowed = TEMPORAL_ALLOWLIST.get((rel, spelling), (0, ""))[0]
            if len(lines) > allowed:
                where = ", ".join(f"{rel}:{line}" for line in lines)
                problems.append(
                    f"temporal-arith: `{spelling}(` at {where} reads or moves a date or time "
                    "outside uni_common::datetime"
                )
    return problems


def check_raw_seconds(root: Path) -> list[str]:
    problems = []
    for rel, code in binding_files(root):
        for name, line in production_matches(code, RAW_SECONDS):
            if name.startswith("try_") and rel == RAW_SECONDS_FILE:
                continue
            problems.append(
                f"raw-seconds: `{name}(` at {rel}:{line} converts seconds outside "
                "convert::duration_from_seconds"
            )
    return problems


def impl_block(text: str, start: int) -> str:
    """The text of the `{ .. }` block that follows `start`, braces balanced.

    Character and string literals holding braces would confuse the count; an
    `ExecutionPlan` impl holds none in practice, and a miscount can only make
    the block longer (a false pass is then caught by the meter check)."""
    open_at = text.find("{", start)
    if open_at < 0:
        return ""
    depth = 0
    for i in range(open_at, len(text)):
        c = text[i]
        if c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return text[open_at : i + 1]
    return text[open_at:]


def check_metered_operators(root: Path) -> list[str]:
    problems = []
    for path in source_files(root):
        text = path.read_text(encoding="utf-8", errors="replace")
        rel = path.relative_to(root).as_posix()
        cut = TEST_MOD.search(text)
        prod = text[: cut.start()] if cut else text
        impls = []
        for m in EXEC_IMPL.finditer(prod):
            line_start = prod.rfind("\n", 0, m.start()) + 1
            if "//" in prod[line_start : m.start()]:
                continue
            impls.append((m.group(1), prod.count("\n", 0, m.start()) + 1, m.end()))
        uses_meter = any(METER_CTOR in line.split("//")[0] for line in prod.splitlines())
        for name, line, end in impls:
            if (rel, name) in METERED_ALLOWLIST:
                continue
            if "fn metrics(" not in impl_block(prod, end):
                problems.append(
                    f"metered-operator: `{name}` ({rel}:{line}) implements ExecutionPlan "
                    "without `fn metrics(`"
                )
            if not uses_meter:
                problems.append(
                    f"metered-operator: `{name}` ({rel}:{line}) is in a file that builds no "
                    f"`{METER_CTOR}`"
                )
    return problems


def read_registry(path: Path) -> dict[str, str]:
    reg: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name, kind = line.split()
        reg[name] = kind
    return reg


def check_failpoint_registry(root: Path, registry: Path) -> list[str]:
    reg = read_registry(registry)
    found: dict[str, list[tuple[bool, str]]] = {}
    for path in source_files(root):
        text = path.read_text(encoding="utf-8", errors="replace")
        for name, closure, line in failpoints_in(text):
            found.setdefault(name, []).append((closure, f"{path.relative_to(root)}:{line}"))
    problems = []
    for name, sites in sorted(found.items()):
        where = sites[0][1]
        if name not in reg:
            problems.append(f"failpoint-registry: `{name}` ({where}) is not in {registry}")
            continue
        forms = {c for c, _ in sites}
        if len(forms) > 1:
            problems.append(f"failpoint-registry: `{name}` is used with and without a closure")
        elif (reg[name] != "bare") != forms.pop():
            problems.append(
                f"failpoint-registry: `{name}` ({where}) is listed as {reg[name]!r}, "
                "which does not match its macro form"
            )
    for name in sorted(set(reg) - set(found)):
        problems.append(f"failpoint-registry: `{name}` is listed but no longer in source")
    return problems


def read_exhaustive(path: Path) -> list[tuple[str, str, str]]:
    """(file, function, reason) per line `file fn -- reason`."""
    out = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        head, sep, reason = line.partition(" -- ")
        parts = head.split()
        if len(parts) != 2 or not sep or not reason.strip():
            raise SystemExit(f"{path}: malformed line (want `file fn -- reason`): {raw!r}")
        out.append((parts[0], parts[1], reason.strip()))
    return out


def check_exhaustive_match(root: Path, listing: Path) -> list[str]:
    problems = []
    for rel, name, _reason in read_exhaustive(listing):
        path = root / rel
        if not path.is_file():
            problems.append(f"exhaustive-match: {rel} (listed for `{name}`) does not exist")
            continue
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        decl = re.compile(rf"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+{re.escape(name)}\s*[<(]")
        sites = [i for i, line in enumerate(lines) if decl.match(line)]
        if not sites:
            problems.append(f"exhaustive-match: `{name}` is no longer defined in {rel}")
            continue
        for i in sites:
            # The attributes and doc comments directly above the function.
            j = i - 1
            attrs = []
            while j >= 0 and lines[j].strip().startswith(("#[", "///", "//")):
                attrs.append(lines[j].strip())
                j -= 1
            if DENY_WILDCARD not in attrs:
                problems.append(
                    f"exhaustive-match: `{name}` ({rel}:{i + 1}) lacks {DENY_WILDCARD}"
                )
    return problems


# ---------------------------------------------------------------------------
# consumed-inputs: every input is consumed by name or refused.
# ---------------------------------------------------------------------------

CONSUMED = Path("scripts/ci/consumed_inputs.txt")
CONSUMED_KINDS = {"destructure", "ignore", "pending", "options", "live", "dead"}
# A `pending` or `dead` entry names the issue that resolves it, as `#123`.
OWNER_ISSUE = re.compile(r"#\d+\b")
OPTION_MAP_CTOR = re.compile(r"\bOptionMap::(?:from_value|from_map|from_owned|from_json|from_json_map)\s*\(")
RAW_KEY_READ = re.compile(r"\.(?:get|contains_key|remove)\s*\(\s*\"([^\"]*)\"")
RETURN_OK = re.compile(r"\breturn\s+Ok\s*\(")


def read_consumed(path: Path) -> list[tuple[str, list[str], str, int]]:
    """(kind, fields, reason, line) per line `kind field.. -- reason`."""
    out = []
    for n, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        head, sep, reason = line.partition(" -- ")
        parts = head.split()
        arity = {"destructure": 4, "ignore": 4, "pending": 4, "options": 3, "live": 3, "dead": 2}
        if (
            not sep
            or not reason.strip()
            or not parts
            or parts[0] not in CONSUMED_KINDS
            or len(parts) != arity[parts[0]]
        ):
            raise SystemExit(
                f"{path}:{n}: malformed line (want one of `destructure FILE FN STRUCT`, "
                "`ignore FILE FN STRUCT.FIELD`, `pending FILE FN STRUCT`, `options FILE FN`, "
                f"`live FILE STRUCT`, `dead STRUCT.FIELD`, each ending ` -- reason`): {raw!r}"
            )
        out.append((parts[0], parts[1:], reason.strip(), n))
    return out


# A comment, a string (plain, byte or raw) or a char literal. A lifetime (`'a`)
# does not match: a char literal closes after one character or escape.
LITERAL = re.compile(
    r"//[^\n]*"
    r"|/\*.*?\*/"
    r"|(?<![\w])b?r(#*)\".*?\"\1"
    r"|b?\"(?:\\.|[^\"\\])*\""
    r"|b?'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]+\}|.)|[^\\'\n])'",
    re.S,
)


def blank_literals(text: str) -> str:
    """`text` with comments and string/char literals replaced by spaces.

    Offsets and line numbers are kept, so a brace or a pattern inside a
    literal or a comment never counts."""
    return LITERAL.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), text)


def block_end(text: str, open_at: int) -> int:
    """Index just past the `}` closing the `{` at `open_at` (literals blanked)."""
    depth = 0
    for i in range(open_at, len(text)):
        c = text[i]
        if c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return i + 1
    return len(text)


def fn_bodies(code: str, name: str) -> list[tuple[int, int]]:
    """(start, end) of the body of every `fn name` in `code` (blanked text)."""
    out = []
    for m in re.finditer(rf"\bfn\s+{re.escape(name)}\s*[<(]", code):
        # The body is the first `{` at paren/angle depth 0 after the signature.
        depth = 0
        i = m.end() - 1
        while i < len(code):
            c = code[i]
            if c in "(<[":
                depth += 1
            elif c in ")>]":
                # `->` is not a closing angle bracket.
                if not (c == ">" and code[i - 1] == "-"):
                    depth -= 1
            elif c == ";" and depth == 0:
                break  # a declaration without a body
            elif c == "{" and depth == 0:
                out.append((i, block_end(code, i)))
                break
            i += 1
    return out


def fn_bodies_for(code: str, spec: str) -> list[tuple[int, int]]:
    """Bodies of `fn` named by `spec`: `name`, or `Type::name` for the methods
    named `name` inside `impl Type` / `impl Trait for Type` blocks only."""
    owner, sep, name = spec.rpartition("::")
    if not sep:
        return fn_bodies(code, name)
    impl = re.compile(
        rf"\bimpl(?:<[^{{]*?>)?\s+(?:[\w:]+(?:<[^{{]*?>)?\s+for\s+)?{re.escape(owner)}\b[^{{;]*\{{"
    )
    out = []
    for m in impl.finditer(code):
        start, end = m.end() - 1, block_end(code, m.end() - 1)
        out += [(s + start, e + start) for s, e in fn_bodies(code[start:end], name)]
    return out


def struct_patterns(body: str, struct: str) -> list[tuple[int, str]]:
    """(offset, field list) of every `Struct { .. }` in `body` used as a pattern.

    A pattern is followed (past closing parens) by `=` (a `let`), `=>`, `|`
    or `if` (a match arm), or `:` (a parameter); a struct literal is not."""
    out = []
    for m in re.finditer(rf"(?<![\w:])(?:[\w]+::)*{re.escape(struct)}\s*\{{", body):
        open_at = m.end() - 1
        end = block_end(body, open_at)
        rest = body[end:].lstrip()
        while rest.startswith(")"):
            rest = rest[1:].lstrip()
        is_pattern = (
            (rest.startswith("=") and not rest.startswith("=="))
            or rest.startswith("|")
            or re.match(r"if\b", rest)
            or (rest.startswith(":") and not rest.startswith("::"))
        )
        if is_pattern:
            out.append((m.start(), body[open_at + 1 : end - 1]))
    return out


def split_top(fields: str) -> list[str]:
    parts, depth, cur = [], 0, []
    for c in fields:
        if c in "([{<":
            depth += 1
        elif c in ")]}>":
            depth -= 1
        if c == "," and depth == 0:
            parts.append("".join(cur).strip())
            cur = []
        else:
            cur.append(c)
    parts.append("".join(cur).strip())
    return [p for p in parts if p]


def pattern_problems(fields: str, ignored: set[str]) -> list[str]:
    """What hides a field in one struct pattern: `..`, `field: _`, `field: _x`."""
    out = []
    for item in split_top(fields):
        if item == "..":
            out.append("uses `..`")
            continue
        name, colon, pat = item.partition(":")
        name = name.replace("ref ", "").replace("mut ", "").strip()
        pat = pat.strip()
        if colon and re.fullmatch(r"_\w*", pat) and name not in ignored:
            out.append(f"binds `{name}` to `{pat}`")
        elif not colon and name.startswith("_") and name not in ignored:
            out.append(f"binds `{name}`")
    return out


def check_destructure(root: Path, entries) -> list[str]:
    problems = []
    ignores: dict[tuple[str, str, str], set[str]] = {}
    for kind, fields, _reason, _n in entries:
        if kind == "ignore":
            rel, fn, sf = fields
            struct, _, field = sf.partition(".")
            ignores.setdefault((rel, fn, struct), set()).add(field)
    for kind, fields, reason, n in entries:
        if kind not in ("destructure", "pending"):
            continue
        rel, fn, struct = fields
        path = root / rel
        if not path.is_file():
            problems.append(f"consumed-inputs: {rel} (listed for `{fn}`) does not exist")
            continue
        code = blank_literals(path.read_text(encoding="utf-8", errors="replace"))
        bodies = fn_bodies_for(code, fn)
        if not bodies:
            problems.append(f"consumed-inputs: `{fn}` is no longer defined in {rel}")
            continue
        if kind == "pending":
            if not OWNER_ISSUE.search(reason):
                problems.append(
                    f"consumed-inputs: pending entry for `{fn}` / `{struct}` (line {n}) must "
                    "name the issue (#N) that makes it exhaustive"
                )
            if not re.search(rf"\b{re.escape(struct)}\b", code):
                problems.append(f"consumed-inputs: `{struct}` no longer appears in {rel}")
        pats = [
            (code.count("\n", 0, start + off) + 1, f)
            for start, end in bodies
            for off, f in struct_patterns(code[start:end], struct)
        ]
        allowed = ignores.get((rel, fn, struct), set())
        if kind == "pending":
            # A pending site whose every pattern already names every field
            # has been fixed: keeping it `pending` would leave it unguarded,
            # since a pending entry is never checked for regressions.
            if pats and not any(pattern_problems(f, allowed) for _line, f in pats):
                problems.append(
                    f"consumed-inputs: pending entry for `{fn}` / `{struct}` (line {n}) is "
                    f"already exhaustive ({rel}:{pats[0][0]}); make it a `destructure` entry "
                    "so the rule guards it"
                )
            continue
        if not pats:
            line = code.count("\n", 0, bodies[0][0]) + 1
            problems.append(
                f"consumed-inputs: `{fn}` ({rel}:{line}) does not destructure `{struct}` "
                f"(want `let {struct} {{ field, .. every field }} = ..` with no `..`)"
            )
            continue
        for line, f in pats:
            for what in pattern_problems(f, allowed):
                problems.append(
                    f"consumed-inputs: `{fn}` ({rel}:{line}) destructures `{struct}` but {what}; "
                    "name every field, or list it with `ignore` and a reason"
                )
    return problems


def check_option_maps(root: Path, entries) -> list[str]:
    problems = []
    for kind, fields, _reason, _n in entries:
        if kind != "options":
            continue
        rel, fn = fields
        path = root / rel
        if not path.is_file():
            problems.append(f"consumed-inputs: {rel} (listed for `{fn}`) does not exist")
            continue
        raw = path.read_text(encoding="utf-8", errors="replace")
        code = blank_literals(raw)
        bodies = fn_bodies_for(code, fn)
        if not bodies:
            problems.append(f"consumed-inputs: `{fn}` is no longer defined in {rel}")
            continue
        for start, end in bodies:
            body = code[start:end]
            raw_body = raw[start:end]
            line = code.count("\n", 0, start) + 1
            where = f"`{fn}` ({rel}:{line})"
            if not OPTION_MAP_CTOR.search(body):
                problems.append(f"consumed-inputs: {where} builds no `OptionMap`")
                continue
            finish = body.find(".finish()")
            if finish < 0:
                problems.append(f"consumed-inputs: {where} never calls `.finish()` on its OptionMap")
                continue
            for m in RETURN_OK.finditer(body, 0, finish):
                at = code.count("\n", 0, start + m.start()) + 1
                problems.append(
                    f"consumed-inputs: {where} returns Ok at {rel}:{at} before `.finish()`, "
                    "accepting keys nobody read"
                )
            # String literals are blanked in `body`; read them from the raw text.
            for m in RAW_KEY_READ.finditer(raw_body):
                if body[m.start() : m.start() + 1] != ".":
                    continue  # inside a comment or a literal
                at = code.count("\n", 0, start + m.start()) + 1
                problems.append(
                    f"consumed-inputs: {where} reads key \"{m.group(1)}\" at {rel}:{at} "
                    "directly; take it from the OptionMap so `finish()` knows it was read"
                )
    return problems


def production_text(root: Path) -> dict[str, str]:
    """Blanked production text of every Rust file under crates/."""
    out = {}
    base = root / "crates"
    if not base.is_dir():
        return out
    for path in base.rglob("*.rs"):
        rel = path.relative_to(root).parts
        if any(part in SKIP_DIRS for part in rel[:-1]):
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        cut = TEST_MOD.search(text)
        out[path.relative_to(root).as_posix()] = blank_literals(text[: cut.start()] if cut else text)
    return out


def struct_fields(code: str, struct: str) -> tuple[list[tuple[str, bool]], tuple[int, int]] | None:
    """([(field, deprecated)], body span) of `pub struct Struct { .. }`."""
    m = re.search(rf"\bpub\s+struct\s+{re.escape(struct)}\b[^{{;]*\{{", code)
    if not m:
        return None
    end = block_end(code, m.end() - 1)
    body = code[m.end() : end - 1]
    fields = []
    pending_attrs: list[str] = []
    depth = 0
    for line in body.splitlines():
        s = line.strip()
        if depth == 0 and s.startswith("#["):
            pending_attrs.append(s)
        fm = re.match(r"pub(?:\([^)]*\))?\s+(\w+)\s*:", s) if depth == 0 else None
        if fm:
            fields.append((fm.group(1), any(a.startswith("#[deprecated") for a in pending_attrs)))
            pending_attrs = []
        elif depth == 0 and s and not s.startswith(("#", "///", "//")):
            pending_attrs = []
        depth += s.count("(") + s.count("[") + s.count("{") - s.count(")") - s.count("]") - s.count("}")
        depth = max(depth, 0)
    return fields, (m.start(), end)


# Traits whose impls touch every field mechanically; a read there is not use.
MECHANICAL_TRAITS = {"Debug", "Display", "Clone", "PartialEq", "Eq", "Hash", "Default",
                     "Serialize", "Deserialize", "PartialOrd", "Ord"}


def impl_spans(files: dict[str, str], struct: str):
    """(file, start, end, trait-or-None) of every impl block for `struct`."""
    pat = re.compile(
        rf"\bimpl(?:<[^{{]*?>)?\s+(?:([\w:]+)(?:<[^{{]*?>)?\s+for\s+)?{re.escape(struct)}\b[^{{;]*\{{"
    )
    for rel, code in files.items():
        if struct not in code:
            continue
        for m in pat.finditer(code):
            trait = m.group(1).split("::")[-1] if m.group(1) else None
            yield rel, m.start(), block_end(code, m.end() - 1), trait


def enclosing_fn(code: str, start: int, at: int) -> str | None:
    """The last `fn name` declared between `start` and `at`."""
    names = re.findall(r"\bfn\s+(\w+)", code[start:at])
    return names[-1] if names else None


# `.name` not followed by `(` (a method call) or by `=` (an assignment).
FIELD_READ = re.compile(r"\.([A-Za-z_]\w*)\b(?!\s*(?:=[^=]|\())")
METHOD_CALL = re.compile(r"(?:\.|::)([A-Za-z_]\w*)\s*(?:::<[^>]*>\s*)?\(")


def check_liveness(root: Path, entries) -> list[str]:
    problems = []
    lives = [(tuple(f), n) for k, f, _r, n in entries if k == "live"]
    dead = {tuple(f[0].split(".", 1)): (r, n) for k, f, r, n in entries if k == "dead"}
    if not lives and not dead:
        return problems
    files = production_text(root)
    reads: dict[str, list[tuple[str, int]]] = {}
    called: set[str] = set()
    for rel, code in files.items():
        for m in FIELD_READ.finditer(code):
            reads.setdefault(m.group(1), []).append((rel, m.start()))
        called.update(METHOD_CALL.findall(code))
    seen_dead: set[tuple[str, str]] = set()
    for (rel, struct), _n in lives:
        code = files.get(rel)
        if code is None:
            problems.append(f"consumed-inputs: {rel} (listed for `{struct}`) does not exist")
            continue
        parsed = struct_fields(code, struct)
        if parsed is None:
            problems.append(f"consumed-inputs: `pub struct {struct}` is no longer in {rel}")
            continue
        flist, (def_start, def_end) = parsed
        impls = list(impl_spans(files, struct))
        for field, deprecated in flist:
            key = (struct, field)
            live_at = None
            for frel, at in reads.get(field, []):
                if frel == rel and def_start <= at < def_end:
                    continue
                inside = [s for s in impls if s[0] == frel and s[1] <= at < s[2]]
                if inside:
                    _f, start, _e, trait = inside[0]
                    if trait in MECHANICAL_TRAITS:
                        continue
                    if trait is None:
                        # A read inside the struct's own method is use only if
                        # that method is called somewhere.
                        method = enclosing_fn(files[frel], start, at)
                        if method is None or method not in called:
                            continue
                live_at = f"{frel}:{files[frel].count(chr(10), 0, at) + 1}"
                break
            if key in dead:
                seen_dead.add(key)
                if live_at:
                    problems.append(
                        f"consumed-inputs: `{struct}.{field}` is listed as dead (line "
                        f"{dead[key][1]}) but is read at {live_at}; remove its `dead` entry"
                    )
                elif not OWNER_ISSUE.search(dead[key][0]):
                    problems.append(
                        f"consumed-inputs: dead entry `{struct}.{field}` (line {dead[key][1]}) "
                        "must name the issue (#N) that removes or wires it"
                    )
                continue
            if live_at is None and not deprecated:
                problems.append(
                    f"consumed-inputs: `{struct}.{field}` ({rel}) is never read outside its "
                    "definition, its own uncalled methods and mechanical trait impls: wire it "
                    "in, deprecate it, or list it as `dead` with its owner"
                )
    for key in sorted(set(dead) - seen_dead):
        problems.append(
            f"consumed-inputs: dead entry `{key[0]}.{key[1]}` names no field of a `live` struct"
        )
    return problems


def check_consumed_inputs(root: Path, listing: Path) -> list[str]:
    entries = read_consumed(listing)
    return (
        check_destructure(root, entries)
        + check_option_maps(root, entries)
        + check_liveness(root, entries)
    )


# The result of an awaited fallible call, discarded or replaced. Each pattern
# is matched against code with comments and literals blanked.
_ABSENT = (
    r"(?:Ok\s*\(\s*)?(?:false|true|None|0(?:\.0)?|\(\)|(?:\w+::)*Null|vec!\s*\[\s*\]"
    r"|(?:\w+::)+(?:new|default)\s*\(\s*\)|continue|break)\s*\)?"
)
SWALLOWS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        ".await.{}(..)",
        re.compile(
            r"\.await\s*\.(unwrap_or_default|unwrap_or_else(?=\s*\(\s*\|\s*_)|unwrap_or(?=\s*\()"
            r"|ok|is_ok_and|is_ok|is_err_and|is_err|map_or_else|map_or)\s*\("
            r"(?!\s*\|\s*_\w*\s*\|\s*(?:Err|panic!)\s*[({])"
        ),
    ),
    (
        "{} = ...await",
        re.compile(r"((?:\bif|\bwhile|&&)\s+let\s+Ok|\blet\s+Ok)\s*\([^=;]{0,80}=[^;{]{0,400}?\.await\b(?!\s*\?)"),
    ),
    ("{} = ...await;", re.compile(r"\b(let\s+_)\s*=(?![^;]*\?\s*;)[^;{]{0,400}?\.await\s*;")),
    (
        "{} => absent",
        re.compile(
            r"\b(Err\(_\w*\))\s*=>\s*(?:\{\s*)?(?:return\s+)?" + _ABSENT + r"\s*[,;}\n]"
        ),
    ),
    (
        "{} => log and absent",
        re.compile(
            r"\b(Err\(\w+\))\s*=>\s*\{\s*(?:(?:tracing|log)::)?(?:error|warn|info|debug|trace)!"
            r"\s*\([^;]*\);\s*(?:return\s+)?" + _ABSENT + r"\s*;?\s*\}"
        ),
    ),
    (
        "{} = ..load..await => log",
        re.compile(
            r"\b(if\s+let\s+Err\(\w+\))\s*=\s*[^;{]*\b(?:re)?(?:load|build|read|warm)_\w+\s*\("
            r"[^;{]*\.await\s*\{\s*(?:(?:tracing|log)::)?(?:error|warn|info|debug|trace)!"
            r"\s*\([^;]*?\)\s*;?\s*\}"
        ),
    ),
    (
        "{} = ..decode(..)",
        re.compile(r"\b(let\s+Ok)\s*\([^=;]{0,120}=\s*(?:\w+::)*cypher_value_codec::decode\("),
    ),
)
# Conformance-suite harnesses: a failure there ends the scenario.
SWALLOW_SKIP = ("crates/uni-tck/", "crates/uni-locy-tck/")

# (path, function) -> (allowed occurrences, reason).
SWALLOW_ALLOWLIST: dict[tuple[str, str], tuple[int, str]] = {
    ("bindings/uni-db/src/convert.rs", "number_from_py"): (
        1,
        "not an int: read as a float next, whose own failure decides",
    ),
    ("crates/uni/src/api/bulk_events.rs", "announce"): (
        1,
        "a load already durable, whose trigger registry cannot be read: logged, and "
        "CDC still gets it",
    ),
    ("crates/uni/src/api/mod.rs", "track_task_with_scratch_claim"): (
        1,
        "waits for a task's end; the task reports its own errors",
    ),
    ("crates/uni/src/api/tx_gate.rs", "begin_commit"): (
        1,
        "a bounded wait; running out is refused with CommitTimeout",
    ),
    ("crates/uni/src/api/wal_recovery.rs", "deliver_recovered_commits"): (
        1,
        "commits already durable, as for `announce`",
    ),
    ("crates/uni/src/api/writer_lock.rs", "release_blocking"): (
        1,
        "a release that times out: logged, and the lease lapses on its own",
    ),
    ("crates/uni-store/src/lease.rs", "release"): (
        2,
        "a release that fails: the lease lapses on its own",
    ),
    ("crates/uni-store/src/location.rs", "probe_layout"): (
        1,
        "only decides whether to print a hint; credentials scoped to the prefix may "
        "not list the bucket root",
    ),
    ("crates/uni-store/src/fork/recovery.rs", "delete_all_branches"): (
        1,
        "names the blocking tags in a warning about a delete that already counts as "
        "failed",
    ),
    ("crates/uni-store/src/fork/registry.rs", "wait_holders_drained"): (
        1,
        "a bounded wait; the count is read again after it",
    ),
    ("crates/uni-store/src/fork/registry.rs", "put_registry_once"): (
        2,
        "re-reads the object after a lost swap; unreadable, the swap stays lost",
    ),
    ("crates/uni-store/src/runtime/flush_coordinator.rs", "wait_for_flushes"): (
        1,
        "a bounded wait; the count is read again after it",
    ),
    ("crates/uni-store/src/runtime/flush_coordinator.rs", "shutdown"): (
        2,
        "waits for tasks to end; their failures are recorded by the coordinator",
    ),
    ("crates/uni-store/src/runtime/property_manager.rs", "get_batch_vertex_props"): (
        1,
        "the only error is a label the schema does not declare, which has no table",
    ),
    ("crates/uni-store/src/runtime/publish_sequencer.rs", "wait_released"): (
        1,
        "answers whether the wait finished within its bound",
    ),
    ("crates/uni-store/src/runtime/wal.rs", "wait_for_pending_seals"): (
        1,
        "waits for a seal in this process; its sender dropping ends the wait too",
    ),
    ("crates/uni-store/src/runtime/wal.rs", "truncate_before"): (
        1,
        "a corrupt segment is kept (`false` means do not delete)",
    ),
    ("crates/uni-store/src/runtime/writer.rs", "merge_replayed_edge_crdts"): (
        1,
        "the stored state was read; it does not decode, so it holds nothing to merge, and "
        "refusing would leave the database unopenable; logged as an error",
    ),
    ("crates/uni-store/src/runtime/writer.rs", "restore_for"): (
        1,
        "waits for a CSR compaction to end; the reset that follows discards its result",
    ),
    ("crates/uni-store/src/snapshot/backup.rs", "copy_object"): (
        1,
        "aborts an upload whose error is returned",
    ),
    ("crates/uni-store/src/snapshot/manager.rs", "latest_unusable"): (
        1,
        "names the manifests that can be read, in an error",
    ),
    ("crates/uni-store/src/snapshot/manager.rs", "put_expecting_once"): (
        2,
        "as `put_registry_once`: unreadable, the fence trips",
    ),
    ("crates/uni-store/src/storage/adjacency_manager.rs", "source_version"): (
        2,
        "`None` means unknown, and every caller treats it as stale",
    ),
    ("crates/uni-store/src/storage/bulk_gate.rs", "wait_open"): (
        1,
        "`None` answers that the gate stayed closed for the whole bound",
    ),
    (
        "crates/uni-store/src/storage/index_manager.rs",
        "reconcile_index_artifacts",
    ): (
        1,
        "the indexes are saved as STALE first, which keeps the planner off them; logged",
    ),
    ("crates/uni-store/src/storage/index_manager.rs", "built_row_count"): (
        1,
        "the build stands without its count, which only the growth trigger reads; "
        "logged",
    ),
    ("crates/uni-store/src/storage/index_rebuild.rs", "start_background_worker"): (
        1,
        "saves the queue at shutdown; the next open finds the pending builds in the "
        "catalog",
    ),
    ("crates/uni-store/src/storage/index_rebuild.rs", "get_label_row_count"): (
        1,
        "as `built_row_count`: the earlier count is kept; logged",
    ),
    ("crates/uni-store/src/storage/read_cut.rs", "wait"): (
        1,
        "a bounded wait for an earlier stream; logged",
    ),
    ("crates/uni-store/src/storage/repairs.rs", "refill_staging_labels"): (
        2,
        "rows that cannot be copied are tried again at the next open, as in "
        "`recover_label_backfills`; an index that cannot be built is recorded as such; "
        "both logged",
    ),
    ("crates/uni-store/src/storage/manager.rs", "recover_label_backfills"): (
        1,
        "the marker is kept, so the next open retries the backfill; logged",
    ),
    ("crates/uni-store/src/storage/manager.rs", "start_background_compaction"): (
        1,
        "waits for a running pass at shutdown",
    ),
    ("crates/uni-store/src/storage/manager.rs", "try_optimize_table"): (
        1,
        "`None` says the optimize did not run, apart from `Some` of an empty report; "
        "logged",
    ),
    ("crates/uni-query/src/query/df_graph/edge_source_scan.rs", "execute"): (
        1,
        "a row count that only picks the scan strategy; unknown keeps the lookup",
    ),
    ("crates/uni-query/src/query/df_graph/endpoint_hydrate.rs", "column_is_list"): (
        1,
        "picks a code path; the read that follows reports the same failure",
    ),
    ("crates/uni-query/src/query/df_graph/locy_explain.rs", "all_entries"): (
        1,
        "a poisoned lock: the evaluation that held it panicked",
    ),
    ("crates/uni-query/src/query/df_graph/locy_explain.rs", "entries_for_rule"): (
        1,
        "as `all_entries`",
    ),
    ("crates/uni-query/src/query/df_graph/scan.rs", "cached_table_rows"): (
        1,
        "a row count that only picks the scan strategy; 0 means unknown",
    ),
    ("crates/uni-query/src/query/df_graph/scan.rs", "prefetch_vids_columnar"): (
        1,
        "as `cached_table_rows`",
    ),
    ("crates/uni-query/src/query/df_graph/search_procedures.rs", "sparse_rerank"): (
        1,
        "a stored vector with a non-finite weight has no score to add",
    ),
    (
        "crates/uni-query/src/query/df_graph/search_procedures.rs",
        "hybrid_head_for_query",
    ): (
        2,
        "`None` makes the caller return the per-task resolver's error",
    ),
    ("crates/uni-query-functions/src/df_expr.rs", "is_decodable_cypher_value"): (
        1,
        "the question is whether it decodes",
    ),
    ("crates/uni-query-functions/src/df_udfs.rs", "try_fast_compare"): (
        1,
        "`None` leaves the comparison to the slow path, which reports the failure",
    ),
    ("crates/uni-plugin/src/convert.rs", "cast_exact"): (
        1,
        "finds the first row that does not convert, for the error message",
    ),
    ("crates/uni-plugin/src/traits/background.rs", "next_after"): (
        1,
        "a persisted schedule that no longer parses is never due; logged",
    ),
    ("crates/uni-plugin-host/src/cdc_runtime.rs", "flush"): (
        1,
        "waits for the runtime task; its sender dropping ends the wait too",
    ),
    ("crates/uni-plugin-host/src/cdc_runtime.rs", "send"): (
        1,
        "answers whether the runtime still listens",
    ),
    ("crates/uni-plugin-host/src/cdc_runtime.rs", "finish"): (
        1,
        "a runtime that has stopped needs no end marker",
    ),
    ("crates/uni-plugin-host/src/cdc_runtime.rs", "start_stream"): (
        1,
        "a provider whose checkpoint cannot be read is not started; logged",
    ),
    ("crates/uni-plugin-host/src/scheduler.rs", "run_job"): (
        1,
        "waits for a cancelled body to end; the outcome is recorded",
    ),
    ("crates/uni-plugin-host/src/triggers.rs", "dispatch_after"): (
        1,
        "the commit is durable; the trigger that missed it is logged",
    ),
    ("crates/uni-plugin-host/src/triggers.rs", "load_from_sidecar"): (
        1,
        "a persisted deferral that does not decode cannot be replayed; logged",
    ),
    ("crates/uni-plugin-host/src/triggers.rs", "encode_rows"): (
        1,
        "a deferral that does not encode stays in memory; logged",
    ),
    ("crates/uni-cypher/src/ast.rs", "to_value"): (
        1,
        "a bytes literal the parser itself encoded; logged",
    ),
    ("crates/uni-common/src/core/schema.rs", "save_once"): (
        2,
        "as `put_registry_once`: unreadable, the save fails",
    ),
    ("crates/uni-bulk/src/bulk.rs", "publish_events"): (
        1,
        "a delivery task that ended without answering is `Interrupted`, and delivered "
        "again",
    ),
    ("crates/uni-bulk/src/events.rs", "open"): (
        4,
        "a reader that is gone needs neither rows nor an end marker",
    ),
    ("crates/uni-bulk/src/flush_intent.rs", "roll_back_visible"): (
        1,
        "`true` (the table may exist) counts the failed rollback as a failure",
    ),
}

# Traits an implementor or wrapper must not be able to forget part of.
SILENT_DEFAULT_TRAITS: dict[str, tuple[str, ...]] = {
    "crates/uni-store/src/backend/traits.rs": ("StorageBackend",),
    "crates/uni-store/src/backend/branching.rs": ("ForkBranching",),
    "crates/uni-query/src/query/df_graph/locy_traits.rs": (
        "DerivedFactSource",
        "LocyExecutionContext",
    ),
}
# (trait, method) -> why its default does not refuse.
SILENT_DEFAULT_ALLOWLIST: dict[tuple[str, str], str] = {
    ("DerivedFactSource", "params"): (
        "hands over none, so each `$name` is refused as `ParameterMissing`, by name"
    ),
    ("StorageBackend", "filter_batch"): (
        "evaluates the filter, and fails on one it cannot"
    ),
    ("StorageBackend", "stage_append"): (
        "writes visibly and says so (`StagedAppend::is_pending`)"
    ),
    ("StorageBackend", "cache_usage"): "`None` reports that no cache is measured",
    ("StorageBackend", "branching"): (
        "`None` makes forks unavailable, not unisolated"
    ),
    ("LocyExecutionContext", "notice"): (
        "the default logs; a required method would break the public trait"
    ),
    ("StorageBackend", "recover_staging"): "deprecated; there is nothing to do for any backend",
    ("StorageBackend", "supports_vector_search"): "`false` refuses the search",
    ("StorageBackend", "supports_full_text_search"): "`false` refuses the search",
    ("StorageBackend", "supports_scalar_index"): "`false` refuses the index",
    ("StorageBackend", "full_text_search_with_unstored"): (
        "runs the search, whose own default refuses, and scores the rest itself"
    ),
    ("ForkBranching", "stages_on_branch"): "`false` makes a fork write visibly and say so",
    ("LocyExecutionContext", "lookup_derived_enriched"): (
        "reads the store, or `lookup_derived`, which is required"
    ),
    ("LocyExecutionContext", "re_evaluate_strata_reusing"): "evaluates everything instead of reusing",
    ("LocyExecutionContext", "re_evaluate_sequenced"): "evaluates everything instead of reusing",
    ("LocyExecutionContext", "reuse_baseline"): "`None` only costs reuse",
    ("LocyExecutionContext", "push_reuse_baseline"): "only costs reuse",
    ("LocyExecutionContext", "pop_reuse_baseline"): "only costs reuse",
}


def swallows_in(code: str) -> list[tuple[str, str, int]]:
    """(function, spelling, line) of every swallowed lookup in blanked code."""
    out = []
    starts = [(m.start(), m.group(1)) for m in re.finditer(r"\bfn\s+(\w+)", code)]
    for shape, pattern in SWALLOWS:
        for m in pattern.finditer(code):
            at = m.start(1)
            owner = next((name for pos, name in reversed(starts) if pos < at), "?")
            spelling = shape.format(" ".join(m.group(1).split()))
            out.append((owner, spelling, code.count("\n", 0, at) + 1))
    return sorted(out, key=lambda hit: hit[2])


def check_swallowed_lookups(root: Path) -> list[str]:
    problems = []
    seen: set[tuple[str, str]] = set()
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if rel.startswith(SWALLOW_SKIP):
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        cut = TEST_MOD.search(text)
        code = blank_literals(text[: cut.start()] if cut else text)
        by_fn: dict[str, list[tuple[str, int]]] = {}
        for owner, spelling, line in swallows_in(code):
            by_fn.setdefault(owner, []).append((spelling, line))
        for owner, hits in by_fn.items():
            seen.add((rel, owner))
            allowed, _reason = SWALLOW_ALLOWLIST.get((rel, owner), (0, ""))
            if len(hits) == allowed:
                continue
            where = ", ".join(f"`{spelling}` at {rel}:{line}" for spelling, line in hits)
            if len(hits) < allowed:
                problems.append(
                    f"swallowed-lookup: the allowlist permits {allowed} in `{owner}` but it "
                    f"holds {len(hits)} ({where}); lower the entry"
                )
            else:
                problems.append(
                    f"swallowed-lookup: {where} in `{owner}` reads a failure as an answer"
                    + (f" (the allowlist permits {allowed})" if allowed else "")
                )
    if root == ROOT:
        problems += [
            f"swallowed-lookup: the allowlist entry for `{owner}` in {rel} matches nothing; "
            "remove it"
            for rel, owner in sorted(set(SWALLOW_ALLOWLIST) - seen)
        ]
    return problems


# The files an open runs through, up to the first statement.
OPEN_PATH_FILES = (
    "crates/uni-bulk/src/endpoint_check.rs",
    "crates/uni-bulk/src/flush_intent.rs",
    "crates/uni-common/src/core/fork.rs",
    "crates/uni-common/src/core/schema.rs",
    "crates/uni-common/src/core/snapshot.rs",
    "crates/uni-common/src/core/stored.rs",
    "crates/uni-plugin-custom/src/",
    "crates/uni-plugin-host/src/persistence.rs",
    "crates/uni-sidecar/src/",
    "crates/uni-store/src/fork/",
    "crates/uni-store/src/lease.rs",
    "crates/uni-store/src/location.rs",
    "crates/uni-store/src/runtime/id_allocator.rs",
    "crates/uni-store/src/runtime/wal.rs",
    "crates/uni-store/src/runtime/wal_lineage.rs",
    "crates/uni-store/src/snapshot/",
    "crates/uni-store/src/storage/index_rebuild.rs",
    "crates/uni-store/src/storage/property_change.rs",
    "crates/uni-store/src/store_utils.rs",
    "crates/uni/src/api/fork.rs",
    "crates/uni/src/api/fork_check.rs",
    "crates/uni/src/api/locy_rule_catalog.rs",
    "crates/uni/src/api/mod.rs",
    "crates/uni/src/api/plugins.rs",
    "crates/uni/src/api/wal_recovery.rs",
)
OPEN_PATH_PANIC = re.compile(
    r"(\.expect\s*\(|\.unwrap\s*\(\s*\)"
    r"|\b(?:panic|unreachable|todo|unimplemented)!\s*[({\[])"
)
# What fails only when another thread panicked while it held the lock.
POISONED = re.compile(
    r"(?:\.(?:lock|read|write|into_inner|wait|wait_while)|\bacquire_(?:read|write))"
    r"\s*\([^()]*\)\s*$"
)
# (path, function) -> (allowed occurrences, why no stored data reaches it).
OPEN_PATH_ALLOWLIST: dict[tuple[str, str], tuple[int, str]] = {
    ("crates/uni/src/api/mod.rs", "temporary"): (1, "creates a directory for a new store"),
    ("crates/uni/src/api/mod.rs", "build_holding"): (3, "constants: a version, a manifest"),
    ("crates/uni/src/api/plugins.rs", "new"): (1, "a constant: the ABI range"),
    ("crates/uni-plugin-custom/src/aggregate.rs", "build_manifest"): (
        1,
        "a constant: the ABI range",
    ),
    ("crates/uni-plugin-custom/src/lib.rs", "manifest_value"): (1, "a constant: the ABI range"),
    ("crates/uni-plugin-custom/src/lib.rs", "new_in_memory"): (
        1,
        "`NullPersistence`, which reads nothing",
    ),
    ("crates/uni-plugin-custom/src/procedures.rs", "build_manifest"): (
        1,
        "a constant: the ABI range",
    ),
    ("crates/uni-common/src/core/schema.rs", "normalize_function_names"): (
        1,
        "takes the character it has just peeked at",
    ),
    ("crates/uni-common/src/core/schema.rs", "next_type_id"): (
        1,
        "out of ids for edge types, which takes 2^31 declarations",
    ),
    ("crates/uni-common/src/core/schema.rs", "validate_identifier"): (
        1,
        "the name was checked not to be empty",
    ),
}


def check_open_path_panics(root: Path) -> list[str]:
    problems = []
    seen: set[tuple[str, str]] = set()
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        if not rel.startswith(OPEN_PATH_FILES):
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        cut = TEST_MOD.search(text)
        code = blank_literals(text[: cut.start()] if cut else text)
        by_fn: dict[str, list[tuple[str, int]]] = {}
        for m in OPEN_PATH_PANIC.finditer(code):
            if m.group(1).startswith(".") and POISONED.search(code[: m.start()]):
                continue
            owner = enclosing_fn(code, 0, m.start()) or "?"
            spelling = "".join(m.group(1).split()).rstrip("({[)")
            by_fn.setdefault(owner, []).append((spelling, code.count("\n", 0, m.start()) + 1))
        for owner, hits in by_fn.items():
            seen.add((rel, owner))
            allowed, _reason = OPEN_PATH_ALLOWLIST.get((rel, owner), (0, ""))
            if len(hits) == allowed:
                continue
            where = ", ".join(f"`{spelling}` at {rel}:{line}" for spelling, line in hits)
            problems.append(
                f"open-path-panic: {where} in `{owner}` can stop an open with a panic"
                + (f" (the allowlist has {allowed})" if allowed else "")
            )
    if root == ROOT:
        problems += [
            f"open-path-panic: the allowlist entry for `{owner}` in {rel} matches nothing; "
            "remove it"
            for rel, owner in sorted(set(OPEN_PATH_ALLOWLIST) - seen)
        ]
    return problems


def check_silent_defaults(root: Path) -> list[str]:
    problems = []
    for rel, traits in SILENT_DEFAULT_TRAITS.items():
        path = root / rel
        if not path.is_file():
            if root == ROOT:
                problems.append(f"silent-default: {rel} does not exist")
            continue
        code = blank_literals(path.read_text(encoding="utf-8", errors="replace"))
        for name in traits:
            decl = re.search(rf"\btrait\s+{name}\b", code)
            if decl is None:
                problems.append(f"silent-default: trait `{name}` is no longer defined in {rel}")
                continue
            open_at = code.find("{", decl.end())
            end = block_end(code, open_at)
            at = open_at + 1
            while (m := re.compile(r"\bfn\s+(\w+)").search(code, at, end)) is not None:
                # The signature ends at the first `;` or `{` outside brackets.
                i, depth = m.end(), 0
                while i < end and (depth or code[i] not in ";{"):
                    depth += {"(": 1, "[": 1, ")": -1, "]": -1}.get(code[i], 0)
                    i += 1
                if code[i] == ";":
                    at = i
                    continue
                at = block_end(code, i)
                refuses = re.search(r"\bbail!|\bErr\s*\(", code[i:at])
                if not refuses and (name, m.group(1)) not in SILENT_DEFAULT_ALLOWLIST:
                    line = code.count("\n", 0, m.start()) + 1
                    problems.append(
                        f"silent-default: `{name}::{m.group(1)}` ({rel}:{line}) has a default "
                        "body that neither refuses nor is allowlisted"
                    )
    return problems


GATED_FEATURE = "failpoints"

# Taking a dotted name apart at its last dot.
NAME_SPLIT = re.compile(r"""(QName::parse\s*\(|\.rsplit_once\s*\(\s*['"]\.['"]\s*\))""")
REGISTERS = "registration: every call resolves through `candidate_splits`"
RULE_NAME = "the module and the name of a Locy rule, not a plugin item"

# path -> (occurrences, reason).
NAME_SPLIT_ALLOWLIST: dict[str, tuple[int, str]] = {
    "crates/uni-plugin/src/qname.rs": (1, "`QName::parse` itself"),
    "crates/uni-plugin-builtin/src/procedures/periodic.rs": (
        2,
        "the name of a job, which the scheduler compares with `same_name`",
    ),
    "crates/uni-plugin-host/src/scheduler_persistence.rs": (
        1,
        "the stored name of a job, which the scheduler compares with `same_name`",
    ),
    "crates/uni-plugin-extism/src/loader.rs": (1, REGISTERS),
    "crates/uni-plugin-wasm/src/loader.rs": (1, REGISTERS),
    "crates/uni-query/src/query/planner.rs": (
        1,
        "the name handed to a replacement scan, which reads it and compares nothing",
    ),
    "crates/uni-query/src/query/df_graph/mutation_common.rs": (1, "the name of a column"),
    "crates/uni-query/src/query/df_graph/locy_assume.rs": (1, RULE_NAME),
    "crates/uni-locy/src/compiler/mod.rs": (1, RULE_NAME),
    "crates/uni-locy/src/names.rs": (1, RULE_NAME),
}


# Adding a duration a caller chose to the present instant, or timing with one.
USER_WAIT = re.compile(
    r"(Instant::now\(\)\s*\+(?!\s*(?:(?:uni_common|crate)::deadline::bounded_wait\("
    r"|(?:std::time::)?Duration::from_|[A-Z][A-Z_]+\b))|tokio::time::interval(?:_at)?\s*\()"
)
REFUSED_AT_OPEN = "the interval is refused at open (`UniConfig::unsupported_option`)"

# path -> (occurrences, reason).
USER_WAIT_ALLOWLIST: dict[str, tuple[int, str]] = {
    "crates/uni/src/api/fork.rs": (1, "`bulk_publish_wait`, a constant outside of tests"),
    "crates/uni/src/api/mod.rs": (2, REFUSED_AT_OPEN + ", and a constant"),
    "crates/uni-fork/src/maintenance.rs": (1, REFUSED_AT_OPEN),
    "crates/uni-store/src/storage/index_rebuild.rs": (1, REFUSED_AT_OPEN),
    "crates/uni-store/src/storage/manager.rs": (1, REFUSED_AT_OPEN),
    "crates/uni-plugin-host/src/scheduler.rs": (1, "`DEFAULT_TICK_INTERVAL`"),
}


def check_counted(
    root: Path, rule: str, pattern: re.Pattern[str], allowlist: dict[str, tuple[int, str]]
) -> list[str]:
    """Every file holds as many matches of `pattern` as `allowlist` says, or none."""
    problems = []
    seen: set[str] = set()
    for path in source_files(root):
        rel = path.relative_to(root).as_posix()
        found = production_matches(path.read_text(encoding="utf-8", errors="replace"), pattern)
        if not found:
            continue
        seen.add(rel)
        allowed = allowlist.get(rel, (0, ""))[0]
        if len(found) != allowed:
            where = ", ".join(f"`{' '.join(text.split())}` at {rel}:{line}" for text, line in found)
            problems.append(f"{rule}: {where}; the allowlist has {allowed}")
    if root == ROOT:
        problems += [
            f"{rule}: the allowlist entry for {rel} matches nothing; remove it"
            for rel in sorted(set(allowlist) - seen)
        ]
    return problems
FAILPOINTS_WORKFLOW = Path(".github/workflows/ci.yml")
NIGHTLY_WORKFLOW = Path(".github/workflows/nightly.yml")
RUNBOOK = Path("docs/local_ci_runbook.md")
# `mod name;`, `mod name {` or `fn name`; a macro's `fn $name` counts too.
MOD_OR_FN = re.compile(r"\bmod\s+(\w+)\s*([;{])|\bfn\s+(\$?\w+)")
ITEM_QUALIFIERS = re.compile(r"(?:pub(?:\s*\([^)]*\))?\s+)?(?:async\s+)?(?:unsafe\s+)?$")
CFG_TERM = re.compile(r'\s*(?:(all|any|not)\s*\(|(\w+)(?:\s*=\s*"([^"]*)")?)')
TEST_ATTR = re.compile(r"(?:\w+\s*::\s*)*test\s*(?:\(|$)")


def cfg_without_feature(expr: str, at: int = 0) -> tuple[bool | None, int]:
    """What `expr` says in a test build without `failpoints`, and where it ends.

    `None` when it depends on something else (`unix`, another feature)."""
    m = CFG_TERM.match(expr, at)
    if not m:
        return None, len(expr)
    at = m.end()
    if not m.group(1):
        if m.group(2) == "feature" and m.group(3) == GATED_FEATURE:
            return False, at
        return (True if m.group(2) == "test" else None), at
    values = []
    while at < len(expr):
        if expr[at] == ")":
            at += 1
            break
        if expr[at] in " \t\n,":
            at += 1
            continue
        value, at = cfg_without_feature(expr, at)
        values.append(value)
    if m.group(1) == "not":
        return (None if values[0] is None else not values[0]), at
    decided = m.group(1) == "any"
    if decided in values:
        return decided, at
    return (None if None in values else not decided), at


def is_gated(attrs: list[str]) -> bool:
    """Whether one of `attrs` compiles its item out without `failpoints`."""
    return any(
        cfg_without_feature(m.group(1))[0] is False
        for m in (re.match(r"cfg\s*\((.*)\)\s*$", a, re.S) for a in attrs)
        if m
    )


def outer_attributes(text: str, code: str, at: int) -> list[str]:
    """The attributes directly above the item whose keyword is at `at`.

    `code` is `text` with its literals blanked, so doc comments between the
    attributes read as space."""
    window = max(0, at - 80)
    at = window + ITEM_QUALIFIERS.search(code[window:at]).start()
    out = []
    while True:
        while at > 0 and code[at - 1].isspace():
            at -= 1
        if at == 0 or code[at - 1] != "]":
            return out
        end, depth, i = at - 1, 0, at - 1
        while i >= 0:
            depth += {"]": 1, "[": -1}.get(code[i], 0)
            if depth == 0:
                break
            i -= 1
        if i < 1 or code[i - 1] != "#":
            return out
        out.append(text[i + 1 : end].strip())
        at = i - 1


def inner_attributes(text: str, code: str) -> list[str]:
    """The file's `#![..]` attributes."""
    out = []
    for m in re.finditer(r"#!\[", code):
        depth, i = 1, m.end()
        while depth and i < len(code):
            depth += {"[": 1, "]": -1}.get(code[i], 0)
            i += 1
        out.append(text[m.end() : i - 1].strip())
    return out


def gated_tests(
    file: Path, mods: list[str], gated: bool, is_root: bool, problems: list[str]
) -> list[tuple[str, bool, Path, int]]:
    """(test path, is ignored, file, line) of every gated test of `file` and
    of the modules it declares. `mods` is its module path."""
    text = file.read_text(encoding="utf-8", errors="replace")
    code = blank_literals(text)
    gated = gated or is_gated(inner_attributes(text, code))
    own_dir = file.parent if is_root or file.name == "mod.rs" else file.parent / file.stem
    out = []
    blocks: list[tuple[int, str, bool]] = []  # (end, name, gated) of each open `mod {`
    for m in MOD_OR_FN.finditer(code):
        while blocks and blocks[-1][0] <= m.start():
            blocks.pop()
        attrs = outer_attributes(text, code, m.start())
        here = gated or any(b[2] for b in blocks) or is_gated(attrs)
        inline = [b[1] for b in blocks]
        line = text.count("\n", 0, m.start()) + 1
        if m.group(3):
            if here and any(TEST_ATTR.match(a) for a in attrs):
                ignored = any(re.match(r"ignore\b", a) for a in attrs)
                out.append(("::".join([*mods, *inline, m.group(3)]), ignored, file, line))
            continue
        name = m.group(1)
        if m.group(2) == "{":
            blocks.append((block_end(code, m.end() - 1), name, here))
            continue
        base = own_dir.joinpath(*inline)
        named = [re.match(r'path\s*=\s*"([^"]*)"', a) for a in attrs]
        paths = [(base if inline else file.parent) / n.group(1) for n in named if n]
        found = next(
            (p for p in paths or [base / f"{name}.rs", base / name / "mod.rs"] if p.is_file()),
            None,
        )
        if found is None:
            problems.append(f"gated-test: cannot find the file of `mod {name};` ({file}:{line})")
            continue
        out += gated_tests(found, [*mods, *inline, name], here, False, problems)
    return out


def failpoint_lanes(path: Path) -> list[tuple[set[str], str | None]]:
    """(packages, `-E` filter) of every `cargo nextest run` in `path` that
    builds with `failpoints`."""
    if not path.is_file():
        return []
    text = re.sub(r"\\\n\s*", " ", path.read_text(encoding="utf-8"))
    out = []
    for m in re.finditer(r"^[^#\n]*?\bcargo nextest run\b(.*)$", text, re.M):
        command = m.group(1)
        if re.search(rf"--features[ =]\S*\b{GATED_FEATURE}\b", command):
            flt = re.search(r"-E '([^']*)'", command)
            out.append((set(re.findall(r"-p (\S+)", command)), flt and flt.group(1)))
    return out


def check_gated_tests(root: Path) -> list[str]:
    problems: list[str] = []
    lanes = failpoint_lanes(root / FAILPOINTS_WORKFLOW)
    if len(lanes) != 1:
        return [
            f"gated-test: {FAILPOINTS_WORKFLOW} has {len(lanes)} `cargo nextest run` commands with "
            f"`--features {GATED_FEATURE}`; the rule reads the filter of exactly one"
        ]
    nightly = failpoint_lanes(root / NIGHTLY_WORKFLOW)
    selects = []
    for packages, flt in lanes + nightly:
        one = re.fullmatch(r"test\(/(.*)/\)", flt or "")
        if not one:
            return [f"gated-test: cannot read the failpoints filter {flt!r}: not `test(/../)`"]
        selects.append((packages, re.compile(one.group(1))))
    copies = [flt for _, flt in failpoint_lanes(root / RUNBOOK)]
    if lanes[0][1] not in copies:
        problems.append(
            f"gated-test: {RUNBOOK} does not run the failpoints filter of {FAILPOINTS_WORKFLOW}: "
            f"{lanes[0][1]}"
        )
    for crate in sorted(p for scan in SCAN_ROOTS for p in (root / scan).glob("*") if p.is_dir()):
        manifest = crate / "Cargo.toml"
        name = manifest.is_file() and re.search(
            r'^name\s*=\s*"([^"]+)"', manifest.read_text(encoding="utf-8"), re.M
        )
        package = name.group(1) if name else crate.name
        if not any(
            f'"{GATED_FEATURE}"' in p.read_text(encoding="utf-8", errors="replace")
            for p in crate.rglob("*.rs")
        ):
            continue
        targets = [crate / "src/lib.rs", crate / "src/main.rs"]
        for pattern in ("src/bin/*.rs", "tests/*.rs", "tests/*/main.rs"):
            targets += sorted(crate.glob(pattern))
        for target in targets:
            if not target.is_file():
                continue
            for test, ignored, file, line in gated_tests(target, [], False, True, problems):
                usable = selects if ignored else selects[:1]
                if not any(package in packages and r.search(test) for packages, r in usable):
                    problems.append(
                        f"gated-test: `{test}` ({file.relative_to(root)}:{line}, package "
                        f"{package}) needs `{GATED_FEATURE}` and no job runs it"
                    )
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--registry", type=Path, default=None)
    parser.add_argument("--exhaustive", type=Path, default=None)
    parser.add_argument("--consumed", type=Path, default=None)
    parser.add_argument("--value-keys", type=Path, default=None)
    parser.add_argument("--answer-bounds", type=Path, default=None)
    parser.add_argument("--value-decode", type=Path, default=None)
    parser.add_argument("--expression-text", type=Path, default=None)
    args = parser.parse_args()
    root = args.root.resolve()
    registry = args.registry or (root / REGISTRY)
    exhaustive = args.exhaustive or (ROOT / EXHAUSTIVE)
    consumed = args.consumed or (ROOT / CONSUMED)
    value_keys = args.value_keys or (ROOT / VALUE_KEY_SITES)
    answer_bounds = args.answer_bounds or (ROOT / ANSWER_BOUNDS)
    value_decode = args.value_decode or (ROOT / VALUE_DECODE_SITES)
    expression_text = args.expression_text or (ROOT / EXPRESSION_TEXT_SITES)
    failpoint_problems = check_failpoint_registry(root, registry)
    construction_problems = check_fresh_construction(root)
    exhaustive_problems = check_exhaustive_match(root, exhaustive)
    crdt_problems = check_crdt_decode(root)
    metered_problems = check_metered_operators(root)
    consumed_problems = check_consumed_inputs(root, consumed)
    plugin_scope_problems = check_plugin_scope(root)
    thread_problems = check_statement_threads(root)
    runner_problems = check_statement_runner(root)
    classifier_problems = check_text_classifiers(root)
    discard_problems = check_discarded_fields(root)
    name_lookup_problems = check_name_lookups(root)
    free_variable_problems = check_free_variables(root)
    write_target_problems = check_write_targets(root)
    constraint_problems = check_constraint_keys(root)
    dispatch_problems = check_function_dispatch(root)
    truth_problems = check_silent_truth(root)
    value_key_problems = check_value_keys(root, value_keys)
    value_decode_problems = check_value_decode(root, value_decode)
    expression_text_problems = check_expression_text(root, expression_text)
    binding_lock_problems = check_binding_locks(root)
    pyclass_borrow_problems = check_pyclass_borrows(root)
    cancel_lock_problems = check_cancel_locks(root)
    notify_problems = check_notify_order(root)
    raw_seconds_problems = check_raw_seconds(root)
    temporal_problems = check_temporal_arith(root)
    file_name_problems = check_file_names(root)
    swallow_problems = check_swallowed_lookups(root)
    default_problems = check_silent_defaults(root)
    open_path_problems = check_open_path_panics(root)
    query_text_problems = check_query_text(root)
    ogm_state_problems = check_ogm_state(root)
    gated_test_problems = check_gated_tests(root)
    name_split_problems = check_counted(root, "name-split", NAME_SPLIT, NAME_SPLIT_ALLOWLIST)
    user_wait_problems = check_counted(root, "user-wait", USER_WAIT, USER_WAIT_ALLOWLIST)
    answer_bound_problems = check_answer_bounds(root, answer_bounds)
    problems = (
        failpoint_problems
        + answer_bound_problems
        + query_text_problems
        + ogm_state_problems
        + construction_problems
        + exhaustive_problems
        + crdt_problems
        + metered_problems
        + consumed_problems
        + plugin_scope_problems
        + thread_problems
        + runner_problems
        + classifier_problems
        + discard_problems
        + name_lookup_problems
        + free_variable_problems
        + write_target_problems
        + constraint_problems
        + dispatch_problems
        + truth_problems
        + value_key_problems
        + value_decode_problems
        + expression_text_problems
        + binding_lock_problems
        + check_binding_futures(root)
        + pyclass_borrow_problems
        + cancel_lock_problems
        + notify_problems
        + raw_seconds_problems
        + temporal_problems
        + file_name_problems
        + swallow_problems
        + default_problems
        + open_path_problems
        + gated_test_problems
        + name_split_problems
        + user_wait_problems
    )
    if problems:
        print("source-pattern violations:\n")
        print("\n".join(f"  - {p}" for p in problems))
        if failpoint_problems:
            print(
                "\nfix: list the failpoint in "
                "crates/uni/tests/common/fault_model/failpoints.txt (or remove a stale entry)"
            )
        if construction_problems:
            print(
                "\nfix: derive the planner from the statement's PlannerEnv "
                "(`env.planner()`, `planner.child()`) and the executor from its parent "
                "(`executor.child()`, `UniInner::statement_executor`); a new factory site "
                "goes in CONSTRUCTION_ALLOWLIST with its reason"
            )
        if exhaustive_problems:
            print(
                "\nfix: keep #[deny(clippy::wildcard_enum_match_arm)] on every function in "
                "scripts/ci/exhaustive_fns.txt (or update the listing with a reason)"
            )
        if crdt_problems:
            print(
                "\nfix: decode through `uni_crdt::decode` / `uni_crdt::decode_with_mode` "
                "(it validates and applies CrdtDecodeMode)"
            )
        if metered_problems:
            print(
                "\nfix: build a `uni_plugin::metered::OperatorMeter` in `execute`, pass every "
                "child stream through `meter.input(..)`, return `meter.output(..)`, and return "
                "the operator's metrics set from `fn metrics()`; an operator that cannot goes "
                "in METERED_ALLOWLIST with its reason"
            )
        if ogm_state_problems:
            print(
                "\nfix: give `_SessionCore` or `_TransactionCore` (_core.py) a method for the "
                "step, and call it from both sessions"
            )
        if query_text_problems:
            print(
                "\nfix: bind the value as a parameter; write a name with "
                "`uni_common::cypher_text::quote_identifier` and an expression with "
                "`Expr::to_source`; build a storage filter from `FilterExpr` variants, or "
                "from a caller's text with `FilterExpr::from_text`; then list the site with "
                "what makes it safe"
            )
        if runner_problems:
            print(
                "\nfix: describe the statement as a `StatementRun` and call a terminal of "
                "crates/uni/src/api/statement.rs (`run_text`, `run_ast`, `run_plan`, ..)"
            )
        if thread_problems:
            print(
                "\nfix: start the thread with `StatementScope::of(&graph_ctx).on_thread(..)` "
                "(crates/uni-query/src/query/statement_scope.rs); background work that runs no "
                "caller's statement goes in THREAD_ALLOWLIST with its reason"
            )
        if write_target_problems:
            print(
                "\nfix: take the target with `property_target` and the map with "
                "`pattern_properties`, which refuse everything else, or refuse in an `else`"
            )
        if free_variable_problems:
            print(
                "\nfix: ask `uni_cypher::visit::reads_of` for the names of a scope that the "
                "expression may read, `reads_only` whether it reads no others, or "
                "`unbound_name` for a name to refuse"
            )
        if name_lookup_problems:
            print(
                "\nfix: look the name up with `Schema::resolve_label`, `resolve_edge_type`, "
                "`label_id_by_name`, `edge_type_id_by_name` or `edge_type_id_unified`; for a "
                "hint use `label_hint` or `edge_type_hint`"
            )
        if classifier_problems:
            print(
                "\nfix: keep the typed error as the source of the error that wraps it "
                "(`uni_common::carry`, `uni_query::typed_error`, `FnError::with_cause`) and "
                "read it with `UniError::recover` instead of parsing the message"
            )
        if dispatch_problems:
            print(
                "\nfix: put the function in the table of uni-query-functions/src/functions.rs "
                "and ask `functions::find`, `result_type`, `compile` or `check_arity`; a match "
                "that decides something else about a call goes in DISPATCH_ALLOWLIST with its "
                "reason"
            )
        if truth_problems:
            print(
                "\nfix: read a condition with `uni_common::semantics::truth` and return its error"
            )
        if constraint_problems:
            print(
                "\nfix: ask `uni_store::runtime::constraints` (`check_row`, `BatchCheck`, "
                "`key_slots`, `HorizonProbe`) instead of building the key; a site that must "
                "goes in CONSTRAINT_KEY_ALLOWLIST with its reason"
            )
        if value_key_problems:
            print(
                "\nfix: compare and key values with `uni_common::semantics` (`equals`, "
                "`compare`, `equality_key`, `equivalence_key`, `order_key`, `key_domain`); a "
                "site that decides no equality of values goes in scripts/ci/value_key_sites.txt "
                "as `stays` with its reason, and a removed copy leaves the list"
            )
        if value_decode_problems:
            print(
                "\nfix: read a cell with `uni_common::arrow_value::cell_to_value` and write a "
                "column with `encode_column` (a plugin's through `uni_plugin::convert`); a site "
                "that must build a value itself goes in scripts/ci/value_decode_sites.txt with "
                "its reason, and a removed copy leaves the list"
            )
        if expression_text_problems:
            print(
                "\nfix: compare expressions with `Expr::is_same`, key them by `Expr::identity` "
                "and name their columns with `Expr::column_name`; text that is only shown goes in "
                "scripts/ci/expression_text_sites.txt with where it is shown"
            )
        if temporal_problems:
            print(
                "\nfix: read text with `uni_common::datetime` (`TemporalParts::parse`, "
                "`parse_datetime_utc`, `parse_duration`) and move a value with `plus_duration`, "
                "`add_days`, `add_months` or `add_seconds`, which refuse what is out of range"
            )
        if consumed_problems:
            print(
                "\nfix: read option maps through `uni_common::options::OptionMap` and end with "
                "`finish()`; destructure a single-consumer input with every field named; read "
                "or deprecate a config field (or list it in scripts/ci/consumed_inputs.txt "
                "with the issue that owns it)"
            )
        if swallow_problems:
            print(
                "\nfix: return the error (`?`, with its context); tell a genuine absence from "
                "a failure by the error's variant (`store_utils::is_not_found`, "
                "`is_dataset_not_found`); a site where the failure is harmless goes in "
                "SWALLOW_ALLOWLIST with its reason"
            )
        if open_path_problems:
            print(
                "\nfix: return an error that names the file "
                "(`uni_store::store_utils::parse_stored`); a site that no stored data can "
                "reach goes in OPEN_PATH_ALLOWLIST with its reason"
            )
        if default_problems:
            print(
                "\nfix: make the method required, or refuse in its default body; a default "
                "whose answer is safe for a wrapper that forgets it goes in "
                "SILENT_DEFAULT_ALLOWLIST with its reason"
            )
        if plugin_scope_problems:
            print(
                "\nfix: run the statement under its `uni_query::PluginContext` "
                "(`Session::plugin_context()`, `Transaction::plugins`, `PluginContext::scope`) "
                "and look plugins up with `uni_query::resolve_plugin_in_scope`; a new direct "
                "site goes in PLUGIN_SCOPE_ALLOWLIST with its reason"
            )
        if binding_lock_problems:
            print(
                "\nfix: keep the state in `crate::shared::Shared<T>` and work on it inside "
                "`with` / `with_detached`; a mutex whose guard is never held across `py.detach` "
                "or a callback goes in BINDING_LOCK_ALLOWLIST with its reason"
            )
        if pyclass_borrow_problems:
            print(
                "\nfix: take `&self` and keep what changes in `Shared<T>`, or make the class "
                "`#[pyclass(frozen)]` and use `Py::get`; where a borrow is needed, "
                "`try_borrow(py)?` raises RuntimeError instead of a panic"
            )
        if cancel_lock_problems:
            print(
                "\nfix: cancel through a handle captured when the object was built "
                "(`Session::cancel_handle`, `Transaction::cancellation_token`), not through the "
                "locked session or transaction"
            )
        if notify_problems:
            print(
                "\nfix: `let notified = notify.notified(); tokio::pin!(notified); "
                "notified.as_mut().enable();`, then check the condition, then await"
            )
        if gated_test_problems:
            print(
                "\nfix: end the test's or its module's name in `_resilience`, or put it in a "
                "`mod resilience`, so that ci.yml's failpoints job selects it; copy a changed "
                f"filter to {RUNBOOK}"
            )
        if name_split_problems:
            print(
                "\nfix: compare a name given as text with `QName::same_name`, or look it up "
                "through `QName::candidate_splits`; a site that registers goes in "
                "NAME_SPLIT_ALLOWLIST with its reason"
            )
        if user_wait_problems:
            print(
                "\nfix: bound the wait with `uni_common::deadline::bounded_wait` (or use "
                "`deadline_after`); refuse an impossible interval in "
                "`UniConfig::unsupported_option` and list its timer in USER_WAIT_ALLOWLIST"
            )
        if answer_bound_problems:
            print(
                "\nfix: tell the statement when the constant cut its answer (`notices::notice` in "
                "an algorithm, `push_warning` in an operator) or return an error, then list it in "
                "scripts/ci/answer_bounds.txt"
            )
        if raw_seconds_problems:
            print("\nfix: convert the caller's seconds with `convert::duration_from_seconds`")
        if file_name_problems:
            print(
                "\nfix: name the file of a table or index with `table_names::StoredNames` and "
                "any other file that belongs to a user's name with `table_names::record_file`; "
                "take a path that a store listed with `Path::parse`; then list the function in "
                "FILE_NAME_ALLOWLIST with what makes its path safe; a table's name comes from "
                "`table_names` alone, and never from another table's"
            )
        return 1
    kinds = [entry[0] for entry in read_consumed(consumed)]
    print(
        f"OK: {len(read_registry(registry))} failpoints, registry matches source; "
        f"no planner/executor built from scratch outside {len(CONSTRUCTION_ALLOWLIST)} "
        f"allowlisted factory sites; "
        f"{len(read_exhaustive(exhaustive))} exhaustive matches keep their lint; "
        f"CRDTs decoded only in uni_crdt::decode; "
        f"constraint keys built only in runtime/constraints.rs; "
        f"values compared and keyed only in uni_common::semantics "
        f"({len(read_value_sites(value_keys)[0])} listed sites); "
        f"values and Arrow cells converted only in {VALUE_DECODE_FILE} "
        f"({len(read_value_sites(value_decode, 'value-decode', VALUE_DECODE_OWNERS)[0])} listed); "
        f"expressions compared by their shown text nowhere "
        f"({len(read_value_sites(expression_text, 'expression-text', EXPRESSION_TEXT_OWNERS)[0])} "
        f"files listed that show it); "
        f"plugin task-locals only through PluginContext "
        f"({len(PLUGIN_SCOPE_ALLOWLIST)} allowlisted sites); "
        f"statement threads only through StatementScope ({len(THREAD_ALLOWLIST)} allowlisted); "
        f"binding locks go through Shared ({len(BINDING_LOCK_ALLOWLIST)} allowlisted), cancel "
        f"waits for no lock, no exclusive borrow outlives the interpreter lock ({len(EXCLUSIVE_DETACH_ALLOWLIST)} allowlisted), waiters register first, seconds are validated; "
        f"OGM entity states change only in {' and '.join(OGM_STATE_HOME)}; "
        f"no failed lookup read as absence outside {len(SWALLOW_ALLOWLIST)} allowlisted "
        f"functions; "
        f"no silent trait default ({len(SILENT_DEFAULT_ALLOWLIST)} allowlisted); "
        f"every test behind `{GATED_FEATURE}` is run by a job; "
        f"every ExecutionPlan is metered ({len(METERED_ALLOWLIST)} allowlisted); "
        f"inputs consumed: {kinds.count('destructure')} exhaustive destructures "
        f"({kinds.count('pending')} pending), {kinds.count('options')} option-map parsers, "
        f"{kinds.count('live')} structs live ({kinds.count('dead')} fields owned dead)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
