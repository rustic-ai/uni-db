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
                      `Executor::child()` instead.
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
  constraint-key      which key a row has under a UNIQUE or NODE KEY
                      constraint is decided only in
                      crates/uni-store/src/runtime/constraints.rs:
                      `serialize_constraint_key(` and `.unique_properties(` in
                      other non-test code of uni-store, uni-bulk and the
                      executor need an entry in CONSTRAINT_KEY_ALLOWLIST. Five
                      validators built keys in three encodings, and dates,
                      lists and compacted edges could be duplicated.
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

  raw-seconds         no `from_secs_f64(` / `from_secs_f32(` in
                      bindings/uni-db/src, and `try_from_secs_f64(` only in
                      convert.rs (`duration_from_seconds`). The plain
                      constructor panics on a negative, NaN, infinite or huge
                      value, and a panic reaches Python as an exception that
                      `except Exception` does not catch (40 sites).

For failpoint-registry, the Rust test
`fault_model::registry::failpoint_registry_is_complete` checks the same thing
from inside the test binary; this guard runs without a build,
in pr.yml's static-guards job. Both skip `tests/`, `benches/`, `examples/`,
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

# Constructors that build a planner or executor without inheriting anything.
CONSTRUCTION = re.compile(
    r"\b(QueryPlanner::new|PlannerEnv::detached|Executor::root_with_writer|Executor::root)\s*\("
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
# file -> reason; every field in it is allowed.
BINDING_LOCK_FILES: dict[str, str] = {
    f"{BINDING_SRC}/shared.rs": "Shared<T>, the wrapper itself",
}
# (path, field) -> reason.
BINDING_LOCK_ALLOWLIST: dict[tuple[str, str], str] = {
    (f"{BINDING_SRC}/sync_api.rs", "cursor"): (
        "QueryCursor takes the cursor out before it releases the interpreter lock"
    ),
    (f"{BINDING_SRC}/sync_api.rs", "buffer"): (
        "QueryCursor pops or refills the buffer without releasing the interpreter lock"
    ),
    (f"{BINDING_SRC}/types.rs", "lazy"): (
        "PyLocyResult copies or takes the handle without releasing the interpreter lock"
    ),
    (f"{BINDING_SRC}/types.rs", "inner"): (
        "PyCommitStream takes the stream out before it releases the interpreter lock"
    ),
}

CANCEL_FILE = f"{BINDING_SRC}/async_api.rs"
CANCEL_TYPES = ("AsyncSession", "AsyncTransaction")
CANCEL_FNS = ("cancel", "cancellation_token", "__aexit__")
LOCK_AWAIT = re.compile(r"\.(?:lock|read|write|lock_owned)\(\)\s*\.await")
CANCEL_CALL = re.compile(r"\.cancel\(\)")

NOTIFIED = re.compile(r"(\.notified\(\))")
NOTIFY_ENABLE_LINES = 6

RAW_SECONDS = re.compile(r"\b((?:try_)?from_secs_f(?:32|64))\s*\(")
RAW_SECONDS_FILE = f"{BINDING_SRC}/convert.rs"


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
            problems.append(
                f"fresh-construction: `{ctor}(` at {where} builds a planner/executor from "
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


TEXT_CLASSIFIER = re.compile(r"\bfn\s+(\w+_from_message)\s*[<(]")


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


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--registry", type=Path, default=None)
    parser.add_argument("--exhaustive", type=Path, default=None)
    parser.add_argument("--consumed", type=Path, default=None)
    args = parser.parse_args()
    root = args.root.resolve()
    registry = args.registry or (root / REGISTRY)
    exhaustive = args.exhaustive or (ROOT / EXHAUSTIVE)
    consumed = args.consumed or (ROOT / CONSUMED)
    failpoint_problems = check_failpoint_registry(root, registry)
    construction_problems = check_fresh_construction(root)
    exhaustive_problems = check_exhaustive_match(root, exhaustive)
    crdt_problems = check_crdt_decode(root)
    metered_problems = check_metered_operators(root)
    consumed_problems = check_consumed_inputs(root, consumed)
    plugin_scope_problems = check_plugin_scope(root)
    classifier_problems = check_text_classifiers(root)
    constraint_problems = check_constraint_keys(root)
    binding_lock_problems = check_binding_locks(root)
    cancel_lock_problems = check_cancel_locks(root)
    notify_problems = check_notify_order(root)
    raw_seconds_problems = check_raw_seconds(root)
    problems = (
        failpoint_problems
        + construction_problems
        + exhaustive_problems
        + crdt_problems
        + metered_problems
        + consumed_problems
        + plugin_scope_problems
        + classifier_problems
        + constraint_problems
        + binding_lock_problems
        + cancel_lock_problems
        + notify_problems
        + raw_seconds_problems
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
        if classifier_problems:
            print(
                "\nfix: keep the typed error as the source of the error that wraps it "
                "(`uni_common::carry`, `uni_query::typed_error`, `FnError::with_cause`) and "
                "read it with `UniError::recover` instead of parsing the message"
            )
        if constraint_problems:
            print(
                "\nfix: ask `uni_store::runtime::constraints` (`check_row`, `BatchCheck`, "
                "`key_slots`, `HorizonProbe`) instead of building the key; a site that must "
                "goes in CONSTRAINT_KEY_ALLOWLIST with its reason"
            )
        if consumed_problems:
            print(
                "\nfix: read option maps through `uni_common::options::OptionMap` and end with "
                "`finish()`; destructure a single-consumer input with every field named; read "
                "or deprecate a config field (or list it in scripts/ci/consumed_inputs.txt "
                "with the issue that owns it)"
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
        if raw_seconds_problems:
            print("\nfix: convert the caller's seconds with `convert::duration_from_seconds`")
        return 1
    kinds = [entry[0] for entry in read_consumed(consumed)]
    print(
        f"OK: {len(read_registry(registry))} failpoints, registry matches source; "
        f"no planner/executor built from scratch outside {len(CONSTRUCTION_ALLOWLIST)} "
        f"allowlisted factory sites; "
        f"{len(read_exhaustive(exhaustive))} exhaustive matches keep their lint; "
        f"CRDTs decoded only in uni_crdt::decode; "
        f"constraint keys built only in runtime/constraints.rs; "
        f"plugin task-locals only through PluginContext "
        f"({len(PLUGIN_SCOPE_ALLOWLIST)} allowlisted sites); "
        f"binding locks go through Shared ({len(BINDING_LOCK_ALLOWLIST)} allowlisted), cancel "
        f"waits for no lock, waiters register first, seconds are validated; "
        f"every ExecutionPlan is metered ({len(METERED_ALLOWLIST)} allowlisted); "
        f"inputs consumed: {kinds.count('destructure')} exhaustive destructures "
        f"({kinds.count('pending')} pending), {kinds.count('options')} option-map parsers, "
        f"{kinds.count('live')} structs live ({kinds.count('dead')} fields owned dead)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
