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
  metered-operator    every `impl ExecutionPlan for T` in non-test code has a
                      `fn metrics(` inside its impl block, and its file
                      builds an `OperatorMeter::new(` (the shared
                      `uni_plugin::metered` wrapper that produces the
                      `MeteredStream`). An operator without metrics reads as
                      unmeasured in PROFILE (#363), and one that times itself
                      with a hand-held `BaselineMetrics` timer charges its
                      children's time to itself (class K5, RFC section 4.5).
                      Exceptions go in METERED_ALLOWLIST with a reason.

For failpoint-registry, the Rust test
`fault_model::registry::failpoint_registry_is_complete` checks the same thing
from inside the test binary; this guard runs without a build,
in pr.yml's static-guards job. Both skip `tests/`, `benches/`, `examples/`,
`fuzz/` and `target/` directories, the rest of a file after its first
`#[cfg(test)] mod`, and a match that follows `//` on its line.

    python3 scripts/ci/check_source_patterns.py
    python3 scripts/ci/check_source_patterns.py --root DIR --registry FILE \
        --exhaustive FILE

`--root`, `--registry` and `--exhaustive` exist for the negative control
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

# `impl ExecutionPlan for Name` (generic parameters allowed).
EXEC_IMPL = re.compile(r"\bimpl(?:<[^>]*>)?\s+ExecutionPlan\s+for\s+([A-Za-z_][A-Za-z0-9_]*)")
METER_CTOR = "OperatorMeter::new("

# (path, type) -> reason. An `ExecutionPlan` listed here may skip the meter.
METERED_ALLOWLIST: dict[tuple[str, str], str] = {}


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


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--registry", type=Path, default=None)
    parser.add_argument("--exhaustive", type=Path, default=None)
    args = parser.parse_args()
    root = args.root.resolve()
    registry = args.registry or (root / REGISTRY)
    exhaustive = args.exhaustive or (ROOT / EXHAUSTIVE)
    failpoint_problems = check_failpoint_registry(root, registry)
    construction_problems = check_fresh_construction(root)
    exhaustive_problems = check_exhaustive_match(root, exhaustive)
    crdt_problems = check_crdt_decode(root)
    metered_problems = check_metered_operators(root)
    problems = (
        failpoint_problems
        + construction_problems
        + exhaustive_problems
        + crdt_problems
        + metered_problems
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
        return 1
    print(
        f"OK: {len(read_registry(registry))} failpoints, registry matches source; "
        f"no planner/executor built from scratch outside {len(CONSTRUCTION_ALLOWLIST)} "
        f"allowlisted factory sites; "
        f"{len(read_exhaustive(exhaustive))} exhaustive matches keep their lint; "
        f"CRDTs decoded only in uni_crdt::decode; "
        f"every ExecutionPlan is metered ({len(METERED_ALLOWLIST)} allowlisted)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
