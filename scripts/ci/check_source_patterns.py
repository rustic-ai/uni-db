#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team
"""Source-pattern guard for Rust code (RFC 2026-12-19, section 5.3).

Each rule names a pattern that may appear only where an allowlist says, every
allowlist entry carrying its reason. Today there is one rule:

  failpoint-registry  every `fail_point!("name")` and `fail::eval("name", ..)`
                      in non-test code is listed in
                      crates/uni/tests/common/fault_model/failpoints.txt, and
                      every listed name is still in source. The fault model
                      draws its `ArmFailpoint` targets from that list, so an
                      unlisted seam is one no fault-model run ever arms.

The Rust test `fault_model::registry::failpoint_registry_is_complete` checks
the same thing from inside the test binary; this guard runs without a build,
in pr.yml's static-guards job. Both skip `tests/`, `benches/`, `examples/`,
`fuzz/` and `target/` directories, the rest of a file after its first
`#[cfg(test)] mod`, and a `fail_point!` that follows `//` on its line.

    python3 scripts/ci/check_source_patterns.py
    python3 scripts/ci/check_source_patterns.py --root DIR --registry FILE

`--root` and `--registry` exist for the negative control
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
SCAN_ROOTS = ("crates", "bindings")
SKIP_DIRS = {"tests", "benches", "examples", "fuzz", "target"}

# `fail_point!("name"[, closure])`, and a direct `fail::eval("name", closure)`,
# which always has a closure. Knowing only the macro left every `fail::eval`
# seam out of the registry, so the fault model never armed it.
FAIL_POINT = re.compile(r'(?:fail_point!|fail::eval)\s*\(\s*"([^"]*)"\s*(,)?')
TEST_MOD = re.compile(r"#\[cfg\(test\)\]\s*(?:pub(?:\(crate\))?\s+)?mod\s")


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


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--registry", type=Path, default=None)
    args = parser.parse_args()
    root = args.root.resolve()
    registry = args.registry or (root / REGISTRY)
    problems = check_failpoint_registry(root, registry)
    if problems:
        print("source-pattern violations:\n")
        print("\n".join(f"  - {p}" for p in problems))
        print(
            "\nfix: list the failpoint in "
            "crates/uni/tests/common/fault_model/failpoints.txt (or remove a stale entry)"
        )
        return 1
    print(f"OK: {len(read_registry(registry))} failpoints, registry matches source")
    return 0


if __name__ == "__main__":
    sys.exit(main())
