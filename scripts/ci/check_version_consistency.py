#!/usr/bin/env python3
"""Assert every Python-visible version tracks the workspace Cargo version, and
that the workspace's crates ask for exactly each other's version.

`release.yml` already checks `bindings/uni-pydantic/pyproject.toml`, but only at
release time and only for that one file. Two gaps let a wrong version ship:

  * `uni_pydantic.__version__` was a hand-written literal that nothing checked.
    It drifted to `2.5.0` against a `3.3.0` package — the exact failure
    `docs/releasing_version_bump.md` warned was un-enforced.
  * The release-time check runs too late: the drift is on main by then.

This runs in the `static-guards` job of `ci.yml`, on a push to main, and in the
local runbook. It asserts the pyproject version
matches the workspace, and that `__init__.py` derives `__version__` rather than
restating it, so the duplicate cannot come back.

The crates are released together and use each other's internals. A requirement
of `"5.0.0"` also admits 5.3.0, and cargo picks the newest, so an exact
`uni-db = "=5.0.0"` was built with the internal crates of 5.3.0 and did not
compile. Each entry of `[workspace.dependencies]` with a path must therefore say
`"=X.Y.Z"`, and no member may state a version of its own for a path dependency.

A line of the documentation to put into a `Cargo.toml` (`uni-db = "7"`) must name
the workspace's major version: with another, cargo selects another release than
the one the page describes.

Exit code 0 = consistent, 1 = drift.
"""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PYDANTIC_INIT = ROOT / "bindings/uni-pydantic/src/uni_pydantic/__init__.py"
PYDANTIC_PYPROJECT = ROOT / "bindings/uni-pydantic/pyproject.toml"

# A literal assignment such as `__version__ = "2.5.0"`. A derived one
# (`__version__ = _package_version()`) has no quotes and is what we want.
LITERAL_VERSION = re.compile(r"""^__version__\s*=\s*["'][^"']+["']""", re.M)


# A dependency line as a reader copies it. Placeholders (`"..."`, `"<version>"`) and
# a version named in running text are none.
INSTALL_LINE = re.compile(
    r"""^\s*uni-db\s*=\s*(?:\{.*?\bversion\s*=\s*)?["'][=^~]?(\d+)[^"']*["']""", re.M
)


def wrong_install_lines(want: str, documents: dict[str, str]) -> list[str]:
    """The dependency lines of the documents that name another major version."""
    major = want.partition(".")[0]
    lines = [
        (f"{name}:{text.count(chr(10), 0, line.start(1)) + 1}", line)
        for name, text in documents.items()
        for line in INSTALL_LINE.finditer(text)
    ]
    if not lines:
        return ["no `uni-db = ..` line found in the documentation"]
    return [
        f"{where}: `{line[0].strip()}` names another major version than {want}"
        for where, line in lines
        if line[1] != major
    ]


def install_pages() -> dict[str, str]:
    paths = [ROOT / "README.md", ROOT / "crates/uni/README.md"]
    paths += sorted((ROOT / "website/docs").rglob("*.md"))
    return {p.relative_to(ROOT).as_posix(): p.read_text() for p in paths}


def workspace_version() -> str:
    with (ROOT / "Cargo.toml").open("rb") as fh:
        return str(tomllib.load(fh)["workspace"]["package"]["version"])


def inexact_requirements(want: str) -> list[str]:
    """The path dependencies that do not ask for exactly `want`."""
    with (ROOT / "Cargo.toml").open("rb") as fh:
        workspace = tomllib.load(fh)["workspace"]
    shared = {
        name: dep
        for name, dep in workspace["dependencies"].items()
        if isinstance(dep, dict) and "path" in dep
    }
    if not shared:
        return ["Cargo.toml: no path entry found in [workspace.dependencies]"]
    failures = [
        f"Cargo.toml: {name} asks for {dep.get('version')!r}, not '={want}'"
        for name, dep in shared.items()
        if dep.get("version") != f"={want}"
    ]
    for pattern in workspace["members"]:
        for manifest in sorted(ROOT.glob(f"{pattern}/Cargo.toml")):
            with manifest.open("rb") as fh:
                package = tomllib.load(fh)
            for table in (package, *package.get("target", {}).values()):
                for kind in ("dependencies", "dev-dependencies", "build-dependencies"):
                    for name, dep in table.get(kind, {}).items():
                        if isinstance(dep, dict) and "path" in dep and "version" in dep:
                            failures.append(
                                f"{manifest.relative_to(ROOT)}: {name} states its own "
                                "version; use `workspace = true`"
                            )
    return failures


def main() -> int:
    failures: list[str] = []
    want = workspace_version()

    with PYDANTIC_PYPROJECT.open("rb") as fh:
        got = str(tomllib.load(fh)["project"]["version"])
    if got != want:
        failures.append(
            f"bindings/uni-pydantic/pyproject.toml version {got!r} != workspace {want!r}"
        )

    init_src = PYDANTIC_INIT.read_text()
    if (m := LITERAL_VERSION.search(init_src)) is not None:
        failures.append(
            f"{PYDANTIC_INIT.relative_to(ROOT)} hardcodes {m.group(0).strip()!r}. "
            "Derive it from package metadata instead — a literal here is a second "
            "source of truth and drifts silently."
        )

    failures.extend(inexact_requirements(want))
    failures.extend(wrong_install_lines(want, install_pages()))

    if failures:
        print("Version consistency check FAILED:\n")
        for f in failures:
            print(f"  - {f}")
        print(f"\nWorkspace version is {want!r}.")
        print("See docs/releasing_version_bump.md for the bump checklist.")
        return 1

    print(
        f"OK: package versions, crate requirements and install lines consistent at {want}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
