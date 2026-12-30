#!/usr/bin/env python3
"""Check that the reference pages name everything the source defines.

`website/docs/reference/` has a page for the procedures, the built-in functions and
the errors. Each is written by hand, so a new procedure, function or `UniError`
variant could be left out without anybody noticing. This reads the names from the
source and fails for one that its page does not have, and for a procedure on the page
that the source does not have.

A page may shorten a name after a full one on the same line: in the line of
`uni.text.toUpper(text)`, `toLower(text)` stands for `uni.text.toLower`.

Exit code 0 = complete, 1 = something is missing.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PAGES = ROOT / "website/docs/reference"

#: Below these the patterns no longer match the source, whatever the pages say.
FEWEST = {"procedures": 120, "functions": 155, "errors": 75}


def source(path: Path | str) -> str:
    """A source file without its tests."""
    return (ROOT / path).read_text().split("#[cfg(test)]\nmod ")[0]


def files(pattern: str) -> list[Path]:
    found = [path for path in sorted(ROOT.glob(pattern)) if path.is_file()]
    if not found:
        raise SystemExit(f"no file matches {pattern}; update {Path(__file__).name}")
    return found


def between(text: str, start: str, end: str) -> str:
    if start not in text:
        raise SystemExit(f"`{start}` is not in the source; update {Path(__file__).name}")
    rest = text[text.index(start) :]
    return rest[: rest.index(end)]


def procedures() -> set[str]:
    names = set()
    for path in files("crates/uni-algo/src/algo/cypher/*.rs"):
        if path.name != "mod.rs":
            names |= set(re.findall(r'"(uni\.algo\.\w+)"', source(path))[:1])
    registered = re.compile(r'QName::new\(\s*(?:"[\w-]+"|Self::ID),\s*"([\w.]+)"')
    for path in [
        *files("crates/uni-query/src/procedures_plugin/*.rs"),
        *files("crates/uni-plugin-apoc-core/src/procedures/*.rs"),
        *files("crates/uni-plugin-builtin/src/algorithms/mod.rs"),
        *files("crates/uni-plugin-builtin/src/procedures/system.rs"),
        *files("crates/uni-plugin-custom/src/lib.rs"),
    ]:
        names |= {f"uni.{name}" for name in registered.findall(source(path))}
    periodic = source("crates/uni-plugin-builtin/src/procedures/periodic.rs")
    names |= {
        f"uni.{name}" for name in re.findall(r'"(periodic\.\w+)"', periodic)
    } | set(re.findall(r"`(uni\.periodic\.\w+)\(", periodic))
    executor = source("crates/uni-query/src/query/executor/procedure.rs")
    table = between(executor, "BUILTIN_PROCEDURES", "pub fn builtin_procedure_mode")
    return names | set(re.findall(r'"(uni\.\w+[\w.]+)"', table))


def functions() -> set[str]:
    text = source("crates/uni-query-functions/src/functions.rs")
    table = re.sub(r"//.*", "", between(text, "static FUNCTIONS", "\n];"))
    names = set()
    for first in re.findall(
        r'\b(?:number|function|row|clock|temporal|interval)!\(\s*"([^"]+)"', table
    ):
        names.add(first)
    aggregates = between(text, "static AGGREGATES", "\n];")
    return names | set(re.findall(r'\("(\w+)"', aggregates))


def errors() -> set[str]:
    text = source("crates/uni-common/src/api/error.rs")
    enum = between(text, "pub enum UniError {", "\n}\n")
    return set(re.findall(r"(?m)^    ([A-Z]\w+)(?: \{|\(|,)", enum))


def on_page(text: str) -> set[str]:
    """The names in code spans, those shortened after a full one written out."""
    names: set[str] = set()
    for line in text.splitlines():
        prefix = ""
        for span in re.findall(r"`([^`]+)`", line):
            if not (match := re.match(r"[A-Za-z_][\w.]*", span)):
                continue
            name = match[0]
            if "." in name:
                prefix = name.rsplit(".", 1)[0] + "."
            elif prefix:
                names.add(prefix + name)
            names.add(name)
    # `date.truncate(...)` and the like "and the same for `time`".
    for line in text.splitlines():
        if "the same for" in line and (first := re.search(r"`\w+(\.\w+)\(", line)):
            for other in re.findall(r"`(\w+)`", line.split("the same for", 1)[1]):
                names.add(other + first[1])
    return names


def main() -> int:
    problems = []
    for page, defined in (
        ("procedures", procedures()),
        ("functions", functions()),
        ("errors", errors()),
    ):
        if len(defined) < FEWEST[page]:
            raise SystemExit(
                f"found only {len(defined)} {page} in the source; "
                f"update the patterns of {Path(__file__).name}"
            )
        path = PAGES / f"{page}.md"
        text = path.read_text()
        named = {name.lower() for name in on_page(text)}
        if page == "functions":
            # "`date.statement()` ..." describes the clocks of all five types.
            for kind in ("date", "time", "localtime", "datetime", "localdatetime"):
                named |= {f"{kind}.{c}" for c in ("statement", "transaction", "realtime")}
        for name in sorted(defined):
            if name.lower() not in named:
                problems.append(f"{path.relative_to(ROOT)}: `{name}` is missing")
        if page == "procedures":
            called = set(re.findall(r"`(uni\.\w+[\w.]*\w)\(", text))
            called |= set(re.findall(r"(?m)^CALL (uni\.[\w.]+)\(", text))
            for name in sorted(called - defined):
                problems.append(f"{path.relative_to(ROOT)}: no procedure `{name}`")
        print(f"{page}: {len(defined)} in the source")
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
