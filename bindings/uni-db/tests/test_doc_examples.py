# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Run the examples of the documentation, one test per page.

All ```` ```python ```` blocks of a page run from top to bottom in one namespace, as
the ``__main__`` module of a new process whose working directory is empty. So a
page passes when a reader who follows it succeeds. Top-level ``await`` works.

Markers, each an HTML comment on the line before a block (blank lines may stand
between; several markers may follow each other):

``<!-- doc-run: skip reason="needs a model" -->``
    The next block is not run. The reason is required.
``<!-- doc-run: fresh -->``
    What follows is a new script: another process, namespace and directory.
``<!-- doc-run: setup`` *newline, Python code, newline* ``-->``
    Code that runs but is not shown.
``<!-- doc-run: cypher -->``
    Once, above the first ```` ```cypher ```` block: those blocks run too, in page
    order, against the database ``db`` of the namespace. Without it none does.

A Cypher block is one statement if it runs as one. Otherwise it is split at blank
lines, then before lines that start a DDL or ``CALL`` statement. Each statement
has its own committed transaction; one with ``VERSION`` / ``TIMESTAMP AS OF`` runs
on a session, as a transaction cannot read another version. A parameter ``$name``
is ``params["name"]`` of the namespace if there is such an entry, else its
variable ``name``.

A ```` ```python ```` block that only repeats declarations of the package, without bodies, is
no example: it is not run (``scripts/ci/check_doc_symbols.py`` compares it with the
stub). ```` ```pyi ```` says the same for a listing that is not valid Python.

No example reaches an outside service: the process has none of the caller's
environment, so no credentials and no caches, and an outgoing connection to
another machine is an error. A block that needs one is marked ``skip``.

Pages are found by folder. One that shows Python or Cypher but runs none of it is
an error, as is a marker that is unknown, malformed or before nothing.

Pages that use ``uni_pydantic`` run in the suite of that package, which loads this
file. To run pages by hand, from any directory::

    python test_doc_examples.py [-v] <page.md> ...
"""

from __future__ import annotations

import ast
import asyncio
import inspect
import io
import ipaddress
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import textwrap
import traceback
import types
from collections.abc import Callable, Iterator
from dataclasses import asdict, dataclass, field
from functools import cache
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[3]

#: Folders and files whose pages are covered; a new page in one needs no entry.
COVERED = (
    "README.md",
    "bindings/uni-db/README.md",
    "bindings/uni-pydantic/README.md",
    "website/docs/getting-started",
    "website/docs/features",
    "website/docs/guides",
    "website/docs/internals",
    "website/docs/concepts",
    "website/docs/locy",
    "website/docs/reference",
    "website/docs/plugins",
    "website/docs/use-cases",
    "skills/uni-db",
)

#: Seconds after which a script counts as hung. It decides nothing else, so it is
#: far above what a page takes on a loaded machine.
HUNG_AFTER = 120

#: A proxy that does not answer (the discard port of this machine). The engine's HTTP
#: clients (model providers, model downloads, object stores) send every request
#: for another machine there, and Python's connections are checked in `keep_inside`.
DEAD_PROXY = ("127.0.0.1", 9)

PYTHON_TAGS = {"python", "py", "python3"}
FENCE = re.compile(r"^(?P<indent>\s*)(?P<ticks>`{3,}|~{3,})(?P<info>[^`]*)$")
#: Anything that looks like a marker of this file, right or wrong.
MARKER = re.compile(r"<!--\s*doc[-_ ]?run\b", re.IGNORECASE)
SKIP = re.compile(r'<!-- doc-run: skip reason="(?P<reason>[^"]*)" -->')
SETUP_OPEN = "<!-- doc-run: setup"

#: Lines before which a Cypher block may be split.
#: `docs_snippets.rs` (crates/uni-cypher) splits at the same ones.
CYPHER_STATEMENT = re.compile(
    r"\s*(?:CREATE\s+(?:OR\s+REPLACE\s+)?"
    r"(?:VECTOR|FULLTEXT|JSON|INVERTED|INDEX|CONSTRAINT|LABEL|EDGE)"
    r"|DROP|ALTER|SHOW|VACUUM|CHECKPOINT|BACKUP|COPY|CALL)\b",
    re.IGNORECASE,
)
CYPHER_COMMENT = re.compile(r"/\*.*?\*/|//[^\n]*", re.DOTALL)
TIME_TRAVEL = re.compile(r"\b(?:VERSION|TIMESTAMP)\s+AS\s+OF\b", re.IGNORECASE)
PARAMETER = re.compile(r"\$(?:`([^`]+)`|(\w+))")


@dataclass
class Block:
    """A piece of a page that runs; `line` is the page's line of its first line."""

    kind: str  # "python", "setup" or "cypher"
    number: int  # of the fenced block in the page, from 1; 0 for a setup
    line: int
    code: str

    def name(self) -> str:
        shown = f"{self.kind} block {self.number}" if self.number else "setup"
        return f"{shown} (line {self.line})"


@dataclass
class Page:
    """What a page runs, and what is wrong with its markers."""

    path: str
    scripts: list[list[Block]] = field(default_factory=lambda: [[]])
    errors: list[str] = field(default_factory=list)


@cache
def declared_names() -> set[str]:
    """The classes and functions that the packages declare."""
    sources = [ROOT / "bindings/uni-db/uni_db/__init__.pyi"]
    sources += (ROOT / "bindings/uni-pydantic/src/uni_pydantic").glob("*.py")
    found = (re.findall(r"^(?:class|def) (\w+)", s.read_text(), re.M) for s in sources)
    return {name for names in found for name in names}


def is_listing(code: str) -> bool:
    """Whether a block only repeats declarations of the packages, without bodies."""

    def bare(node: ast.stmt) -> bool:
        if isinstance(node, ast.ClassDef):
            return all(map(bare, node.body))
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return all(map(bare, node.body))
        if isinstance(node, ast.AnnAssign):
            return node.value is None
        # A docstring or `...`.
        return isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)

    try:
        body = ast.parse(code).body
    except SyntaxError:
        return False
    names = {getattr(node, "name", "") for node in body}
    return bool(names) and names <= declared_names() and all(map(bare, body))


def read_page(path: str, text: str) -> Page:
    """Take the scripts out of a page and check its markers."""
    page = Page(path)
    lines = text.splitlines()
    cypher_on = False
    shown: list[str] = []  # languages of the blocks that could run
    pending: tuple[int, str] | None = None  # line and text of a skip marker
    number = 0

    def error(line: int, message: str) -> None:
        page.errors.append(f"{path}:{line}: {message}")

    def unused_skip() -> None:
        nonlocal pending
        if pending:
            error(pending[0], f"no block that runs follows {pending[1]}")
        pending = None

    at = 0
    while at < len(lines):
        line, start = lines[at], at + 1
        at += 1
        if fence := FENCE.match(line):
            indent, ticks = fence["indent"], fence["ticks"]
            closing = re.compile(rf"\s*{re.escape(ticks[0])}{{{len(ticks)},}}\s*")
            body: list[str] = []
            while at < len(lines) and not closing.fullmatch(lines[at]):
                body.append(lines[at].removeprefix(indent))
                at += 1
            if at == len(lines):
                error(start, "the block is not closed")
            at += 1
            info = fence["info"].split()
            tag = info[0].lower() if info else ""
            language = "python" if tag in PYTHON_TAGS else tag
            if language not in ("python", "cypher"):
                unused_skip()
                continue
            code = textwrap.dedent("\n".join(body)) + "\n"
            if language == "python" and is_listing(code):
                pending = None
                continue
            number += 1
            shown.append(language)
            if language == "cypher" and not cypher_on:
                unused_skip()
            elif pending:
                pending = None
            else:
                page.scripts[-1].append(Block(language, number, start + 1, code))
            continue
        if not MARKER.search(line):
            if line.strip() and not line.strip().startswith("<!--"):
                unused_skip()
            continue
        marker = line.strip()
        if marker == "<!-- doc-run: fresh -->":
            unused_skip()
            page.scripts.append([])
        elif marker == "<!-- doc-run: cypher -->":
            unused_skip()
            if cypher_on:
                error(start, "the page already runs its cypher blocks")
            elif "cypher" in shown:
                error(start, "this marker stands above the first cypher block")
            cypher_on = True
        elif marker == SETUP_OPEN:
            unused_skip()
            body = []
            while at < len(lines) and "-->" not in lines[at]:
                body.append(lines[at])
                at += 1
            if at == len(lines) or lines[at].strip() != "-->":
                # An HTML comment ends at its first `-->`, wherever that is.
                error(start, "a setup ends with a line `-->` and has no other `-->`")
            elif not "".join(body).strip():
                error(start, "the setup is empty")
            else:
                code = textwrap.dedent("\n".join(body)) + "\n"
                page.scripts[-1].append(Block("setup", 0, start + 1, code))
            at += 1
        elif (skip := SKIP.fullmatch(marker)) and skip["reason"].strip():
            unused_skip()
            pending = (start, marker)
        elif marker.startswith("<!-- doc-run: skip"):
            error(start, 'a skip is `<!-- doc-run: skip reason="..." -->`')
        else:
            error(start, f"unknown marker {marker}")
    unused_skip()

    page.scripts = [script for script in page.scripts if script]
    runs = any(block.number for script in page.scripts for block in script)
    if shown and not runs and not page.errors:
        why = (
            "every one is skipped"
            if cypher_on or "python" in shown
            else "add `<!-- doc-run: cypher -->` above the first one"
        )
        error(1, f"none of the page's {len(shown)} examples runs: {why}")
    return page


# --- In the process of one script -----------------------------------------------


def split_cypher(text: str) -> list[str]:
    """Split a block that is not one statement, by the coarsest rule that applies."""

    def with_code(parts: list[str]) -> list[str]:
        return [part for part in parts if CYPHER_COMMENT.sub("", part).strip()]

    parts = with_code(re.split(r"\n\s*\n", text))
    if len(parts) > 1:
        return parts
    pieces: list[str] = []
    for line in text.splitlines():
        if not pieces or CYPHER_STATEMENT.match(line):
            pieces.append(line)
        else:
            pieces[-1] += "\n" + line
    return with_code(pieces)


async def settled(value: Any) -> Any:
    """The value itself, or what it gives when awaited (`db` may be async)."""
    return await value if inspect.isawaitable(value) else value


async def run_statement(statement: str, namespace: dict[str, Any]) -> None:
    db = namespace.get("db")
    if db is None:
        raise NameError("a cypher block needs a database `db` in the namespace")
    given = namespace.get("params")
    given = given if isinstance(given, dict) else {}
    code = CYPHER_COMMENT.sub("", statement)
    names = {quoted or plain for quoted, plain in PARAMETER.findall(code)}
    params = {
        name: given[name] if name in given else namespace[name]
        for name in names
        if name in given or name in namespace
    }
    session = await settled(db.session())
    if TIME_TRAVEL.search(code):
        await settled(session.query(statement, params))
        return
    tx = await settled(session.tx())
    try:
        await settled(tx.query(statement, params))
    except BaseException:
        await settled(tx.rollback())
        raise
    await settled(tx.commit())


async def run_cypher(text: str, namespace: dict[str, Any]) -> None:
    from uni_db import UniError

    try:
        # What fails has changed nothing, so its parts start from the same state.
        await run_statement(text, namespace)
    except UniError as error:
        parts = split_cypher(text)
        if len(parts) < 2:
            shown = textwrap.indent(text.strip(), "    ")
            error.add_note(f"in the statement:\n{shown}")
            raise
        for part in parts:
            await run_cypher(part, namespace)


class OutsideConnection(RuntimeError):
    """An example tried to reach another machine.

    No `OSError`: a client would take one for a failure to retry or to wrap.
    """


def keep_inside() -> None:
    """Refuse Python's connections to anything but this machine."""

    def is_inside(address: Any) -> bool:
        if not isinstance(address, tuple):
            return True  # The path of a Unix socket.
        host = str(address[0])
        if address[:2] == DEAD_PROXY:
            return False
        try:
            return ipaddress.ip_address(host.partition("%")[0]).is_loopback
        except ValueError:
            return host == "localhost"

    def checked(original: Callable[..., Any], at: int) -> Callable[..., Any]:
        def call(self: Any, *arguments: Any) -> Any:
            address = arguments[at]
            if not is_inside(address):
                raise OutsideConnection(
                    f"the example connects to {address!r} (or to another machine "
                    "through that proxy). Examples run without outside services: "
                    'mark the block `<!-- doc-run: skip reason="..." -->`'
                )
            return original(self, *arguments)

        return call

    for name, at in (("connect", 0), ("connect_ex", 0), ("sendto", -1)):
        setattr(socket.socket, name, checked(getattr(socket.socket, name), at))
    # The event loop of Windows connects without the socket's own methods.
    if sys.platform == "win32":
        proactor = asyncio.IocpProactor
        for name, at in (("connect", 1), ("sendto", -1)):
            setattr(proactor, name, checked(getattr(proactor, name), at))


def describe(error: BaseException, page: str) -> str:
    """The error without the frames of this file."""
    lines = traceback.TracebackException.from_exception(error)
    own = str(Path(__file__).resolve())
    lines.stack = traceback.StackSummary.from_list(
        [f for f in lines.stack if str(Path(f.filename).resolve()) != own]
    )
    if isinstance(error, SyntaxError) and error.filename != page:
        lines.stack = traceback.StackSummary.from_list([])
    return "".join(lines.format()).rstrip()


def child() -> None:
    """Run the script on stdin; write a line to the report before and after a block."""
    task = json.load(sys.stdin)
    page, report_path = task["page"], task["report"]
    main = types.ModuleType("__main__")
    # Dataclasses and models resolve annotations through their module.
    sys.modules["__main__"] = main
    sys.argv = ["example.py"]
    sys.path.insert(0, os.getcwd())
    sys.stdin = io.StringIO()
    keep_inside()
    with open(report_path, "w") as report, asyncio.Runner() as runner:

        def tell(**event: Any) -> None:
            report.write(json.dumps(event) + "\n")
            report.flush()

        for at, block in enumerate(Block(**b) for b in task["blocks"]):
            tell(start=at)
            print(f"--- {block.name()}", flush=True)
            try:
                if block.kind == "cypher":
                    runner.run(run_cypher(block.code, vars(main)))
                else:
                    # The empty lines give the code the line numbers of the page.
                    code = compile(
                        "\n" * (block.line - 1) + block.code,
                        page,
                        "exec",
                        flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT,
                        dont_inherit=True,
                    )
                    waiting = eval(code, vars(main))
                    if code.co_flags & inspect.CO_COROUTINE:
                        runner.run(waiting)
            except (Exception, SystemExit, asyncio.CancelledError) as error:
                tell(failed=at, error=describe(error, page))
        tell(done=True)


# --- In the process that starts them --------------------------------------------


def environment(home: Path) -> dict[str, str]:
    """The whole environment of a script, built up from nothing.

    Of the caller's variables it has only those that find programs and libraries and
    set the language: a credential must not reach an example, nor a cache that lets
    one pass on this machine alone.
    """
    kept = ("PATH", "LANG", "LC_ALL", "LD_LIBRARY_PATH", "SYSTEMROOT")
    env = {name: os.environ[name] for name in kept if name in os.environ}
    temporary = home / "tmp"
    temporary.mkdir(parents=True)
    proxy = "http://{}:{}".format(*DEAD_PROXY)
    return env | {
        "HOME": str(home),
        "TMPDIR": str(temporary),
        # What Windows calls the two.
        "USERPROFILE": str(home),
        "TEMP": str(temporary),
        "TMP": str(temporary),
        "PYTHONUTF8": "1",
        # The model loaders of the engine, and those of Python.
        "UNI_CACHE_DIR": str(home / "models"),
        "HF_HOME": str(home / "hf"),
        "HF_ENDPOINT": proxy,
        "HF_HUB_OFFLINE": "1",
        "TRANSFORMERS_OFFLINE": "1",
        # Object stores ask the cloud's own address for credentials otherwise.
        "AWS_EC2_METADATA_DISABLED": "true",
        "HTTP_PROXY": proxy,
        "HTTPS_PROXY": proxy,
        "ALL_PROXY": proxy,
        "http_proxy": proxy,
        "https_proxy": proxy,
        "all_proxy": proxy,
        "NO_PROXY": "localhost,127.0.0.1,::1",
        "no_proxy": "localhost,127.0.0.1,::1",
    }


def run_script(page: Path, script: list[Block], hung_after: float) -> tuple[list, str]:
    """Run one script; answer with its failures and with what it printed."""
    with tempfile.TemporaryDirectory(prefix="doc-example-") as made:
        # The working directory reads back as its real path, and macOS's temporary
        # directory is behind a link; `HOME` has to have the same spelling.
        place = Path(made).resolve()
        (place / "cwd").mkdir()
        report = place / "report"
        task = {"page": str(page), "report": str(report)}
        task["blocks"] = [asdict(block) for block in script]
        output = place / "output"
        ended = ""
        with output.open("w") as sink:
            try:
                done = subprocess.run(
                    [sys.executable, "-I", str(Path(__file__).resolve()), "--child"],
                    input=json.dumps(task),
                    stdout=sink,
                    stderr=subprocess.STDOUT,
                    text=True,
                    cwd=place / "cwd",
                    env=environment(place / "home"),
                    timeout=hung_after,
                )
                if done.returncode:
                    ended = f"the process ended with status {done.returncode}"
            except subprocess.TimeoutExpired:
                ended = f"no end after {hung_after} s"
        printed = output.read_text(errors="replace")
        events = report.read_text().splitlines() if report.exists() else []
    failures: list[tuple[Block | None, str]] = []
    running: Block | None = None
    for event in map(json.loads, events):
        if "start" in event:
            running = script[event["start"]]
        elif "failed" in event:
            failures.append((script[event["failed"]], event["error"]))
        else:
            running = None
    if ended:
        after = " after the last block" if events else " before the first block"
        after = "" if running else after
        failures.append((running, f"{ended}{after}\n{printed[-3000:]}".rstrip()))
    return failures, printed


def run_page(
    path: Path,
    name: str | None = None,
    hung_after: float = HUNG_AFTER,
    show: Callable[[str], None] = lambda printed: None,
) -> list[str]:
    """Run a page; answer with one message for each thing that is wrong with it."""
    name = name or str(path)
    page = read_page(name, path.read_text(encoding="utf-8"))
    messages = list(page.errors)
    if messages:
        return messages  # What the page means to run is not known.
    for script in page.scripts:
        failures, printed = run_script(path.resolve(), script, hung_after)
        show(printed)
        for block, error in failures:
            where = f"{name}:{block.line}: {block.name()}" if block else name
            messages.append(f"{where} failed\n{textwrap.indent(error, '    ')}")
    return messages


def covered_pages() -> Iterator[tuple[str, bool]]:
    """Every covered page, and whether it uses `uni_pydantic`."""
    for entry in COVERED:
        base = ROOT / entry
        found = [base] if base.is_file() else sorted(base.rglob("*.md"))
        if not found:
            raise FileNotFoundError(f"no page under {entry}: COVERED is out of date")
        for path in found:
            uses = re.search(
                r"^\s*(?:from|import)\s+uni_pydantic\b",
                path.read_text(encoding="utf-8"),
                re.MULTILINE,
            )
            yield path.relative_to(ROOT).as_posix(), bool(uses)


def pages_for(pydantic: bool) -> list[str]:
    """The pages that one of the two suites runs; each is in exactly one."""
    return [name for name, uses in covered_pages() if uses == pydantic]


def check_page(name: str) -> None:
    messages = run_page(ROOT / name, name)
    assert not messages, "\n\n" + "\n\n".join(messages)


def command_line(arguments: list[str]) -> int:
    verbose = "-v" in arguments
    paths = [Path(a) for a in arguments if a != "-v"]
    if not paths:
        print((__doc__ or "").rstrip())
        return 2
    failed = False
    for path in paths:
        messages = run_page(path, show=print if verbose else lambda printed: None)
        failed |= bool(messages)
        print("\n\n".join(messages) if messages else f"{path}: ok")
    return int(failed)


# --- Tests ----------------------------------------------------------------------


def pytest_generate_tests(metafunc: Any) -> None:
    if "doc_page" in metafunc.fixturenames:
        metafunc.parametrize("doc_page", pages_for(pydantic=False))


def test_page(doc_page: str) -> None:
    check_page(doc_page)


def problems(tmp_path: Path, text: str, **options: Any) -> list[str]:
    page = tmp_path / "page.md"
    page.write_text(textwrap.dedent(text))
    return run_page(page, "page.md", **options)


def test_every_page_is_in_one_suite() -> None:
    names = [name for name, _ in covered_pages()]
    assert len(names) == len(set(names))
    both = pages_for(pydantic=True) + pages_for(pydantic=False)
    assert sorted(both) == sorted(names)
    assert "bindings/uni-pydantic/README.md" in pages_for(pydantic=True)
    assert "website/docs/getting-started/quickstart.md" in pages_for(pydantic=False)


def test_blocks_share_a_namespace_and_a_directory(tmp_path: Path) -> None:
    text = """
        ```python
        import os
        assert os.listdir() == []
        assert __name__ == "__main__"
        open("made", "w").close()
        ```
        === "Python"

            ```python title="x"
            async def two():
                return 2
            assert await two() == 2 and os.listdir() == ["made"]
            ```
        <!-- doc-run: fresh -->
        <!-- doc-run: setup
        value = 3
        -->
        ```python
        import os
        assert os.listdir() == [] and value == 3 and "two" not in globals()
        ```
        """
    assert problems(tmp_path, text) == []


def test_a_failure_names_page_line_and_block(tmp_path: Path) -> None:
    text = """\
        ```python
        good = 1
        ```

        ```python
        good += 1
        good / 0
        ```
        ```python
        def broken(:
        ```
        """
    first, second = problems(tmp_path, text)
    assert first.startswith("page.md:6: python block 2 (line 6) failed")
    assert "line 7" in first and "ZeroDivisionError" in first
    assert second.startswith("page.md:10: python block 3") and "SyntaxError" in second


def test_an_exit_and_a_hang_are_failures_of_their_block(tmp_path: Path) -> None:
    fence = "```python\n{}\n```\n"
    (left,) = problems(tmp_path, fence.format("import os; os._exit(3)"))
    assert "block 1" in left and "status 3" in left
    (left,) = problems(tmp_path, fence.format("raise SystemExit"))
    assert "block 1" in left and "SystemExit" in left
    hang = fence.format("import threading; threading.Event().wait()")
    # Which block it names depends on how far the process came in that time.
    (left,) = problems(tmp_path, hang, hung_after=3)
    assert "no end after 3 s" in left
    at_exit = "import atexit, os; atexit.register(os._exit, 4)"
    (left,) = problems(tmp_path, fence.format(at_exit))
    assert "status 4 after the last block" in left


def test_wrong_markers_are_errors(tmp_path: Path) -> None:
    block = "```python\n1\n```\n"
    wrong = {
        "<!-- doc-run: skip -->": "a skip is",
        '<!-- doc-run: skip reason=" " -->': "a skip is",
        "<!-- doc-run: skipp -->": "a skip is",
        "<!-- doc-run: slow -->": "unknown marker",
        "<!-- doc_run: fresh -->": "unknown marker",
        "<!--doc-run: fresh-->": "unknown marker",
        "text <!-- doc-run: fresh -->": "unknown marker",
        "<!-- doc-run: setup x = 1 -->": "unknown marker",
        "<!-- doc-run: setup\n-->": "empty",
        "<!-- doc-run: setup\nx = '-->'\n-->": "a setup ends",
        '<!-- doc-run: skip reason="r" -->\ntext': "no block that runs follows",
        '<!-- doc-run: skip reason="r" -->\n```rust\n```': "no block that runs",
        '<!-- doc-run: skip reason="r" -->\n```cypher\n```': "no block that runs",
        "<!-- doc-run: cypher -->\n<!-- doc-run: cypher -->": "already",
        "```cypher\nRETURN 1\n```\n<!-- doc-run: cypher -->": "above the first",
    }
    for marker, message in wrong.items():
        found = problems(tmp_path, f"{block}{marker}\n{block}")
        assert found and message in found[0], (marker, found)
        assert found[0].startswith("page.md:"), found
    assert "not closed" in problems(tmp_path, "```python\n1\n")[0]


def test_an_example_has_no_credentials_of_the_caller(
    tmp_path: Path, monkeypatch: Any
) -> None:
    names = ["OPENAI_API_KEY", "HF_TOKEN", "AWS_SECRET_ACCESS_KEY", "ANY_NAME"]
    for name in names:
        monkeypatch.setenv(name, "made up")
    text = f"""
        ```python
        import os
        from pathlib import Path
        assert not {names} & os.environ.keys()
        assert list(os.environ.values()).count("made up") == 0
        assert Path.home() == Path.cwd().parent / "home"
        assert [p.name for p in Path.home().iterdir()] == ["tmp"]
        ```
        """.replace("not [", "not {").replace("] &", "} &")
    assert problems(tmp_path, text) == []


def test_an_example_reaches_no_other_machine(tmp_path: Path) -> None:
    # The addresses are of the range reserved for documentation.
    for code in (
        "import socket; socket.create_connection(('192.0.2.1', 80), 1)",
        "import socket; socket.socket().connect_ex(('service.example', 80))",
        "import socket\n"
        "s = socket.socket(type=socket.SOCK_DGRAM); s.sendto(b'x', ('192.0.2.1', 80))",
        "import urllib.request; urllib.request.urlopen('https://service.example/')",
        "import asyncio; await asyncio.open_connection('192.0.2.1', 80)",
    ):
        (refused,) = problems(tmp_path, f"```python\n{code}\n```\n")
        assert "OutsideConnection" in refused, refused
        assert "mark the block `<!-- doc-run: skip" in refused, refused
    text = """
        ```python
        import socket
        with socket.create_server(("127.0.0.1", 0)) as server:
            socket.create_connection(server.getsockname()).close()
        ```
        """
    assert problems(tmp_path, text) == []


def test_a_page_that_runs_nothing_is_an_error(tmp_path: Path) -> None:
    skipped = '<!-- doc-run: skip reason="needs a model" -->\n\n```python\n1/0\n```\n'
    assert "every one is skipped" in problems(tmp_path, skipped)[0]
    assert problems(tmp_path, skipped + "```python\n1\n```\n") == []
    assert "doc-run: cypher" in problems(tmp_path, "```cypher\nRETURN 1\n```\n")[0]
    assert problems(tmp_path, "```bash\nls\n```\n") == []


def test_a_listing_of_the_package_is_not_run(tmp_path: Path) -> None:
    text = """
        ```python
        from uni_db import Uni
        ```
        ```python
        class Uni:
            '''A database.'''

            @staticmethod
            def open(path: Any) -> Undefined: ...
        ```
        ```python
        Uni.temporary()
        class Mine:
            def run(self) -> None: ...
        ```
        ```python
        class Mine:
            def run(self) -> int: ...
        Mine().run()
        ```
        """
    assert problems(tmp_path, text) == []
    own = "```python\nclass Mine:\n    def run(self) -> Undefined: ...\n```\n"
    assert "NameError" in problems(tmp_path, own)[0]


def test_cypher_blocks_run_statement_by_statement(tmp_path: Path) -> None:
    text = """
        <!-- doc-run: cypher -->
        ```python
        import uni_db
        db = uni_db.Uni.temporary()
        params = {"name": "Ada"}
        name, age = "not used", 36
        ```
        ```cypher
        // The schema.
        CREATE LABEL Person (name STRING, age INT)
        CREATE INDEX by_name FOR (p:Person) ON (p.name)
        CALL uni.schema.labels() YIELD label
        RETURN label
        ```
        ```cypher
        CREATE (:Person {name: $name, age: $age})

        // Only a comment.

        MATCH (p:Person) WHERE p.name = $name
        SET p.age = p.age + 1
        ```
        ```python
        rows = db.session().query("MATCH (p:Person) RETURN p.name AS n, p.age AS a")
        assert [(r["n"], r["a"]) for r in rows] == [("Ada", 37)]
        ```
        """
    assert problems(tmp_path, text) == []


def test_a_failing_cypher_statement_is_shown(tmp_path: Path) -> None:
    text = """\
        <!-- doc-run: cypher -->
        ```cypher
        RETURN 1
        ```
        ```python
        import uni_db
        db = uni_db.Uni.temporary()
        ```
        ```cypher
        RETURN 1 AS one

        MATCH (n) RETRUN n
        ```
        """
    no_db, wrong = problems(tmp_path, text)
    assert "page.md:3: cypher block 1" in no_db and "needs a database `db`" in no_db
    assert "page.md:10: cypher block 3" in wrong and "UniParseError" in wrong
    assert wrong.endswith("MATCH (n) RETRUN n") and "AS one" not in wrong


if __name__ == "__main__":
    if sys.argv[1:] == ["--child"]:
        child()
    else:
        sys.exit(command_line(sys.argv[1:]))
