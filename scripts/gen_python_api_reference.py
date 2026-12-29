#!/usr/bin/env python3
"""Generate the Python API symbol reference from `__init__.pyi`.

Why this exists
---------------
The tree carried **two** hand-maintained references for one surface — the
published `website/docs/reference/python-api.md` and the unpublished
`docs/complete_python_api.md` — 10k lines between them, neither generated. They
drifted independently, which is why each had invented methods the other lacked
(`xervo.rerank`, `session.profile_with`). Hand-merging them would have
propagated fiction from both into one file.

`__init__.pyi` is the single thing the bindings are actually typed against, so
it is the only honest source. This emits the complete symbol surface from it.
Prose, quick starts and worked examples stay in the hand-written guide; this
page is the exhaustive index the guide links into.

Usage
-----
    python3 scripts/gen_python_api_reference.py           # write the page
    python3 scripts/gen_python_api_reference.py --check   # CI: fail if stale
"""

from __future__ import annotations

import ast
import re
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PYI = ROOT / "bindings/uni-db/uni_db/__init__.pyi"
OUT = ROOT / "website/docs/reference/python-api-symbols.md"

BANNER = (
    "<!-- GENERATED FILE — DO NOT EDIT.\n"
    "     Regenerate with: python3 scripts/gen_python_api_reference.py\n"
    "     Source of truth: bindings/uni-db/uni_db/__init__.pyi -->\n"
)


def workspace_version() -> str:
    with (ROOT / "Cargo.toml").open("rb") as fh:
        return str(tomllib.load(fh)["workspace"]["package"]["version"])


#: Where one sentence ends and the next begins. An abbreviation is no end.
SENTENCE_END = re.compile(r"(?<!e\.g)(?<!i\.e)(?<!vs)(?<=[.!?])\s+(?=[A-Z`\"'*(])")

#: Methods that exist only in a wheel built with a feature of
#: `bindings/uni-db/Cargo.toml`. The published wheels have none of these features.
NEEDS_FEATURE = {
    "load_wasm_component": "wasm-plugins",
    "load_wasm_extism": "extism-plugins",
}


def first_sentence(node: ast.AST) -> str:
    """First sentence of a docstring, flattened to one line."""
    doc = ast.get_docstring(node)  # type: ignore[arg-type]
    if not doc:
        return ""
    paragraph = " ".join(re.split(r"\n\s*\n", doc.strip())[0].split())
    return SENTENCE_END.split(paragraph)[0].replace("|", r"\|")


def description(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    """What the table says of a function."""
    text = first_sentence(fn)
    if feature := NEEDS_FEATURE.get(fn.name):
        text += (
            f" Not in the published wheels: build from source with `--features {feature}`."
        )
    return text.strip() or "—"


def decorators(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> set[str]:
    return {d.id for d in fn.decorator_list if isinstance(d, ast.Name)}


def render_constructor(cls: str, fn: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    """`Cls(args)` of a class's `__new__` or `__init__`."""
    return f"{cls}{render_signature(fn).removeprefix(fn.name).split(' -> ')[0]}"


def render_signature(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> str:
    """Reconstruct `name(args) -> ret` from the stub's AST.

    A property is read, not called, so it is rendered as `name: ret`.
    """
    if "property" in decorators(fn):
        return f"{fn.name}: {ast.unparse(fn.returns)}" if fn.returns else fn.name
    try:
        args = ast.unparse(fn.args)
    except Exception:  # noqa: BLE001 - defensive; stub syntax is ours
        args = "..."
    # What the method is called on is noise in a method table. The first argument
    # of a static method is the caller's, whatever its name.
    if "staticmethod" not in decorators(fn) or fn.name == "__new__":
        args = re.sub(r"^(?:self|_?cls)(?:, /)?(?:, |$)", "", args)
    ret = f" -> {ast.unparse(fn.returns)}" if fn.returns else ""
    prefix = "async " if isinstance(fn, ast.AsyncFunctionDef) else ""
    return f"{prefix}{fn.name}({args}){ret}"


def is_public(name: str) -> bool:
    return not name.startswith("_") or name in {"__enter__", "__exit__", "__getitem__"}


def class_constants(cls: ast.ClassDef) -> list[str]:
    """Names of a class's members typed as the class itself (enum members).

    A PyO3 enum's variants are class attributes holding instances of the
    class; the stub spells each as ``Name: ClassVar[Cls]``.
    """
    names = []
    for n in cls.body:
        if not (isinstance(n, ast.AnnAssign) and isinstance(n.target, ast.Name)):
            continue
        ann = n.annotation
        if (
            isinstance(ann, ast.Subscript)
            and isinstance(ann.value, ast.Name)
            and ann.value.id == "ClassVar"
            and isinstance(ann.slice, ast.Name)
            and ann.slice.id == cls.name
        ):
            names.append(n.target.id)
    return names


def module_symbols(tree: ast.Module) -> list[str]:
    """Markdown for the module-level functions and constants of the stub."""
    functions = [
        n
        for n in tree.body
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and is_public(n.name)
    ]
    constants = [
        n
        for n in tree.body
        if isinstance(n, ast.AnnAssign)
        and isinstance(n.target, ast.Name)
        and is_public(n.target.id)
    ]
    out: list[str] = []
    if not functions and not constants:
        return out
    out.append("## Module `uni_db`\n")
    out.append("Functions and constants importable from `uni_db` itself.\n")
    if functions:
        out.append("| Signature | Description |")
        out.append("|---|---|")
        for fn in functions:
            out.append(f"| `{render_signature(fn)}` | {description(fn)} |")
        out.append("")
    if constants:
        out.append("**Constants**\n")
        out.append("| Name | Type |")
        out.append("|---|---|")
        for c in constants:
            assert isinstance(c.target, ast.Name)
            out.append(f"| `{c.target.id}` | `{ast.unparse(c.annotation)}` |")
        out.append("")
    out.append("---\n")
    return out


def build() -> str:
    tree = ast.parse(PYI.read_text())
    classes = [n for n in tree.body if isinstance(n, ast.ClassDef)]
    n_functions = sum(
        1
        for n in tree.body
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and is_public(n.name)
    )

    out: list[str] = [
        BANNER,
        "# Python API — Symbol Reference\n",
        f"Complete symbol surface of the `uni_db` Python bindings, "
        f"**generated from `bindings/uni-db/uni_db/__init__.pyi`** at version "
        f"{workspace_version()}.\n",
        "This page is exhaustive and always in sync with the type stubs — it is "
        "regenerated in CI. For narrative documentation, worked examples and the "
        "recommended patterns, start at the [Python API guide](python-api.md).\n",
        f"**{len(classes)} classes, {n_functions} module functions.**\n",
        "---\n",
    ]
    out.extend(module_symbols(tree))

    for cls in sorted(classes, key=lambda c: c.name):
        if not is_public(cls.name):
            continue
        bases = ", ".join(ast.unparse(b) for b in cls.bases)
        heading = f"## `{cls.name}`" + (f" — extends `{bases}`" if bases else "")
        out.append(heading + "\n")
        if summary := first_sentence(cls):
            out.append(summary + "\n")

        methods = [
            n
            for n in cls.body
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and is_public(n.name)
        ]
        constructors = [
            n
            for n in cls.body
            if isinstance(n, ast.FunctionDef) and n.name in {"__new__", "__init__"}
        ]
        if methods or constructors:
            out.append("| Signature | Description |")
            out.append("|---|---|")
            for c in constructors:
                out.append(
                    f"| `{render_constructor(cls.name, c)}` *(constructor)* "
                    f"| {description(c)} |"
                )
            for m in methods:
                mark = ""
                for decorator, text in (
                    ("staticmethod", "static"),
                    ("classmethod", "class method"),
                    ("property", "property"),
                ):
                    if decorator in decorators(m):
                        mark = f" *({text})*"
                out.append(
                    f"| `{render_signature(m)}`{mark} | {description(m)} |"
                )
            out.append("")

        members = class_constants(cls)
        if members:
            out.append("**Members**\n")
            out.append(", ".join(f"`{cls.name}.{m}`" for m in members) + "\n")

        fields = [
            n
            for n in cls.body
            if isinstance(n, ast.AnnAssign)
            and isinstance(n.target, ast.Name)
            and is_public(n.target.id)
            and n.target.id not in members
        ]
        if fields:
            out.append("**Attributes**\n")
            out.append("| Name | Type |")
            out.append("|---|---|")
            for f in fields:
                assert isinstance(f.target, ast.Name)
                out.append(f"| `{f.target.id}` | `{ast.unparse(f.annotation)}` |")
            out.append("")

        out.append("---\n")

    return "\n".join(out) + "\n"


def main() -> int:
    content = build()
    check = "--check" in sys.argv

    if check:
        current = OUT.read_text() if OUT.exists() else ""
        if current != content:
            print(f"{OUT.relative_to(ROOT)} is STALE.")
            print("Regenerate with: python3 scripts/gen_python_api_reference.py")
            if current:
                diff = subprocess.run(
                    ["diff", "-u", str(OUT), "-"],
                    input=content,
                    text=True,
                    capture_output=True,
                )
                print(diff.stdout[:3000])
            return 1
        print(f"OK: {OUT.relative_to(ROOT)} is up to date")
        return 0

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(content)
    print(f"Wrote {OUT.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
