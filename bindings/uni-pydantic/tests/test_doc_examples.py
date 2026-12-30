# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Run the examples of the documentation pages that use ``uni_pydantic``.

The runner, its markers and the choice of pages are in
``bindings/uni-db/tests/test_doc_examples.py``; that suite runs all other pages.
"""

import importlib.util
import sys
from pathlib import Path

import pytest

RUNNER = Path(__file__).resolve().parents[2] / "uni-db/tests/test_doc_examples.py"

spec = importlib.util.spec_from_file_location("uni_db_doc_examples", RUNNER)
assert spec is not None and spec.loader is not None
runner = importlib.util.module_from_spec(spec)
# Its dataclasses look their module up by name.
sys.modules[spec.name] = runner
spec.loader.exec_module(runner)


@pytest.mark.parametrize("doc_page", runner.pages_for(pydantic=True))
def test_page(doc_page: str) -> None:
    runner.check_page(doc_page)
