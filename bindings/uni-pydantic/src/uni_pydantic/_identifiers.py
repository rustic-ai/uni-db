# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Names the OGM writes into Cypher text, and the parameters it binds.

A label, an edge type or a property key is spliced into the statement, so it
must be a plain identifier; a value is always a bound parameter. Parameter
names are generated (``p0``, ``p1``, ...), never taken from a property key, so
a property cannot overwrite a parameter the statement itself uses (an edge
property named ``src`` used to replace the source vertex id).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from .exceptions import CypherInjectionError

# For ``fullmatch``: ``$`` also matches before a trailing newline.
IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def validate_identifier(name: object, kind: str) -> str:
    """Return ``name`` if it is a plain identifier, else refuse it.

    Raises:
        CypherInjectionError: ``name`` is not a string of letters, digits and
            underscores starting with a letter or underscore.
    """
    if not isinstance(name, str) or not IDENTIFIER_RE.fullmatch(name):
        raise CypherInjectionError(
            str(name),
            f"Invalid {kind} {name!r}: the OGM writes a {kind} into the Cypher "
            "text, so it must be a plain identifier (letters, digits and "
            "underscores, not starting with a digit). Rename it.",
        )
    return name


def bind_properties(
    props: Mapping[str, Any], prefix: str = "p"
) -> tuple[list[tuple[str, str]], dict[str, Any]]:
    """Pair each property key with a generated parameter name.

    The keys must already be validated. Returns ``[(key, param), ...]`` in
    the mapping's order and the parameter dict ``{param: value}``.
    """
    pairs = [(key, f"{prefix}{i}") for i, key in enumerate(props)]
    return pairs, {param: props[key] for key, param in pairs}
