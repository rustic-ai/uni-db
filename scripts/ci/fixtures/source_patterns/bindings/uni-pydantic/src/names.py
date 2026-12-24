"""Fixture for query-text."""
import re

BAD = re.compile(r"^[a-z]+$")
GOOD = re.compile(r"[a-z]+")
PRICE = re.compile(r"\$[0-9]+")
