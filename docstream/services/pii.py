import re
from typing import Iterable, Iterator, Tuple

EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
PHONE = re.compile(r"(?:(?:\+\d{1,3}[\s-]?)?(?:\(\d{3}\)|\d{3})[\s-]?\d{3}[\s-]?\d{4})")
SSN = re.compile(r"\b\d{3}-\d{2}-\d{4}\b")
CC = re.compile(r"\b(?:\d[ -]*?){13,19}\b")

PII_PATTERNS = {
    "EMAIL": EMAIL,
    "PHONE": PHONE,
    "SSN": SSN,
    "CC": CC,
}

def find_pii_spans(text: str) -> Iterator[Tuple[str, int, int]]:
    """Yield (label, start, end) for matches in text."""
    for label, pattern in PII_PATTERNS.items():
        for m in pattern.finditer(text):
            yield (label, m.start(), m.end())
