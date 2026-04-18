"""Snake-case column normalization for fangstdata CSV headers.

Handles æøå, parens for codes, hyphens, and other Norwegian quirks.
"""

import re
import unicodedata


_REPL = {
    "æ": "ae", "ø": "o", "å": "a",
    "Æ": "ae", "Ø": "o", "Å": "a",
}


def _strip_accents(s):
    nf = unicodedata.normalize("NFKD", s)
    return "".join(c for c in nf if not unicodedata.combining(c))


def to_snake(name):
    s = name.strip()
    for k, v in _REPL.items():
        s = s.replace(k, v)
    s = _strip_accents(s)
    s = s.replace("(kode)", "kode")
    s = re.sub(r"[^\w]+", "_", s)
    s = re.sub(r"_+", "_", s).strip("_").lower()
    return s


def column_map(headers):
    return {h: to_snake(h) for h in headers}
