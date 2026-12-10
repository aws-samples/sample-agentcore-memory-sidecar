"""Rule-based screening of memory record text (spec section 7)."""
import json
import re
from functools import cache
from pathlib import Path

RULES_FILE = Path(__file__).with_name("rules.json")


@cache
def _compiled() -> dict[str, list[re.Pattern]]:
    raw = json.loads(RULES_FILE.read_text())
    return {cat: [re.compile(p, re.IGNORECASE) for p in pats] for cat, pats in raw.items() if not cat.startswith("_")}


def check(text: str | None) -> list[str]:
    """Names of the rules the text matches, as 'category:pattern'. Empty list means clean."""
    hits = []
    for category, patterns in _compiled().items():
        for p in patterns:
            if p.search(text or ""):
                hits.append(f"{category}:{p.pattern}")
    return hits
