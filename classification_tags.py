"""Holding-type and review-type tags for the TickTick earnings tasks (board #800).

JP 2026-12-14: *"After we finalize the familiarity I will want you to add these
tags to the earnings list you keep in TickTick as well so I can filter based on
holding type and review type."*

The input is Coverage Manager's `exports/earnings_classification.json`
(schema_version 1): per ticker, one of six classifications and its review type.
This module is the ONE place that maps those two strings to TickTick tags, reads
the export, and converges a task's tag list.

Three rules, each load-bearing:

1. **Unknown is not a classification.** A missing file, an unreadable file, a
   wrong `schema_version`, a ticker with no entry, or wording this module does
   not map all mean "leave the two facets exactly as they are on the task".
   Nothing is stripped and nothing is invented. CI reads Coverage Manager from a
   checkout of its remote, so "file absent" is the state production starts in.

2. **The two tags are a managed facet, not an ensured tag.** `Portfolio` or
   `Reported` are only ever added. A classification CHANGES (a name bought moves
   from general coverage to holdings), so the old tag has to come off in the same
   write or the task carries two answers to one question. Only tags in this
   module's own vocabulary are ever removed, by exact case-insensitive match,
   never by prefix: JP's own tag `review later` must survive.

3. **TickTick lowercases tags** (probe-verified 2026-08-12), so every comparison
   here is case-insensitive. A case-sensitive compare finds `Holding New`
   missing from `['holding new']` on every pass and rewrites the task for ever.

The write itself is gated twice: the export must be usable AND
`EARNINGS_CLASS_TAGS=1` must be set (`writes_enabled`). With the switch off the
reconcile still computes and logs what it WOULD change, so the held state is
visible in every run's log rather than silent.
"""
from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field
from pathlib import Path

logger = logging.getLogger("earnings_agent")

SCHEMA_VERSION = 1
EXPORT_FILENAME = "earnings_classification.json"
ENABLE_ENV = "EARNINGS_CLASS_TAGS"

# ── The vocabulary (JP may rename; change it HERE and nowhere else) ─────────
#
# Keys are the contract's wording, byte-identical to
# `earnings_review/review_queue.CLASSES`. Values are the TickTick tags.
#
# Why these names:
#   - Title-case words and spaces only, the character set every tag already
#     live in these lists uses (`Healthcare Services`, `Ready to Buy`). No
#     apostrophe, colon, slash or hyphen: none has been probed against the
#     TickTick API, and "Critic's Review" would be the first.
#   - Each kind shares a leading word so the two kinds read as two groups in
#     TickTick's tag list: `Holding ...` / `Coverage ...` for the holding type,
#     `Review ...` for the review type.
#   - None equals a sector tag, `REIT`, a Position tag or `Reported` once
#     lowercased. In particular the researching class is NOT tagged
#     `Researching`: that is the Position tag, and `earnings_review_coverage`
#     reads Position by exact tag match.
CLASSIFICATION_TAGS: dict[str, str] = {
    "Holdings (Newer holdings)": "Holding New",
    "Holdings (Ones I know well)": "Holding Known",
    "Researching actively to buy (maybe short)": "Active Research",
    "Bellwether companies": "Bellwether",
    "General coverage - New to me companies": "Coverage New",
    "General coverage (Core coverage familiar with)": "Coverage Familiar",
}

# Five distinct review types across the six classifications (Bellwether and
# "New to me" share `Sampling Review`).
REVIEW_TAGS: dict[str, str] = {
    "Clean the plate": "Review Clean the Plate",
    "Sampling or Scarf": "Review Sampling or Scarf",
    "Scarf": "Review Scarf",
    "Sampling Review": "Review Sampling",
    "Critic's Review": "Review Critic",
}

_CLASS_LOWER = frozenset(t.lower() for t in CLASSIFICATION_TAGS.values())
_REVIEW_LOWER = frozenset(t.lower() for t in REVIEW_TAGS.values())
MANAGED_LOWER = _CLASS_LOWER | _REVIEW_LOWER


def writes_enabled() -> bool:
    """Is the live tag write switched on? Exactly `"1"`, read at call time.

    Held for JP: nothing in this repo sets it. The workflows map the repo
    variable of the same name into the two steps that write TickTick, so the
    switch is `gh variable set EARNINGS_CLASS_TAGS --body 1` and the rollback is
    `gh variable delete EARNINGS_CLASS_TAGS`.
    """
    return os.environ.get(ENABLE_ENV, "") == "1"


@dataclass
class Classification:
    """What the export said, or why it could not be used.

    `status` is one of `ok`, `absent`, `unreadable`, `bad_schema`. Anything but
    `ok` means every ticker is unknown; `reason` says why in one line.
    """
    status: str
    reason: str = ""
    path: str = ""
    generated_at: str = ""
    names: dict = field(default_factory=dict)

    @property
    def usable(self) -> bool:
        return self.status == "ok"

    def facets(self, ticker: str) -> tuple[str, str] | None:
        """(classification tag, review tag) for a ticker, or None for unknown."""
        return self.explain(ticker)[0]

    def explain(self, ticker: str) -> tuple[tuple[str, str] | None, str]:
        """The facets, plus the reason when there are none."""
        if not self.usable:
            return None, self.reason or self.status
        entry = self.names.get(ticker)
        if not isinstance(entry, dict):
            return None, "no entry in the export"
        cls, rev = entry.get("classification"), entry.get("review_type")
        ctag = CLASSIFICATION_TAGS.get(cls) if isinstance(cls, str) else None
        rtag = REVIEW_TAGS.get(rev) if isinstance(rev, str) else None
        if ctag is None:
            return None, f"classification not in the vocabulary: {cls!r}"
        if rtag is None:
            return None, f"review type not in the vocabulary: {rev!r}"
        return (ctag, rtag), ""


def default_path() -> Path:
    from config import COVERAGE_MANAGER_PATH
    return Path(COVERAGE_MANAGER_PATH) / "exports" / EXPORT_FILENAME


def load(path: str | os.PathLike | None = None) -> Classification:
    """Read the export. NEVER raises: every failure is a status, not an error.

    An absent file is the expected state until Coverage Manager's export reaches
    its remote, so it is logged at INFO. The other failures are WARNINGs: the
    file is there and something is wrong with it. None of them is an error that
    reddens a run, because the consequence is only that two tags stay as they
    are.
    """
    p = Path(path) if path is not None else default_path()
    try:
        if not p.is_file():
            return Classification("absent", f"export not found at {p}", str(p))
        raw = json.loads(p.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError) as exc:
        logger.warning("Earnings classification export unreadable (%s): %s", p, exc)
        return Classification("unreadable", f"export unreadable: {exc}", str(p))
    if not isinstance(raw, dict):
        logger.warning("Earnings classification export is not a JSON object: %s", p)
        return Classification("bad_schema", "export is not a JSON object", str(p))
    version = raw.get("schema_version")
    # `is not True`-style strictness: JSON `true` == 1 in Python, and "1" is a
    # string. Neither is schema version 1.
    if type(version) is not int or version != SCHEMA_VERSION:
        logger.warning("Earnings classification export has schema_version %r, "
                       "this reader knows %d: %s", version, SCHEMA_VERSION, p)
        return Classification(
            "bad_schema", f"schema_version {version!r}, expected {SCHEMA_VERSION}", str(p))
    names = raw.get("names")
    if not isinstance(names, dict):
        logger.warning("Earnings classification export has no `names` object: %s", p)
        return Classification("bad_schema", "no `names` object", str(p))
    return Classification("ok", "", str(p), str(raw.get("generated_at") or ""), names)


def converge(existing: list[str] | None,
             facets: tuple[str, str] | None) -> list[str] | None:
    """Make `existing` carry exactly `facets` among the managed tags.

    Returns the new list, or None when nothing changes (the "no write" signal,
    same convention as `ticktick._merge_tags`). `facets=None` is unknown and
    always returns None: nothing is stripped, nothing is added.

    Every tag outside this module's vocabulary passes through untouched and in
    place. A managed tag that is already right stays where it is, so a
    converged task round-trips to None whatever order or case TickTick returns.
    """
    if facets is None:
        return None
    existing = list(existing or [])
    want = [facets[0], facets[1]]
    want_lower = {w.lower() for w in want}
    out: list[str] = []
    seen: set[str] = set()
    changed = False
    for tag in existing:
        low = (tag or "").strip().lower()
        if low in MANAGED_LOWER:
            if low not in want_lower or low in seen:
                changed = True          # a stale class/review tag, or a duplicate
                continue
            seen.add(low)
        out.append(tag)
    for w in want:
        if w.lower() not in seen:
            out.append(w)
            seen.add(w.lower())
            changed = True
    return out if changed else None


def kind_of(tag: str) -> str | None:
    """`classification`, `review`, or None for a tag this module does not manage."""
    low = (tag or "").strip().lower()
    if low in _CLASS_LOWER:
        return "classification"
    if low in _REVIEW_LOWER:
        return "review"
    return None
