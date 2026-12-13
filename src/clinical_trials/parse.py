"""Pure extraction helpers for raw ClinicalTrials.gov study dicts.

Every function is tolerant of missing sections: a malformed payload yields
``None`` fields, never an exception. Bronze lands the raw JSON regardless;
Silver decides what to quarantine.
"""

from __future__ import annotations

import re
from datetime import date

_NCT_ID_RE = re.compile(r"^NCT\d{8}$")
_FULL_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
_MONTH_DATE_RE = re.compile(r"^\d{4}-\d{2}$")
_YEAR_DATE_RE = re.compile(r"^\d{4}$")


def _dig(study: dict, *keys: str):
    node = study
    for key in keys:
        if not isinstance(node, dict):
            return None
        node = node.get(key)
    return node


def extract_nct_id(study: dict) -> str | None:
    """NCT ID from protocolSection.identificationModule.nctId, else None."""
    value = _dig(study, "protocolSection", "identificationModule", "nctId")
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def is_valid_nct_id(value: str | None) -> bool:
    return bool(value and _NCT_ID_RE.match(value))


def extract_last_update_post_date(study: dict) -> str | None:
    """Raw lastUpdatePostDateStruct.date string (may be partial), else None."""
    value = _dig(
        study, "protocolSection", "statusModule", "lastUpdatePostDateStruct", "date"
    )
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def parse_partial_date(raw: str | None) -> tuple[str | None, date | None, str | None]:
    """Parse a ClinicalTrials.gov date that may be partial.

    Returns ``(raw, parsed_date_or_None, precision)`` where precision is
    ``"day"`` / ``"month"`` / ``"year"`` / ``None``. Only a complete, valid
    ``yyyy-MM-dd`` produces a ``date``; ``yyyy`` and ``yyyy-MM`` keep their
    raw string and precision but are never coerced to Jan 1 / the 1st.
    Unrecognised shapes return ``(raw, None, None)``.
    """
    if raw is None:
        return None, None, None
    text = raw.strip()
    if not text:
        return None, None, None
    match = _FULL_DATE_RE.match(text)
    if match:
        try:
            parsed = date(int(match[1]), int(match[2]), int(match[3]))
        except ValueError:
            return text, None, None
        return text, parsed, "day"
    if _MONTH_DATE_RE.match(text):
        month = int(text[5:7])
        if 1 <= month <= 12:
            return text, None, "month"
        return text, None, None
    if _YEAR_DATE_RE.match(text):
        return text, None, "year"
    return text, None, None


def max_update_date(values: list[str | None]) -> str | None:
    """Max full ISO date among raw values; partial/invalid values ignored.

    ISO ``yyyy-MM-dd`` strings sort lexicographically, so the max string is
    the max date. Used for watermark advancement: only complete dates may
    move the watermark.
    """
    full = [v for v in values if v and parse_partial_date(v)[2] == "day"]
    return max(full) if full else None
