"""Trial chat search logic (MVP plan Step 3).

Pure logic over the Parquet snapshot loaded into memory: LLM question
parsing to validated JSON, pandas metadata filtering, exact count,
cosine-similarity top-8 search, NCT direct lookup, and grounded
answer generation with a citation code-check. LLM/embedding calls are
injected callables so unit tests run without Databricks; the app
wires them to Foundation Model serving endpoints.
"""

from __future__ import annotations

import json
import re

import numpy as np
import pandas as pd

EMBEDDING_MODEL = "databricks-qwen3-embedding-0-6b"
LLM_MODEL = "databricks-gpt-oss-20b"
TOP_K = 8
NCT_RE = re.compile(r"NCT\d{8}", re.IGNORECASE)

ALLOWED = {
    "intent": {"count", "search", "refuse"},
    "cohort": {"diabetes", "alzheimer", None},
    "phase": {"PHASE1", "PHASE2", "PHASE3", "PHASE4", "EARLY_PHASE1", "NA", None},
    # Full ClinicalTrials.gov enum, matching silver KNOWN_OVERALL_STATUSES.
    "overall_status": {
        "ACTIVE_NOT_RECRUITING", "APPROVED_FOR_MARKETING", "AVAILABLE",
        "COMPLETED", "ENROLLING_BY_INVITATION", "INVESTIGATIONAL",
        "NO_LONGER_AVAILABLE", "NOT_YET_RECRUITING", "RECRUITING",
        "SUSPENDED", "TEMPORARILY_NOT_AVAILABLE", "TERMINATED",
        "UNKNOWN", "WITHDRAWN", "WITHHELD", None,
    },
    "sex": {"ALL", "FEMALE", "MALE", None},
}

PARSER_PROMPT = """You parse questions about clinical trials.
Scope: diabetes (including prediabetes) and Alzheimer's trials only.
Reply with ONLY a JSON object, no other text:
{"intent": "count"|"search"|"refuse",
 "cohort": "diabetes"|"alzheimer"|null,
 "phase": "PHASE1"|"PHASE2"|"PHASE3"|"PHASE4"|null,
 "overall_status": "RECRUITING"|"COMPLETED"|...|null,
 "country": string|null, "age": number|null,
 "sex": "ALL"|"FEMALE"|"MALE"|null}
Use "refuse" for anything outside diabetes/Alzheimer's trials.
Question: {question}"""

ANSWER_PROMPT = """Answer the question using ONLY the trials below.
Cite every trial you mention by its NCT ID, e.g. (NCT01234567).
If the trials do not answer the question, say so. Do not invent trials.
Note: age/sex screening uses registry age limits only, not full
eligibility criteria.

Trials:
{trials}

Question: {question}"""


class ParseError(ValueError):
    """LLM parser output invalid; caller asks user to rephrase."""


def validate_parsed(raw: dict) -> dict:
    if not isinstance(raw, dict):
        raise ParseError("parser output is not an object")
    parsed = {}
    for field, allowed in ALLOWED.items():
        value = raw.get(field)
        if isinstance(value, str) and field != "intent":
            value = value.upper() if field != "cohort" else value.lower()
        if value not in allowed:
            raise ParseError(f"invalid {field}: {value!r}")
        parsed[field] = value
    country = raw.get("country")
    if country is not None and not isinstance(country, str):
        raise ParseError("invalid country")
    parsed["country"] = country
    age = raw.get("age")
    if age is not None and (
        isinstance(age, bool)
        or not (isinstance(age, (int, float)) and 0 <= age <= 120)
    ):
        raise ParseError("invalid age")
    parsed["age"] = age
    return parsed


def parse_question(question: str, llm) -> dict:
    """llm(prompt) -> str. Raises ParseError on invalid JSON/values."""
    text = llm(PARSER_PROMPT.replace("{question}", question))
    match = re.search(r"\{.*\}", text, re.DOTALL)
    if not match:
        raise ParseError("no JSON in parser output")
    try:
        raw = json.loads(match.group(0))
    except json.JSONDecodeError as exc:
        raise ParseError(f"bad JSON: {exc}") from exc
    return validate_parsed(raw)


def apply_filters(df: pd.DataFrame, parsed: dict) -> pd.DataFrame:
    out = df
    if parsed.get("cohort"):
        out = out[out["cohorts"].apply(lambda c: parsed["cohort"] in list(c))]
    if parsed.get("phase"):
        # phase is STRING like 'PHASE1/PHASE2' in silver/gold.
        out = out[out["phase"].fillna("").str.split("/").apply(
            lambda parts: parsed["phase"] in parts)]
    if parsed.get("overall_status"):
        out = out[out["overall_status"] == parsed["overall_status"]]
    if parsed.get("country"):
        wanted = parsed["country"].lower()
        out = out[out["countries"].apply(
            lambda cs: any(str(c).lower() == wanted for c in cs))]
    if parsed.get("age") is not None:
        age = parsed["age"]
        out = out[
            (out["min_age_years"].isna() | (out["min_age_years"] <= age))
            & (out["max_age_years"].isna() | (out["max_age_years"] >= age))
        ]
    if parsed.get("sex") and parsed["sex"] != "ALL":
        out = out[out["sex"].isin([parsed["sex"], "ALL"])]
    return out


def count_trials(df: pd.DataFrame, parsed: dict) -> int:
    return int(apply_filters(df, parsed)["nct_id"].nunique())


def cosine_top_k(df: pd.DataFrame, query_embedding, k: int = TOP_K) -> pd.DataFrame:
    df = df[df["embedding"].notna()]
    if df.empty:
        return df
    matrix = np.stack(df["embedding"].apply(lambda e: np.asarray(e, dtype=float)))
    query = np.asarray(query_embedding, dtype=float)
    denom = np.linalg.norm(matrix, axis=1) * np.linalg.norm(query)
    denom[denom == 0] = np.inf
    scores = matrix @ query / denom
    order = np.argsort(-scores)[:k]
    result = df.iloc[order].copy()
    result["score"] = scores[order]
    return result


def search_trials(df: pd.DataFrame, parsed: dict, question: str, embed) -> pd.DataFrame:
    nct = NCT_RE.search(question)
    if nct:
        hit = df[df["nct_id"].str.upper() == nct.group(0).upper()]
        return hit.head(1)
    filtered = apply_filters(df, parsed)
    return cosine_top_k(filtered, embed(question))


def check_citations(answer: str, retrieved_ids: set[str]) -> bool:
    cited = {m.upper() for m in NCT_RE.findall(answer)}
    return cited.issubset({i.upper() for i in retrieved_ids})


def answer_question(df: pd.DataFrame, question: str, llm, embed,
                    snapshot_date: str) -> dict:
    """Full path. Returns {kind, text, retrieved_ids, snapshot_date}."""
    if NCT_RE.search(question):
        parsed = {"intent": "search"}
    else:
        try:
            parsed = parse_question(question, llm)
        except ParseError:
            return {"kind": "rephrase", "snapshot_date": snapshot_date,
                    "text": "I couldn't parse that question. Please rephrase it.",
                    "retrieved_ids": []}
    if parsed["intent"] == "refuse":
        return {"kind": "refuse", "snapshot_date": snapshot_date,
                "text": "I only cover diabetes (including prediabetes) and "
                        "Alzheimer's trials in this snapshot.",
                "retrieved_ids": []}
    if parsed["intent"] == "count":
        n = count_trials(df, parsed)
        filters = {k: v for k, v in parsed.items()
                   if k != "intent" and v is not None}
        return {"kind": "count", "snapshot_date": snapshot_date,
                "text": f"{n} trials match {filters} "
                        f"(data snapshot {snapshot_date}).",
                "retrieved_ids": []}
    hits = search_trials(df, parsed, question, embed)
    if hits.empty:
        return {"kind": "search", "snapshot_date": snapshot_date,
                "text": "No trials in the cohort match those filters. "
                        "I have not relaxed them.",
                "retrieved_ids": []}
    trials_text = "\n\n".join(
        f"{row.nct_id}: {row.chunk_text}" for row in hits.itertuples()
    )
    answer = llm(ANSWER_PROMPT.replace("{trials}", trials_text).replace("{question}", question))
    ids = list(hits["nct_id"])
    if not check_citations(answer, set(ids)):
        return {"kind": "search", "snapshot_date": snapshot_date,
                "text": "The generated answer cited trials that were not "
                        "retrieved, so it was discarded. Retrieved: "
                        + ", ".join(ids),
                "retrieved_ids": ids}
    return {"kind": "search", "snapshot_date": snapshot_date,
            "text": answer + f"\n\n(Data snapshot {snapshot_date}.)",
            "retrieved_ids": ids}
