"""Minimal chat box over the trial_search snapshot (MVP Step 4).

Databricks App, demos only: Start for the demo, then Stop — the app
bills hourly while running. Loads the Parquet snapshot from the Unity
Catalog volume into memory at startup; questions need no SQL
warehouse and no vector endpoint.
"""

from __future__ import annotations

import io
import json
import os
import urllib.request

import pandas as pd
import streamlit as st
from search import EMBEDDING_MODEL, LLM_MODEL, answer_question

SNAPSHOT_PATH = os.environ.get(
    "TRIAL_SEARCH_SNAPSHOT",
    "/Volumes/ct_dev/gold/trial_search_snapshot/trial_search.parquet",
)


def _auth_headers() -> dict:
    # Databricks Apps inject OAuth client credentials for the app
    # service principal, not a PAT; the SDK exchanges them. Locally,
    # DATABRICKS_TOKEN still works as a fallback.
    if os.environ.get("DATABRICKS_TOKEN"):
        return {"Authorization": f"Bearer {os.environ['DATABRICKS_TOKEN']}"}
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient().config.authenticate()


def _endpoint(model: str, payload: dict) -> dict:
    host = os.environ["DATABRICKS_HOST"].rstrip("/")
    if not host.startswith("http"):
        host = "https://" + host
    request = urllib.request.Request(
        f"{host}/serving-endpoints/{model}/invocations",
        data=json.dumps(payload).encode("utf-8"),
        headers={**_auth_headers(), "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=120) as response:
        return json.loads(response.read())


def llm(prompt: str) -> str:
    result = _endpoint(
        LLM_MODEL,
        {"messages": [{"role": "user", "content": prompt}], "max_tokens": 800},
    )
    content = result["choices"][0]["message"]["content"]
    # gpt-oss may return reasoning + text blocks; keep text only.
    if isinstance(content, list):
        return "".join(
            block.get("text", "") for block in content
            if block.get("type") in (None, "text")
        )
    return content


def embed(text: str) -> list[float]:
    result = _endpoint(EMBEDDING_MODEL, {"input": [text]})
    return result["data"][0]["embedding"]


@st.cache_data
def load_snapshot() -> tuple[pd.DataFrame, str]:
    if os.path.exists(SNAPSHOT_PATH):
        df = pd.read_parquet(SNAPSHOT_PATH)
    else:
        # Databricks Apps do not mount /Volumes as a local filesystem,
        # so pd.read_parquet("/Volumes/...") raises FileNotFoundError
        # even with READ VOLUME granted. Download via the Files API
        # (app service principal identity) and read from memory.
        from databricks.sdk import WorkspaceClient

        client = WorkspaceClient()
        # Spark writes a Parquet dataset directory, not one file:
        # download each part file and concat.
        frames = []
        for entry in client.files.list_directory_contents(SNAPSHOT_PATH):
            if entry.path.endswith(".parquet"):
                data = client.files.download(entry.path).contents.read()
                frames.append(pd.read_parquet(io.BytesIO(data)))
        df = pd.concat(frames, ignore_index=True)
    snapshot_date = str(df["snapshot_date"].iloc[0]) if len(df) else "unknown"
    return df, snapshot_date


def main() -> None:
    st.title("Clinical trial search")
    st.caption(
        "Diabetes (including prediabetes) and Alzheimer's trials only. "
        "Trial listings, not medical advice."
    )
    df, snapshot_date = load_snapshot()
    st.caption(f"{len(df)} trials, data snapshot {snapshot_date}.")
    question = st.text_input("Ask about trials")
    if st.button("Ask") and question.strip():
        print(f"question: {question}")  # app stdout log (MVP)
        result = answer_question(df, question, llm, embed, snapshot_date)
        print(f"kind={result['kind']} ids={result['retrieved_ids']}")
        st.write(result["text"])


if __name__ == "__main__":
    main()
