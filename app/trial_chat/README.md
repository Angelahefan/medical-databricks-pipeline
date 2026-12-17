# Trial chat app (MVP Step 4)

Minimal Streamlit chat over the `gold.trial_search` Parquet snapshot
in the Unity Catalog volume. Search logic lives in `search.py` in this
folder so the app can import it.

## Deploy (Angela, Databricks UI)
Compute → Apps → Create app → source = this folder
(`app/trial_chat`) in the Git folder / workspace files.

## Service principal permissions (least privilege)
The app's service principal needs only:
- `USE CATALOG` on `ct_dev`, `USE SCHEMA` on `ct_dev.gold`
- `READ VOLUME` on `ct_dev.gold.trial_search_snapshot`
- Query access to the two Foundation Model endpoints:
  `databricks-qwen3-embedding-0-6b`, `databricks-gpt-oss-20b`
Nothing else — no table writes, no warehouse.

## Cost rule
The app bills hourly while running (~US$0.48/hr Medium estimate).
**Start for the demo, then Stop** (Compute → Apps → app → Stop).
Never leave it running.
