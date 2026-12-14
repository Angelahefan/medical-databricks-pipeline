# CI/CD workflow proposal — medical-databricks-pipeline

Mirrors the ASX pattern: checks on every push/PR, deploy only from
main behind a protected-environment approval, bundle deploy, then a
smoke verification. The workflow file itself must be added through
the GitHub web UI (`.github/workflows/ci-cd.yml`) — the Muse GitHub
App cannot push workflow files (ASX lesson).

## Prerequisites (Angela, one-time)

1. Fill the real workspace host into `databricks.yml` (see
   `docs/deployment.md` Option A step 2) and push.
2. Create a Databricks personal access token for CI in the Azure
   workspace (Settings → Developer → Access tokens), scoped to this
   workspace. Add GitHub repo secrets:
   - `DATABRICKS_HOST` — `https://adb-<...>.azuredatabricks.net`
   - `DATABRICKS_TOKEN` — the token (never in chat or code)
3. GitHub repo → Settings → Environments → create `dev`, required
   reviewer = Angela, deployment branches = main only.

## Proposed `.github/workflows/ci-cd.yml`

```yaml
name: CI/CD

on:
  push:
    branches: [main]
  pull_request:

concurrency:
  group: ct-dev-deploy
  cancel-in-progress: false

jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.11"
      - run: pip install -r requirements.txt -r requirements-dev.txt
      - run: ruff check src tests notebooks
      - run: pytest tests/unit -q
      - uses: databricks/setup-cli@v1.24.0
      - name: Bundle validate
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
        run: databricks bundle validate -t dev

  deploy:
    needs: check
    if: github.event_name == 'push' && github.ref == 'refs/heads/main'
    runs-on: ubuntu-latest
    environment: dev
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@v1.24.0
      - name: Bundle deploy
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
        run: databricks bundle deploy -t dev
```

Notes:

- `databricks/setup-cli` has no floating `v0`/`v1` tags — pin a real
  version (`v1.24.0` verified on ASX; bump deliberately).
- Every push to main queues a deploy that waits for Angela's
  approval in the `dev` environment, including doc-only pushes.
  That is the ASX behaviour; cancel stale approvals in the Actions
  UI instead of approving them.
- No integration-test job yet: the DQ notebook is the smoke check.
  After a deploy that changes pipeline code, Run now
  `ct_daily_pipeline` once and check `ops.pipeline_runs` +
  `ops.dq_results` (docs/deployment.md verification queries).
- The scheduled job itself is never triggered by CI; CI only
  deploys its definition.
