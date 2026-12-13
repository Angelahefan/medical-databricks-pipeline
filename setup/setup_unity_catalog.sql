-- setup_unity_catalog.sql
-- Record of the Unity Catalog objects for the ClinicalTrials.gov pipeline.
-- Created in the Azure/Databricks UI on 2026-12-13; this file is the
-- idempotent SQL equivalent for rebuilds and review. Run as a metastore /
-- catalog admin in workspace dbw-ct-dev (Australia East).
--
-- Azure-side prerequisites (done 2026-12-13, not SQL):
--   * Resource group rg-ct-dev1, Azure for Students subscription.
--   * ADLS Gen2 storage account stctdev2026b, container ct-dev,
--     hierarchical namespace enabled.
--   * Blob/container soft delete DISABLED on stctdev2026b: the DFS endpoint
--     rejects soft delete (external-location test failed with 409
--     "This endpoint does not support BlobStorageEvents or SoftDelete").
--   * Access connector ac-ct-dev (system-assigned managed identity) with
--     Storage Blob Data Contributor on the storage account.
--   * Storage credential cred_ct_adls and external location el_ct_dev were
--     created in Catalog Explorer (External Data) on 2026-12-13. The SQL
--     below recreates them only if they are missing; the access-connector
--     resource ID must be filled in from the Azure portal
--     (ac-ct-dev -> Properties -> Resource ID) before uncommenting.

-- Storage credential (UI-created 2026-12-13; uncomment to recreate):
-- CREATE STORAGE CREDENTIAL IF NOT EXISTS cred_ct_adls
-- WITH AZURE_MANAGED_IDENTITY (
--   ACCESS_CONNECTOR = '/subscriptions/<subscription-id>/resourceGroups/rg-ct-dev1/providers/Microsoft.Databricks/accessConnectors/ac-ct-dev'
-- )
-- COMMENT 'Managed identity ac-ct-dev for ADLS Gen2 stctdev2026b';

-- External location (UI-created 2026-12-13; uncomment to recreate):
-- CREATE EXTERNAL LOCATION IF NOT EXISTS el_ct_dev
-- URL 'abfss://ct-dev@stctdev2026b.dfs.core.windows.net/'
-- WITH (STORAGE CREDENTIAL cred_ct_adls)
-- COMMENT 'ClinicalTrials pipeline ADLS Gen2 container';

CREATE CATALOG IF NOT EXISTS ct_dev
MANAGED LOCATION 'abfss://ct-dev@stctdev2026b.dfs.core.windows.net/ct_dev'
COMMENT 'ClinicalTrials.gov batch pipeline (dev)';

CREATE SCHEMA IF NOT EXISTS ct_dev.bronze
MANAGED LOCATION 'abfss://ct-dev@stctdev2026b.dfs.core.windows.net/bronze'
COMMENT 'Raw API JSON, append-only';

CREATE SCHEMA IF NOT EXISTS ct_dev.silver
MANAGED LOCATION 'abfss://ct-dev@stctdev2026b.dfs.core.windows.net/silver'
COMMENT 'Cleaned studies + bridge tables, MERGE on nct_id';

CREATE SCHEMA IF NOT EXISTS ct_dev.gold
MANAGED LOCATION 'abfss://ct-dev@stctdev2026b.dfs.core.windows.net/gold'
COMMENT 'Fact trials + aggregates';

CREATE SCHEMA IF NOT EXISTS ct_dev.ops
MANAGED LOCATION 'abfss://ct-dev@stctdev2026b.dfs.core.windows.net/ops'
COMMENT 'pipeline_runs, watermarks, quarantine, dq_results, alerts';
