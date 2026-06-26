-- ----------------------------------------------------------------------------
-- 01-create-datasets.sql — BigQuery datasets for the NBCS migration.
--
-- Three datasets mirror the Hive databases (staging / ods / dm).
-- BigQuery CREATE SCHEMA = CREATE DATASET.
-- NOTE: On the Gallop target handle the dataset is pre-provisioned and fixed;
-- this file documents intent. The runtime may reject CREATE SCHEMA if the
-- handle is scoped to a single dataset — that is expected and harmless.
-- ----------------------------------------------------------------------------

CREATE SCHEMA IF NOT EXISTS staging
  OPTIONS(description='Sqoop + SFTP landing mirrors (epoch dates live here)');

CREATE SCHEMA IF NOT EXISTS ods
  OPTIONS(description='Cleansed / conformed / merged (all TIMESTAMPs)');

CREATE SCHEMA IF NOT EXISTS dm
  OPTIONS(description='Dimensional marts + all views');
