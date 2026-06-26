-- ----------------------------------------------------------------------------
-- 07-ods-acid.sql — BigQuery: ACID-replacement tables (4)
-- Translated from hive/ddl/07-ods-acid.hql.
--
-- Type mappings applied:
--   BIGINT  → INT64         STRING → STRING      TIMESTAMP → TIMESTAMP
--   DECIMAL(P,S) → NUMERIC(P,S)
-- Partition: none (small dimension-like tables, no time axis)
-- Cluster:   PK column (Hive CLUSTERED BY ... INTO N BUCKETS → CLUSTER BY)
-- Hive-only: CLUSTERED BY INTO BUCKETS, STORED AS ORC,
--            TBLPROPERTIES ('transactional'='true') all removed
-- ----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS ods.ods_client_acid (
  client_id                   INT64,
  client_code                 STRING,
  client_name                 STRING,
  industry                    STRING,
  hq_country                  STRING,
  status                      STRING,
  created_ts                  TIMESTAMP,
  updated_ts                  TIMESTAMP
)
CLUSTER BY client_id;

CREATE TABLE IF NOT EXISTS ods.ods_agent_acid (
  agent_id                    INT64,
  employee_no                 STRING,
  full_name                   STRING,
  email                       STRING,
  org_unit_id                 INT64,
  job_grade                   STRING,
  employment_type             STRING,
  hire_ts                     TIMESTAMP,
  term_ts                     TIMESTAMP,
  status                      STRING
)
CLUSTER BY agent_id;

CREATE TABLE IF NOT EXISTS ods.ods_ticket_acid (
  ticket_id                   INT64,
  ticket_no                   STRING,
  program_id                  INT64,
  category_id                 INT64,
  assigned_agent_id           INT64,
  priority                    STRING,
  status                      STRING,
  created_ts                  TIMESTAMP,
  updated_ts                  TIMESTAMP,
  resolved_ts                 TIMESTAMP
)
CLUSTER BY ticket_id;

CREATE TABLE IF NOT EXISTS ods.ods_invoice_acid (
  invoice_id                  INT64,
  invoice_no                  STRING,
  client_id                   INT64,
  program_id                  INT64,
  period_month                STRING,
  issued_ts                   TIMESTAMP,
  due_ts                      TIMESTAMP,
  currency                    STRING,
  total_amount                NUMERIC(14,2),
  status                      STRING
)
CLUSTER BY invoice_id;
