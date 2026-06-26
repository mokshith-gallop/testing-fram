-- ----------------------------------------------------------------------------
-- 02-staging-sqoop-mirrors.sql — BigQuery: Sqoop-landed RDBMS mirrors (27)
-- Translated from hive/ddl/02-staging-sqoop-mirrors.hql.
--
-- Type mappings applied:
--   BIGINT  → INT64         INT → INT64          STRING → STRING
--   BOOLEAN → BOOL          DECIMAL(P,S) → NUMERIC(P,S)
-- Partition: load_date STRING → DATE (time partition, DAY granularity)
-- Cluster:   source PK column (Hive CLUSTERED BY → CLUSTER BY, no bucket count)
-- Expiry:    90 days on all staging tables
-- Comments:  carried as OPTIONS(description=...) per EPOCH-POLICY.md
-- Hive-only: EXTERNAL, LOCATION, STORED AS, TBLPROPERTIES all removed
-- ----------------------------------------------------------------------------

-- ===== CRM (Oracle) tables [6] ==============================================

CREATE TABLE IF NOT EXISTS staging.stg_crm_client (
  client_id                   INT64,
  client_code                 STRING,
  client_name                 STRING,
  industry                    STRING,
  hq_country                  STRING,
  status                      STRING,
  created_ts                  INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  updated_ts                  INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY client_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_crm_client_contact (
  contact_id                  INT64,
  client_id                   INT64,
  full_name                   STRING,
  email                       STRING,
  phone                       STRING,
  role                        STRING,
  is_primary                  BOOL,
  created_ts                  INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY contact_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_crm_program (
  program_id                  INT64,
  client_id                   INT64,
  program_code                STRING,
  program_name                STRING,
  line_of_business            STRING,
  channel_mix                 STRING,
  site_code                   STRING,
  status                      STRING,
  go_live_ts                  INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  updated_ts                  INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY program_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_crm_contract (
  contract_id                 INT64,
  client_id                   INT64,
  program_id                  INT64,
  contract_no                 STRING,
  start_dt                    STRING OPTIONS(description='Oracle string YYYYMMDDHH24MISS (legacy)'),
  end_dt                      STRING OPTIONS(description='Oracle string YYYYMMDDHH24MISS (legacy)'),
  billing_model               STRING,
  currency                    STRING,
  signed_dt                   STRING OPTIONS(description='Oracle string YYYYMMDDHH24MISS (legacy)'),
  status                      STRING,
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY contract_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_crm_contract_line (
  contract_line_id            INT64,
  contract_id                 INT64,
  line_no                     INT64,
  service_code                STRING,
  uom                         STRING,
  unit_rate                   NUMERIC(12,4),
  min_commit                  NUMERIC(12,2),
  effective_dt                STRING OPTIONS(description='Oracle string YYYYMMDDHH24MISS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY contract_line_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_crm_sla_target (
  sla_target_id               INT64,
  program_id                  INT64,
  queue_id                    INT64,
  metric_code                 STRING,
  target_value                NUMERIC(10,4),
  penalty_pct                 NUMERIC(5,2),
  effective_ts                INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY sla_target_id
OPTIONS(partition_expiration_days=90);

-- ===== HR (hrms01) tables [5] ================================================

CREATE TABLE IF NOT EXISTS staging.stg_hr_agent (
  agent_id                    INT64,
  employee_no                 STRING,
  first_name                  STRING,
  last_name                   STRING,
  email                       STRING,
  org_unit_id                 INT64,
  job_grade                   STRING,
  employment_type             STRING,
  hire_ts                     INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  term_ts                     INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  status                      STRING,
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY agent_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_hr_org_unit (
  org_unit_id                 INT64,
  parent_unit_id              INT64,
  unit_code                   STRING,
  unit_name                   STRING,
  unit_type                   STRING,
  site_code                   STRING,
  cost_center                 STRING,
  created_ts                  INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY org_unit_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_hr_employment_event (
  event_id                    INT64,
  agent_id                    INT64,
  event_type                  STRING,
  event_ts                    INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  from_org_unit_id            INT64,
  to_org_unit_id              INT64,
  reason_code                 STRING,
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY event_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_hr_skill (
  skill_id                    INT64,
  skill_code                  STRING,
  skill_name                  STRING,
  skill_family                STRING,
  created_ts                  INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY skill_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_hr_agent_skill (
  agent_skill_id              INT64,
  agent_id                    INT64,
  skill_id                    INT64,
  proficiency                 INT64,
  certified                   BOOL,
  effective_ts                INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  expiry_ts                   INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY agent_skill_id
OPTIONS(partition_expiration_days=90);

-- ===== WFM (wfm01) tables [5] ===============================================

CREATE TABLE IF NOT EXISTS staging.stg_wfm_shift (
  shift_id                    INT64,
  shift_code                  STRING,
  shift_name                  STRING,
  start_hhmm                  STRING,
  end_hhmm                    STRING,
  overnight_flag              BOOL,
  site_code                   STRING,
  created_epoch               INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY shift_id
OPTIONS(partition_expiration_days=90);

-- stg_wfm_schedule: multi-column Hive partition (load_date, site_code)
-- collapsed to single BQ partition (load_date). site_code demoted to
-- regular column + first clustering key.
CREATE TABLE IF NOT EXISTS staging.stg_wfm_schedule (
  schedule_id                 INT64,
  agent_id                    INT64,
  shift_id                    INT64,
  sched_date                  STRING,
  start_epoch                 INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  end_epoch                   INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  paid_minutes                INT64,
  activity_code               STRING,
  site_code                   STRING,
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY site_code, schedule_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_wfm_adherence_event (
  adherence_event_id          INT64,
  agent_id                    INT64,
  schedule_id                 INT64,
  exception_type              STRING,
  start_epoch                 INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  end_epoch                   INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  approved_flag               BOOL,
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY adherence_event_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_wfm_forecast (
  forecast_id                 INT64,
  queue_id                    INT64,
  interval_start_epoch        INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  forecast_volume             INT64,
  forecast_aht_sec            INT64,
  required_fte                NUMERIC(8,2),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY forecast_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_wfm_timeoff_request (
  timeoff_id                  INT64,
  agent_id                    INT64,
  request_epoch               INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  start_date                  STRING,
  end_date                    STRING,
  timeoff_type                STRING,
  status                      STRING,
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY timeoff_id
OPTIONS(partition_expiration_days=90);

-- ===== Telephony (switchdb01) tables [5] =====================================

-- stg_tel_call: Hive CLUSTERED BY (call_id) INTO 16 BUCKETS → BQ CLUSTER BY call_id
CREATE TABLE IF NOT EXISTS staging.stg_tel_call (
  call_id                     INT64,
  ani                         STRING,
  dnis                        STRING,
  queue_id                    INT64,
  agent_id                    INT64,
  program_id                  INT64,
  start_epoch                 INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  answer_epoch                INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  end_epoch                   INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  disposition_code            STRING,
  direction                   STRING,
  recording_id                STRING,
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY call_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_tel_call_segment (
  segment_id                  INT64,
  call_id                     INT64,
  segment_no                  INT64,
  segment_type                STRING,
  start_epoch                 INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  end_epoch                   INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  agent_id                    INT64,
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY segment_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_tel_queue (
  queue_id                    INT64,
  queue_code                  STRING,
  queue_name                  STRING,
  program_id                  INT64,
  media_type                  STRING,
  priority                    INT64,
  created_epoch               INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY queue_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_tel_agent_state_event (
  state_event_id              INT64,
  agent_id                    INT64,
  state_code                  STRING,
  start_epoch                 INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  end_epoch                   INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  reason_code                 STRING,
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY state_event_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_tel_disposition_code (
  disposition_code            STRING,
  disposition_desc            STRING,
  category                    STRING,
  billable_flag               BOOL,
  created_epoch               INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY disposition_code
OPTIONS(partition_expiration_days=90);

-- ===== Ticketing (tixdb01) tables [3] ========================================

CREATE TABLE IF NOT EXISTS staging.stg_tkt_ticket (
  ticket_id                   INT64,
  ticket_no                   STRING,
  program_id                  INT64,
  category_id                 INT64,
  opened_by_agent_id          INT64,
  assigned_agent_id           INT64,
  interaction_ref             STRING,
  priority                    STRING,
  status                      STRING,
  created_ms                  INT64 OPTIONS(description='epoch MILLISECONDS (legacy)'),
  updated_ms                  INT64 OPTIONS(description='epoch MILLISECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY ticket_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_tkt_ticket_event (
  ticket_event_id             INT64,
  ticket_id                   INT64,
  event_type                  STRING,
  event_ms                    INT64 OPTIONS(description='epoch MILLISECONDS (legacy)'),
  actor_agent_id              INT64,
  old_value                   STRING,
  new_value                   STRING,
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY ticket_event_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_tkt_category (
  category_id                 INT64,
  category_code               STRING,
  category_name               STRING,
  sla_hours                   INT64,
  created_ms                  INT64 OPTIONS(description='epoch MILLISECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY category_id
OPTIONS(partition_expiration_days=90);

-- ===== Finance (findb01) tables [3] ==========================================

CREATE TABLE IF NOT EXISTS staging.stg_fin_invoice (
  invoice_id                  INT64,
  invoice_no                  STRING,
  client_id                   INT64,
  program_id                  INT64,
  period_month                STRING,
  issued_ts_sec               INT64 OPTIONS(description='name says seconds, values are milliseconds'),
  due_ts_sec                  INT64 OPTIONS(description='name says seconds, values are milliseconds'),
  currency                    STRING,
  total_amount                NUMERIC(14,2),
  status                      STRING,
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY invoice_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_fin_invoice_line (
  invoice_line_id             INT64,
  invoice_id                  INT64,
  contract_line_id            INT64,
  qty                         NUMERIC(12,2),
  unit_rate                   NUMERIC(12,4),
  line_amount                 NUMERIC(14,2),
  adjustment_flag             BOOL,
  created_ms                  INT64 OPTIONS(description='epoch MILLISECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY invoice_line_id
OPTIONS(partition_expiration_days=90);

CREATE TABLE IF NOT EXISTS staging.stg_fin_rate_card (
  rate_card_id                INT64,
  program_id                  INT64,
  service_code                STRING,
  rate                        NUMERIC(12,4),
  currency                    STRING,
  effective_ts                INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  expiry_ts                   INT64 OPTIONS(description='epoch SECONDS (legacy)'),
  load_date                   DATE
)
PARTITION BY load_date
CLUSTER BY rate_card_id
OPTIONS(partition_expiration_days=90);
