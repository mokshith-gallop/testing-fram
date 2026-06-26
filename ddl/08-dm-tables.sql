-- ----------------------------------------------------------------------------
-- 08-dm-tables.sql — BigQuery: dimensions (9), facts (9), aggregates (7)
-- Translated from hive/ddl/08-dm-tables.hql.
--
-- Type mappings applied:
--   BIGINT  → INT64         INT → INT64          STRING → STRING
--   BOOLEAN → BOOL          TIMESTAMP → TIMESTAMP
--   DECIMAL(P,S) → NUMERIC(P,S)
--
-- Dimensions (9): no partitioning; cluster by surrogate key.
-- fact_interaction: integer-range partition on date_key (20000101–20991231);
--   multi-column Hive partition (date_key, channel) collapsed — channel
--   demoted to regular column + first clustering key.
--   Hive CLUSTERED BY (agent_sk) INTO 16 BUCKETS absorbed into CLUSTER BY.
-- Other facts (8): integer-range on date_key, or DATE on period_month.
-- Aggregates (7): integer-range on date_key/week_start_key, or DATE on
--   period_month. Cluster by group-by columns.
-- Hive-only: STORED AS PARQUET, TBLPROPERTIES removed
-- ----------------------------------------------------------------------------

-- ===== Dimensions (9) ========================================================

CREATE TABLE IF NOT EXISTS dm.dim_date (
  date_key                    INT64,
  full_date                   STRING,
  day_of_week                 INT64,
  day_name                    STRING,
  week_of_year                INT64,
  month_no                    INT64,
  month_name                  STRING,
  quarter_no                  INT64,
  year_no                     INT64,
  is_weekend                  BOOL,
  is_holiday_us               BOOL,
  fiscal_period               STRING
)
CLUSTER BY date_key;

CREATE TABLE IF NOT EXISTS dm.dim_agent (
  agent_sk                    INT64,
  agent_id                    INT64,
  employee_no                 STRING,
  full_name                   STRING,
  job_grade                   STRING,
  employment_type             STRING,
  org_unit_id                 INT64,
  team_name                   STRING,
  site_code                   STRING,
  status                      STRING,
  hire_date_key               INT64,
  is_current                  BOOL
)
CLUSTER BY agent_sk;

CREATE TABLE IF NOT EXISTS dm.dim_client (
  client_sk                   INT64,
  client_id                   INT64,
  client_code                 STRING,
  client_name                 STRING,
  industry                    STRING,
  hq_country                  STRING,
  primary_contact_name        STRING,
  primary_contact_email       STRING,
  status                      STRING
)
CLUSTER BY client_sk;

CREATE TABLE IF NOT EXISTS dm.dim_program (
  program_sk                  INT64,
  program_id                  INT64,
  program_code                STRING,
  program_name                STRING,
  client_id                   INT64,
  line_of_business            STRING,
  channel_mix                 STRING,
  site_code                   STRING,
  billing_model               STRING,
  status                      STRING,
  go_live_date_key            INT64
)
CLUSTER BY program_sk;

CREATE TABLE IF NOT EXISTS dm.dim_queue (
  queue_sk                    INT64,
  queue_id                    INT64,
  queue_code                  STRING,
  queue_name                  STRING,
  program_id                  INT64,
  media_type                  STRING,
  priority                    INT64
)
CLUSTER BY queue_sk;

CREATE TABLE IF NOT EXISTS dm.dim_site (
  site_sk                     INT64,
  site_code                   STRING,
  site_name                   STRING,
  region                      STRING,
  country                     STRING,
  timezone                    STRING
)
CLUSTER BY site_sk;

CREATE TABLE IF NOT EXISTS dm.dim_shift (
  shift_sk                    INT64,
  shift_id                    INT64,
  shift_code                  STRING,
  shift_name                  STRING,
  start_hhmm                  STRING,
  end_hhmm                    STRING,
  overnight_flag              BOOL,
  site_code                   STRING
)
CLUSTER BY shift_sk;

CREATE TABLE IF NOT EXISTS dm.dim_org (
  org_sk                      INT64,
  org_unit_id                 INT64,
  unit_code                   STRING,
  unit_name                   STRING,
  unit_type                   STRING,
  level1_name                 STRING,
  level2_name                 STRING,
  level3_name                 STRING,
  level4_name                 STRING,
  site_code                   STRING,
  cost_center                 STRING
)
CLUSTER BY org_sk;

CREATE TABLE IF NOT EXISTS dm.dim_disposition (
  disposition_sk              INT64,
  disposition_code            STRING,
  disposition_desc            STRING,
  category                    STRING,
  billable_flag               BOOL
)
CLUSTER BY disposition_sk;

-- ===== Facts (9) =============================================================

-- fact_interaction: multi-column Hive partition (date_key INT, channel STRING)
-- collapsed to single integer-range partition on date_key.
-- channel demoted to regular column + first clustering key.
-- Hive CLUSTERED BY (agent_sk) INTO 16 BUCKETS → absorbed into CLUSTER BY.
CREATE TABLE IF NOT EXISTS dm.fact_interaction (
  interaction_id              STRING,
  client_sk                   INT64,
  program_sk                  INT64,
  queue_sk                    INT64,
  agent_sk                    INT64,
  customer_ref                STRING,
  start_ts                    TIMESTAMP,
  end_ts                      TIMESTAMP,
  handle_seconds              INT64,
  resolved_flag               BOOL,
  source_system               STRING,
  channel                     STRING,
  date_key                    INT64
)
PARTITION BY RANGE_BUCKET(date_key, GENERATE_ARRAY(20000101, 20991231, 100))
CLUSTER BY channel, agent_sk, client_sk;

CREATE TABLE IF NOT EXISTS dm.fact_agent_activity (
  agent_sk                    INT64,
  state_code                  STRING,
  state_seconds               INT64,
  occurrence_count            INT64,
  first_state_ts              TIMESTAMP,
  last_state_ts               TIMESTAMP,
  date_key                    INT64
)
PARTITION BY RANGE_BUCKET(date_key, GENERATE_ARRAY(20000101, 20991231, 100))
CLUSTER BY agent_sk;

CREATE TABLE IF NOT EXISTS dm.fact_queue_interval (
  queue_sk                    INT64,
  interval_start_ts           TIMESTAMP,
  offered                     INT64,
  answered                    INT64,
  abandoned                   INT64,
  answered_in_sl              INT64,
  sl_threshold_sec            INT64,
  avg_speed_answer_sec        NUMERIC(8,2),
  avg_handle_sec              NUMERIC(8,2),
  date_key                    INT64
)
PARTITION BY RANGE_BUCKET(date_key, GENERATE_ARRAY(20000101, 20991231, 100))
CLUSTER BY queue_sk;

CREATE TABLE IF NOT EXISTS dm.fact_csat_survey (
  survey_id                   STRING,
  interaction_id              STRING,
  client_sk                   INT64,
  program_sk                  INT64,
  agent_sk                    INT64,
  survey_ts                   TIMESTAMP,
  csat_score                  INT64,
  nps_score                   INT64,
  fcr_claimed                 BOOL,
  date_key                    INT64
)
PARTITION BY RANGE_BUCKET(date_key, GENERATE_ARRAY(20000101, 20991231, 100))
CLUSTER BY client_sk, agent_sk;

CREATE TABLE IF NOT EXISTS dm.fact_qa_evaluation (
  qa_form_id                  STRING,
  interaction_id              STRING,
  agent_sk                    INT64,
  program_sk                  INT64,
  evaluated_ts                TIMESTAMP,
  scored_points               INT64,
  max_points                  INT64,
  overall_pct                 NUMERIC(5,2),
  auto_fail                   BOOL,
  date_key                    INT64
)
PARTITION BY RANGE_BUCKET(date_key, GENERATE_ARRAY(20000101, 20991231, 100))
CLUSTER BY agent_sk, program_sk;

-- fact_billing_line: STRING period_month → DATE partition
CREATE TABLE IF NOT EXISTS dm.fact_billing_line (
  invoice_line_id             INT64,
  invoice_id                  INT64,
  client_sk                   INT64,
  program_sk                  INT64,
  service_code                STRING,
  qty                         NUMERIC(12,2),
  unit_rate                   NUMERIC(12,4),
  line_amount                 NUMERIC(14,2),
  adjustment_flag             BOOL,
  invoice_status              STRING,
  period_month                DATE
)
PARTITION BY period_month
CLUSTER BY client_sk, program_sk;

CREATE TABLE IF NOT EXISTS dm.fact_adherence_daily (
  agent_sk                    INT64,
  scheduled_minutes           INT64,
  worked_minutes              INT64,
  exception_minutes           INT64,
  timeoff_minutes             INT64,
  adherence_pct               NUMERIC(5,2),
  occupancy_pct               NUMERIC(5,2),
  date_key                    INT64
)
PARTITION BY RANGE_BUCKET(date_key, GENERATE_ARRAY(20000101, 20991231, 100))
CLUSTER BY agent_sk;

CREATE TABLE IF NOT EXISTS dm.fact_ticket (
  ticket_id                   INT64,
  program_sk                  INT64,
  category_code               STRING,
  assigned_agent_sk           INT64,
  priority                    STRING,
  status                      STRING,
  created_ts                  TIMESTAMP,
  resolved_ts                 TIMESTAMP,
  resolution_minutes          INT64,
  sla_breached_flag           BOOL,
  touch_count                 INT64,
  date_key                    INT64
)
PARTITION BY RANGE_BUCKET(date_key, GENERATE_ARRAY(20000101, 20991231, 100))
CLUSTER BY program_sk, assigned_agent_sk;

CREATE TABLE IF NOT EXISTS dm.fact_ivr_path (
  session_ref                 STRING,
  client_code                 STRING,
  menu_path_full              STRING,
  hops                        INT64,
  contained_flag              BOOL,
  exit_key                    STRING,
  duration_seconds            INT64,
  date_key                    INT64
)
PARTITION BY RANGE_BUCKET(date_key, GENERATE_ARRAY(20000101, 20991231, 100))
CLUSTER BY client_code, session_ref;

-- ===== Aggregates (7) ========================================================

CREATE TABLE IF NOT EXISTS dm.agg_agent_daily (
  agent_sk                    INT64,
  site_code                   STRING,
  interactions_handled        INT64,
  avg_handle_seconds          NUMERIC(8,2),
  talk_seconds                INT64,
  acw_seconds                 INT64,
  aux_seconds                 INT64,
  adherence_pct               NUMERIC(5,2),
  occupancy_pct               NUMERIC(5,2),
  date_key                    INT64
)
PARTITION BY RANGE_BUCKET(date_key, GENERATE_ARRAY(20000101, 20991231, 100))
CLUSTER BY agent_sk, site_code;

CREATE TABLE IF NOT EXISTS dm.agg_agent_weekly (
  agent_sk                    INT64,
  site_code                   STRING,
  days_worked                 INT64,
  interactions_handled        INT64,
  avg_handle_seconds          NUMERIC(8,2),
  adherence_pct               NUMERIC(5,2),
  occupancy_pct               NUMERIC(5,2),
  week_start_key              INT64
)
PARTITION BY RANGE_BUCKET(week_start_key, GENERATE_ARRAY(20000101, 20991231, 100))
CLUSTER BY agent_sk, site_code;

-- agg_program_monthly: STRING period_month → DATE partition
CREATE TABLE IF NOT EXISTS dm.agg_program_monthly (
  client_sk                   INT64,
  program_sk                  INT64,
  line_of_business            STRING,
  interactions                INT64,
  avg_handle_seconds          NUMERIC(8,2),
  avg_csat                    NUMERIC(5,2),
  billed_amount               NUMERIC(14,2),
  grouping_level              INT64,
  period_month                DATE
)
PARTITION BY period_month
CLUSTER BY client_sk, program_sk, line_of_business;

CREATE TABLE IF NOT EXISTS dm.agg_queue_hourly (
  queue_sk                    INT64,
  hour_of_day                 INT64,
  offered                     INT64,
  answered                    INT64,
  abandoned                   INT64,
  sl_pct                      NUMERIC(5,2),
  forecast_volume             INT64,
  volume_variance_pct         NUMERIC(7,2),
  date_key                    INT64
)
PARTITION BY RANGE_BUCKET(date_key, GENERATE_ARRAY(20000101, 20991231, 100))
CLUSTER BY queue_sk, hour_of_day;

-- agg_csat_rollup_monthly: STRING period_month → DATE partition
CREATE TABLE IF NOT EXISTS dm.agg_csat_rollup_monthly (
  client_sk                   INT64,
  program_sk                  INT64,
  site_code                   STRING,
  surveys                     INT64,
  avg_csat                    NUMERIC(5,2),
  pct_promoters               NUMERIC(5,2),
  pct_detractors              NUMERIC(5,2),
  grouping_id                 INT64,
  period_month                DATE
)
PARTITION BY period_month
CLUSTER BY client_sk, program_sk, site_code;

-- agg_billing_monthly: STRING period_month → DATE partition
CREATE TABLE IF NOT EXISTS dm.agg_billing_monthly (
  client_sk                   INT64,
  program_sk                  INT64,
  billed_amount               NUMERIC(14,2),
  sla_credit_amount           NUMERIC(12,2),
  telco_cost_amount           NUMERIC(12,2),
  net_revenue                 NUMERIC(14,2),
  period_month                DATE
)
PARTITION BY period_month
CLUSTER BY client_sk, program_sk;

CREATE TABLE IF NOT EXISTS dm.agg_site_daily (
  site_code                   STRING,
  agents_active               INT64,
  interactions                INT64,
  avg_handle_seconds          NUMERIC(8,2),
  sl_pct                      NUMERIC(5,2),
  adherence_pct               NUMERIC(5,2),
  date_key                    INT64
)
PARTITION BY RANGE_BUCKET(date_key, GENERATE_ARRAY(20000101, 20991231, 100))
CLUSTER BY site_code;
