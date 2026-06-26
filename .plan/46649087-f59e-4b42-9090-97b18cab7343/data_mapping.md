# Data Mapping

## Data Mapping: Hive → BigQuery Type Translation & Partition/Cluster Matrix

### Type Mapping Rules (all 100 tables, ~920 columns)

| Hive Type | BigQuery Type | Count | Notes |
|---|---|---|---|
| `BIGINT` | `INT64` | ~350 cols | All PKs, FKs, epoch columns, counters |
| `INT` | `INT64` | ~60 cols | BigQuery has no 32-bit int; upcast is lossless |
| `SMALLINT` | `INT64` | 0 cols | None in this schema, but rule applies |
| `STRING` | `STRING` | ~420 cols | Direct 1:1 mapping |
| `BOOLEAN` | `BOOL` | ~35 cols | Keyword difference only |
| `DOUBLE` | `FLOAT64` | 2 cols | `stg_file_speech_analytics.sentiment_score`, `silence_pct` |
| `TIMESTAMP` | `TIMESTAMP` | ~50 cols | All ODS/DM timestamp columns |
| `DATE` | `DATE` | 0 source cols | Used for new partition columns (see below) |
| `DECIMAL(P,S)` | `NUMERIC(P,S)` | 52 cols | 7 distinct pairings, P and S preserved exactly |

**DECIMAL precision pairings (52 columns total):**

| (P,S) | Example Column | Tables |
|---|---|---|
| (12,4) | `unit_rate` | `stg_crm_contract_line`, `stg_fin_rate_card`, `ods_contract_line`, `ods_rate_card`, `dm.fact_billing_line`, delta rate cards |
| (14,2) | `total_amount`, `line_amount` | `stg_fin_invoice`, `dm.fact_billing_line`, `dm.agg_billing_monthly`, `dm.agg_program_monthly` |
| (5,2) | `overall_pct`, `adherence_pct`, `occupancy_pct`, `sl_pct`, `avg_csat` | QA forms, adherence, aggregates |
| (8,2) | `avg_handle_seconds`, `avg_speed_answer_sec`, `required_fte` | Queue interval, forecast, aggregates |
| (10,4) | `target_value` | `stg_crm_sla_target` |
| (7,2) | `volume_variance_pct` | `dm.agg_queue_hourly` |
| (12,2) | `amount`, `credit_amount`, `charge_amount`, `min_commit`, `qty`, `sla_credit_amount`, `telco_cost_amount` | Payroll, SLA credits, invoices, billing |

### Complex Type Mapping (4 columns)

| Source Column | Hive Type | BigQuery Type |
|---|---|---|
| `stg_file_qa_forms.sections` | `ARRAY<STRUCT<section_code:STRING,max_points:INT,scored_points:INT>>` | `ARRAY<STRUCT<section_code STRING, max_points INT64, scored_points INT64>>` |
| `stg_file_chat_transcripts.messages` | `ARRAY<STRUCT<sender:STRING,ts_ms:BIGINT,text:STRING>>` | `ARRAY<STRUCT<sender STRING, ts_ms INT64, text STRING>>` |
| `stg_file_chat_transcripts.metadata` | `MAP<STRING,STRING>` | `ARRAY<STRUCT<key STRING, value STRING>>` |
| `stg_file_speech_analytics.keywords` | `ARRAY<STRING>` | `ARRAY<STRING>` (REPEATED STRING) |

### Partition Column Type Changes (deliberate)

Hive partition columns are STRING in the source. For BigQuery DATE-based time partitioning, these become DATE:

| Column Name | Hive Type (partition) | BQ Type | Affected Tables |
|---|---|---|---|
| `load_date` | `STRING` | `DATE` | 27 sqoop mirrors + `stg_wfm_schedule` = 28 |
| `extract_ts` | `STRING` | `DATE` | 8 delta feeds |
| `feed_date` | `STRING` | `DATE` | 10 file feeds |
| `client_code` | `STRING` (partition) | `STRING` (regular + cluster) | 10 file feeds — demoted from partition |
| `site_code` | `STRING` (partition) | `STRING` (regular + cluster) | `stg_wfm_schedule` — demoted from partition |

ODS/DM partition columns retain their source types:
- `snapshot_date STRING`, `sched_date STRING`, `event_date STRING`, `call_date STRING` → `DATE` (time partition)
- `work_month STRING`, `period_month STRING`, `swap_month STRING`, `event_month STRING` → `DATE` (time partition, monthly grain interpreted as first-of-month)
- `eff_from_year INT` → `INT64` (integer-range partition)
- `date_key INT` → `INT64` (integer-range partition, range 20000101–20991231)
- `week_start_key INT` → `INT64` (integer-range partition)

### Complete Partition + Cluster Matrix (100 tables)

| Category | Tables | Partition Col | Partition Type | Cluster Cols | Expiry |
|---|---|---|---|---|---|
| Staging sqoop (27) | `stg_crm_client` thru `stg_fin_rate_card` | `load_date` | DATE, DAY | source PK | 90 days |
| Staging delta (8) | `stg_fin_timesheet_delta` thru `stg_fin_rate_card_change_delta` | `extract_ts` | DATE, DAY | source PK | 90 days |
| Staging file (10) | `stg_file_interaction_export` thru `stg_file_speech_analytics` | `feed_date` | DATE, DAY | `client_code`, source PK | 90 days |
| `stg_wfm_schedule` | (included in sqoop 27) | `load_date` | DATE, DAY | `site_code`, `schedule_id` | 90 days |
| ODS cleanse (15) | `ods_program` thru `ods_dialer_attempt` | event-date col | DATE, DAY | entity PK | none |
| ODS delta-merge (8) | `ods_timesheet` thru `ods_rate_card` | period/date col | DATE, DAY | merge key | none |
| ODS SCD-2 (3) | `ods_agent_scd2`, `ods_agent_skill_scd2`, `ods_agent_assignment_scd2` | `eff_from_year` | INT range | entity ID, `is_current` | none |
| ODS ACID (4) | `ods_client_acid`, `ods_agent_acid`, `ods_ticket_acid`, `ods_invoice_acid` | none | — | PK col | none |
| DM dimensions (9) | `dim_date` thru `dim_disposition` | none | — | surrogate key | none |
| `fact_interaction` | 1 table | `date_key` | INT range 20000101–20991231 | `channel`, `agent_sk`, `client_sk` | none |
| DM other facts (8) | `fact_agent_activity` thru `fact_ivr_path` | `date_key` or `period_month` | INT range or DATE | dimension keys | none |
| DM aggregates (7) | `agg_agent_daily` thru `agg_site_daily` | period col | INT range or DATE | group-by cols | none |

### Column Description Carriage (68 columns)

All 68 Hive COMMENTs are carried to BigQuery column `OPTIONS(description=...)`:
- **42 epoch-seconds columns**: description = `'epoch SECONDS (legacy)'`
- **14 epoch-millis columns**: description = `'epoch MILLISECONDS (legacy)'`
- **4 Oracle-string columns**: description = `'Oracle string YYYYMMDDHH24MISS (legacy)'`
- **2 lie-ms columns**: description = `'name says seconds, values are milliseconds'`
- **8 delta change_ms + mixed columns**: description per encoding (e.g., `'epoch MILLISECONDS (legacy)'` for `change_ms`, `'epoch SECONDS (legacy)'` for `requested_epoch`/`scheduled_epoch`)

### Cross-Dataset FK Type Consistency (56 join paths)

All FK↔PK pairs use matching types after translation:
- `INT64↔INT64` for: `client_id`, `agent_id`, `program_id`, `queue_id`, `agent_sk`, `client_sk`, `program_sk`, `queue_sk`, `shift_id`, `schedule_id`, `org_unit_id`, `contract_id`, `ticket_id`, `invoice_id`, `sla_target_id`, `category_id`, `skill_id`, `rate_card_id`
- `STRING↔STRING` for: `disposition_code`, `interaction_ref`, `interaction_id`, `chat_ref`, `email_ref`, `session_ref`, `survey_id`, `qa_form_id`

No FK type mismatches exist in this schema — all FK columns are BIGINT (→INT64) or STRING (→STRING) on both sides.

### ER Diagram (representative subset — 13 of 100 tables showing cross-layer relationships)

```mermaid
erDiagram
    staging_stg_crm_client {
        INT64 client_id "PK"
        STRING client_code
        STRING client_name
        STRING industry
        STRING hq_country
        STRING status
        INT64 created_ts "epoch SECONDS"
        INT64 updated_ts "epoch SECONDS"
        DATE load_date "partition DAY"
    }
    staging_stg_tel_call {
        INT64 call_id "PK"
        STRING ani
        STRING dnis
        INT64 queue_id "FK"
        INT64 agent_id "FK"
        INT64 program_id "FK"
        INT64 start_epoch "epoch SECONDS"
        INT64 answer_epoch "epoch SECONDS"
        INT64 end_epoch "epoch SECONDS"
        STRING disposition_code "FK"
        STRING direction
        STRING recording_id
        DATE load_date "partition DAY"
    }
    staging_stg_fin_invoice {
        INT64 invoice_id "PK"
        STRING invoice_no
        INT64 client_id "FK"
        INT64 program_id "FK"
        STRING period_month
        INT64 issued_ts_sec "LIE: values are millis"
        INT64 due_ts_sec "LIE: values are millis"
        STRING currency
        NUMERIC total_amount "precision 14,2"
        STRING status
        DATE load_date "partition DAY"
    }
    staging_stg_file_qa_forms {
        STRING qa_form_id "PK"
        STRING interaction_ref "FK"
        STRING evaluator_email
        INT64 evaluated_ms "epoch MILLIS"
        STRING form_version
        RECORD sections "ARRAY of STRUCT"
        BOOL auto_fail
        NUMERIC overall_pct "precision 5,2"
        STRING client_code "cluster col"
        DATE feed_date "partition DAY"
    }
    staging_stg_file_chat_transcripts {
        STRING chat_ref "PK"
        STRING queue_code
        STRING agent_email
        INT64 started_ms "epoch MILLIS"
        INT64 ended_ms "epoch MILLIS"
        RECORD messages "ARRAY of STRUCT"
        RECORD metadata "ARRAY of STRUCT key,value"
        STRING client_code "cluster col"
        DATE feed_date "partition DAY"
    }
    ods_ods_call {
        INT64 call_id "PK"
        INT64 queue_id "FK"
        INT64 agent_id "FK"
        INT64 program_id "FK"
        STRING direction
        TIMESTAMP start_ts
        TIMESTAMP answer_ts
        TIMESTAMP end_ts
        INT64 ring_seconds
        INT64 talk_seconds
        INT64 hold_seconds
        INT64 acw_seconds
        BOOL abandoned_flag
        STRING disposition_code
        STRING recording_id
        STRING call_date "partition DAY"
    }
    ods_ods_agent_scd2 {
        STRING agent_history_id "PK"
        INT64 agent_id
        STRING employee_no
        INT64 org_unit_id
        STRING job_grade
        STRING employment_type
        STRING status
        TIMESTAMP eff_from_ts
        TIMESTAMP eff_to_ts
        BOOL is_current
        INT64 eff_from_year "partition int-range"
    }
    ods_ods_client_acid {
        INT64 client_id "PK, cluster"
        STRING client_code
        STRING client_name
        STRING industry
        STRING hq_country
        STRING status
        TIMESTAMP created_ts
        TIMESTAMP updated_ts
    }
    dm_dim_agent {
        INT64 agent_sk "PK, cluster"
        INT64 agent_id
        STRING employee_no
        STRING full_name
        STRING job_grade
        STRING employment_type
        INT64 org_unit_id
        STRING team_name
        STRING site_code
        STRING status
        INT64 hire_date_key
        BOOL is_current
    }
    dm_dim_client {
        INT64 client_sk "PK, cluster"
        INT64 client_id
        STRING client_code
        STRING client_name
        STRING industry
        STRING hq_country
        STRING primary_contact_name
        STRING primary_contact_email
        STRING status
    }
    dm_fact_interaction {
        STRING interaction_id "PK"
        INT64 client_sk "FK, cluster"
        INT64 program_sk "FK"
        INT64 queue_sk "FK"
        INT64 agent_sk "FK, cluster"
        STRING customer_ref
        TIMESTAMP start_ts
        TIMESTAMP end_ts
        INT64 handle_seconds
        BOOL resolved_flag
        STRING source_system
        INT64 date_key "partition int-range"
        STRING channel "cluster"
    }
    dm_agg_billing_monthly {
        INT64 client_sk "FK"
        INT64 program_sk "FK"
        NUMERIC billed_amount "precision 14,2"
        NUMERIC sla_credit_amount "precision 12,2"
        NUMERIC telco_cost_amount "precision 12,2"
        NUMERIC net_revenue "precision 14,2"
        STRING period_month "partition DAY"
    }
    dm_fact_interaction }o--|| dm_dim_agent : "agent_sk"
    dm_fact_interaction }o--|| dm_dim_client : "client_sk"
    staging_stg_crm_client ||--o{ staging_stg_fin_invoice : "client_id"
    ods_ods_agent_scd2 ||--o{ dm_dim_agent : "agent_id"
    ods_ods_client_acid ||--o{ dm_dim_client : "client_id"
    staging_stg_tel_call }o--|| ods_ods_call : "call_id"
```

