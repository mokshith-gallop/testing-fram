# Locked Decisions for Story 46649087-f59e-4b42-9090-97b18cab7343

## Implementation Approach
## Implementation Approach: Hand-Authored BigQuery DDL

### DDL Authoring
**Hand-authored SQL** — each of the 100 CREATE TABLE statements is written manually, giving full control over complex-type columns, lie-column descriptions, DECIMAL precision, and partition/cluster configuration. The manifest (`manifests/tables.yaml`) and Hive DDL files (`hive/ddl/02–08`) serve as the authoritative reference during authoring.

### File Organization
**Mirror the Hive DDL structure** — DDL files are organized in `/workspace/project/ddl/` matching the source layout:

```
ddl/
  01-create-datasets.sql          -- CREATE SCHEMA IF NOT EXISTS for staging, ods, dm
  02-staging-sqoop-mirrors.sql    -- 27 sqoop-mirror tables
  03-staging-delta-feeds.sql      -- 8 delta CDC tables
  04-staging-file-feeds.sql       -- 10 file-feed tables (complex types here)
  05-ods-cleanse.sql              -- 15 cleanse tables
  06-ods-delta-scd2.sql           -- 8 delta-merge + 3 SCD-2 tables
  07-ods-acid.sql                 -- 4 ACID-replacement tables (no partition, cluster by PK)
  08-dm-tables.sql                -- 9 dimensions + 9 facts + 7 aggregates
```

Views (`09-dm-views.hql`) are **out of scope** — the story explicitly states view SQL conversion is Transform's deliverable. The 15 views are verified as NOT created (AC #3).

### Staging Partition Strategy
**DATE-typed time partition with DAY granularity:**
- `load_date` (27 sqoop mirrors) → type changes from STRING to DATE, used as partition column
- `extract_ts` (8 delta feeds) → type changes from STRING to DATE, used as partition column  
- `feed_date` (10 file feeds) → type changes from STRING to DATE, used as partition column
- All staging tables get `OPTIONS(partition_expiration_days=90)`

### Multi-Column Partition Demotion
For the 12 tables with multi-column Hive partitions, the non-date column becomes a regular column + clustering key:

| Table | Hive Partition | BQ Partition | BQ Cluster | Demoted Col |
|---|---|---|---|---|
| `stg_wfm_schedule` | `(load_date, site_code)` | `load_date` (DATE, DAY) | `site_code, schedule_id` | `site_code` → regular column |
| 10 file-feed tables | `(client_code, feed_date)` | `feed_date` (DATE, DAY) | `client_code, <PK>` | `client_code` → regular column |
| `fact_interaction` | `(date_key, channel)` | `date_key` (INT range) | `channel, agent_sk, client_sk` | `channel` → regular column |

### Column Ordering Convention
In BigQuery, partition columns are regular schema columns (unlike Hive where they're separate). The convention:
- **Data columns first** (matching source ordinal position)
- **Demoted partition columns** appear after data columns (where Hive would have placed them)
- **The actual BQ partition column** (if originally a Hive partition col) retains its position at the end

### Execution Sequence
1. Run `01-create-datasets.sql` to create the 3 datasets
2. Run `02` through `08` in order (no inter-file dependencies within a layer)
3. Validation MVS specs run against the scratch project after all DDL is applied

### Key Authoring Rules
- Every `BIGINT` → `INT64`, every `INT` → `INT64`, every `STRING` → `STRING`, `BOOLEAN` → `BOOL`, `DOUBLE` → `FLOAT64`, `TIMESTAMP` → `TIMESTAMP`
- `DECIMAL(P,S)` → `NUMERIC(P,S)` preserving exact precision and scale
- `MAP<STRING,STRING>` → `ARRAY<STRUCT<key STRING, value STRING>>`
- `ARRAY<STRUCT<...>>` → `ARRAY<STRUCT<...>>` with sub-field types mapped (INT→INT64)
- `ARRAY<STRING>` → `ARRAY<STRING>` (REPEATED STRING)
- All 68 source COMMENTs carried as `OPTIONS(description=...)` on columns
- The 2 lie columns (`stg_fin_invoice.issued_ts_sec`, `stg_fin_invoice.due_ts_sec`) get explicit description: `'name says seconds, values are milliseconds'`
- No `EXTERNAL` keyword, no `LOCATION`, no `SERDE`, no `STORED AS` — all native BQ managed tables
- Hive `CLUSTERED BY ... INTO N BUCKETS` → `CLUSTER BY` (no bucket count)


## Data Mapping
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


## Validation
## Validation: Harness MVS Specs for All 10 Acceptance Criteria

### Approach
Use the existing project test harness exclusively. All 10 ACs are expressed as **declarative MVS YAML specs** consumed by the harness's `schema_conformance`, `query_performance`, and related patterns. The harness connects to a live BigQuery scratch project via env vars (`GCP_PROJECT`, `BQ_LOCATION`), introspects `INFORMATION_SCHEMA`, and produces structured `CheckResult` reports with pass/fail per table per check.

### MVS Spec File Layout

```
tests/ddl/
  ddl_staging_sqoop.mvs.yaml        -- AC1-4: 27 sqoop-mirror tables
  ddl_staging_delta.mvs.yaml        -- AC1-4: 8 delta feed tables
  ddl_staging_files.mvs.yaml        -- AC1-4: 10 file-feed tables (complex types)
  ddl_ods_cleanse.mvs.yaml          -- AC1-4: 15 ODS cleanse tables
  ddl_ods_delta_scd2.mvs.yaml       -- AC1-4: 8 delta-merge + 3 SCD-2 tables
  ddl_ods_acid.mvs.yaml             -- AC1-4: 4 ACID tables
  ddl_dm_tables.mvs.yaml            -- AC1-4: 9 dims + 9 facts + 7 aggs
  ddl_fk_consistency.mvs.yaml       -- AC5: FK↔PK type matching across datasets
  ddl_queryability.mvs.yaml         -- AC6: SELECT * LIMIT 0 + cross-table joins
  ddl_object_type.mvs.yaml          -- AC3: 100 tables are BASE TABLE, 15 views absent
  ddl_roundtrip.mvs.yaml            -- AC2 lossy: DECIMAL edge values, complex-type INSERT/SELECT, FLOAT64 IEEE 754
  ddl_perf_benchmark.mvs.yaml       -- AC10: partition+cluster vs no-partition benchmark
  synth_benchmark.spec.yaml         -- AC10: synthetic data generation for benchmark tables
  test_ddl_validation.py            -- pytest runner wiring all specs to the harness
```

### AC-to-Pattern Mapping

| AC | What It Checks | Harness Pattern | MVS Spec |
|---|---|---|---|
| **AC1**: DDL application — 100 tables, 0 errors | Table existence in INFORMATION_SCHEMA | `schema_conformance` (`expect_table_count` + per-table presence) | All 7 `ddl_*.mvs.yaml` |
| **AC2**: Per-column fidelity — name, ordinal, type, description | Column introspection vs declared spec | `schema_conformance` (per-column `name`, `type`, `scale`, `description`, `source_type`) | All 7 `ddl_*.mvs.yaml` |
| **AC2 lossy**: DECIMAL round-trip, complex-type INSERT/SELECT, FLOAT64 IEEE 754 | INSERT edge values → SELECT back → assert equality | `schema_conformance` extended with round-trip checks OR custom `decimal_roundtrip` / `bulk_load` patterns | `ddl_roundtrip.mvs.yaml` |
| **AC3**: Object-type fidelity — 100 tables, 0 views flipped | INFORMATION_SCHEMA.TABLES `table_type = 'BASE TABLE'`; 15 views absent | `schema_conformance` (table presence asserts type) + negative presence checks | `ddl_object_type.mvs.yaml` |
| **AC4**: Partition + cluster config per locked matrix | `is_partitioning_column`, `clustering_ordinal_position`, partition expiration | `schema_conformance` (`partition_by`, `cluster_by`, `table_options.partition_expiration_days`) | All 7 `ddl_*.mvs.yaml` |
| **AC5**: FK↔PK type consistency across datasets | Column type comparison across datasets for all 56 FK paths | `schema_conformance` (cross-dataset column type assertions) or `fk_orphan` pattern adapted for type-only checks | `ddl_fk_consistency.mvs.yaml` |
| **AC6**: Queryability smoke — SELECT * LIMIT 0 | Execute live queries on empty tables | `query_performance` (`mode: measure`, `dry_run: false`, SQL = `SELECT * FROM t LIMIT 0`) | `ddl_queryability.mvs.yaml` |
| **AC7**: Per-table pass/fail report | Aggregate all checks into 100-row report | Harness `Report` object — `SuiteResult` per table, `reconcile.py` aggregation | `test_ddl_validation.py` |
| **AC8**: Integrity guards — no silent skips | Harness fail-fast on missing tables/columns (never SKIP, always FAIL) | Built into harness (`Status` enum has no SKIP; `require()` raises on missing) | Harness default behavior |
| **AC9**: Evidence + coverage fractions | Export INFORMATION_SCHEMA rows as JSON/CSV; print coverage per AC | Harness `Report.to_dict()` serialization + `CheckResult.metrics` for raw catalog data | `test_ddl_validation.py` evidence export |
| **AC10**: Performance benchmark | Partition+cluster vs no-partition A/B comparison | `query_performance` (`mode: compare`, `a`/`b` side queries, `compare: { bytes_scanned: "b <= a" }`) + `synth` for data generation | `ddl_perf_benchmark.mvs.yaml` + `synth_benchmark.spec.yaml` |

### MVS Spec Structure (per table)

Each table entry in the schema_conformance spec includes:
```yaml
- table: stg_crm_client
  source_table: stg_crm_client
  partition_by: load_date
  cluster_by: [client_id]
  table_options:
    partition_expiration_days: 90
  columns:
    - { name: client_id,   type: INT64,  source_type: INT64 }
    - { name: client_code, type: STRING, source_type: STRING }
    - { name: created_ts,  type: INT64,  source_type: INT64,
        description: "epoch SECONDS (legacy)" }
    - { name: load_date,   type: DATE }   # partition col, no source_type (deliberate type change)
```

### Performance Benchmark Approach (AC10)

Two benchmark pairs using the `synth` generator + `query_performance` compare mode:

1. **`dm.fact_interaction`** (partitioned+clustered) vs **`dm.fact_interaction_nopc`** (no partition, no cluster):
   - Synth generates ≥1000 rows into both tables
   - Query: `SELECT agent_sk, COUNT(*) FROM <table> WHERE date_key BETWEEN 20240101 AND 20240131 AND channel = 'VOICE' GROUP BY agent_sk`
   - Compare: `bytes_scanned: "b <= a"` and/or `slot_ms: "b <= a"`

2. **`staging.stg_tel_call`** (partitioned+clustered) vs **`staging.stg_tel_call_nopc`** (no partition, no cluster):
   - Synth generates ≥1000 rows into both tables
   - Query: load_date-range filtered query
   - Compare: same metric assertions

### Evidence Persistence (AC9)

The pytest runner (`test_ddl_validation.py`) exports:
- `evidence/information_schema_columns.json` — all INFORMATION_SCHEMA.COLUMNS rows for 100 tables
- `evidence/information_schema_table_options.json` — all TABLE_OPTIONS rows
- `evidence/information_schema_tables.json` — all TABLES rows (type = BASE TABLE check)
- `evidence/ddl_report.json` — full harness Report with per-table, per-AC coverage fractions

All evidence files are written BEFORE any scratch dataset teardown.

### Coverage Fraction Reporting (AC9)

The test runner prints coverage after each AC:
- Tables checked: X of 100
- Columns checked: X of ~920
- Comments checked: X of 68
- Lossy round-tripped: X of Y (7 DECIMAL pairings + 4 complex types + 2 FLOAT64)
- FK paths checked: X of 56
- Partition configs checked: X of 100
- Benchmarks run: 2 of 2

### Edge Cases & Error Handling

- **Missing table** → `Status.FAIL` with table name + "table missing from target dataset" (never skipped, per AC8)
- **Missing column** → `Status.FAIL` with column name + "column missing" (never skipped)
- **NULL description** → `Status.FAIL` for any of the 68 comment-bearing columns where description is expected
- **Reserved word collision** → Checked via identifier regex `[a-zA-Z_][a-zA-Z0-9_]*` and BQ reserved-word list; absence of violations after confirmed-present columns counts as PASS (AC8 rule)
- **Unparseable/NULL comparison** → always FAIL, never match (AC8)
- **Both-sides-absent metadata** (e.g., no comment on source AND target) → PASS for optional metadata only (AC8)

