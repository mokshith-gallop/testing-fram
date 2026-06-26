# Implementation Approach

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

