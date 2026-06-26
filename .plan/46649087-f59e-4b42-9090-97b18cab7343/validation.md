# Validation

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

