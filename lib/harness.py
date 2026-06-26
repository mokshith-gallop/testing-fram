"""The fixed harness: resolve connections, validate each suite against its pattern
schema, dispatch to the registered runner, aggregate a Report. The agent never
writes this code — it only emits the MVS the harness consumes (SPEC §4.1).
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from . import config as cfg
from .engines import BigQueryEngine, Engine, HiveEngine, ImpalaEngine
from .mvs import MVSError, load_mvs
from .registry import PATTERNS, load_all_patterns
from .report import CheckResult, Report, Status, SuiteResult


class Context:
    """Resolved engines + per-spec connection metadata, handed to every runner."""

    def __init__(self, connections: dict[str, dict] | None = None):
        self.connections = connections or {}
        self._cache: dict[str, Engine] = {}

    # --- lazy engine accessors (raise only when actually used & unconfigured) ---
    # source/target engines are resolved from the MVS `connections` block, so a spec
    # can declare e.g. source: {engine: bigquery} for a BigQuery->BigQuery transform.
    # Defaults preserve the common legacy->target shape (Impala source, BQ target).
    @property
    def source_kind(self) -> str:
        return (self.connections.get("source") or {}).get("engine", "impala")

    @property
    def target_kind(self) -> str:
        return (self.connections.get("target") or {}).get("engine", "bigquery")

    @property
    def target(self) -> Engine:
        return self._engine(self.target_kind)

    @property
    def source(self) -> Engine:
        return self._engine(self.source_kind)

    @property
    def hive(self) -> HiveEngine:
        return self._engine("hive")

    @property
    def composer(self):
        """The orchestration engine (real Cloud Composer/Airflow), for DAG validation."""
        return self._engine("composer")

    def _engine(self, kind: str):
        # Configs are built lazily here (not in __init__), so a spec that only uses
        # one engine never asserts the other's env vars. A missing var raises
        # ConfigError -> the suite fails (no silent skip, no default).
        if kind in self._cache:
            return self._cache[kind]
        if kind == "bigquery":
            eng = BigQueryEngine(cfg.BigQueryConfig.from_env())
        elif kind == "impala":
            eng = ImpalaEngine(cfg.ImpalaConfig.from_env())
        elif kind == "hive":
            eng = HiveEngine(cfg.ImpalaConfig.from_env())
        elif kind == "composer":
            from .engines import ComposerEngine
            eng = ComposerEngine(cfg.ComposerConfig.from_env())
        else:
            raise ValueError(f"unknown engine kind: {kind}")
        self._cache[kind] = eng
        return eng


def run_spec(path: str | Path) -> Report:
    """Load + run an MVS file end to end."""
    load_all_patterns()
    data = load_mvs(path)
    return run_mvs(data)


def run_mvs(data: dict) -> Report:
    load_all_patterns()
    ctx = Context(connections=data.get("connections"))
    # read_only: the spec is safe to run against a REAL (production) environment — it
    # only validates existing state, never seeds/mutates. The harness BLOCKS any
    # mutating pattern under this flag (fail-fast guard), so you can't accidentally
    # point a load/merge/export spec at prod.
    read_only = bool(data.get("read_only", False))
    report = Report(spec_name=data.get("name", "<mvs>"))
    for i, suite in enumerate(data.get("suites", [])):
        report.suites.append(_run_suite(suite, ctx, index=i, read_only=read_only))
    return report


def _run_suite(suite: dict, ctx: Context, index: int, read_only: bool = False) -> SuiteResult:
    pattern = suite.get("pattern", "")
    suite_id = suite.get("id") or f"{pattern}#{index}"
    spec = PATTERNS.get(pattern)
    if spec is None:
        sr = SuiteResult(pattern=pattern, suite_id=suite_id)
        sr.add(CheckResult(pattern=pattern, target=suite_id, status=Status.ERROR,
                           message=f"unknown pattern '{pattern}' (registered: {sorted(PATTERNS)})"))
        return sr

    if read_only and spec.mutates:
        sr = SuiteResult(pattern=pattern, suite_id=suite_id)
        sr.add(CheckResult(pattern=pattern, target=suite_id, status=Status.ERROR,
                           message=f"pattern '{pattern}' mutates state — blocked in read_only mode "
                                   f"(it seeds/loads/exports; not safe against a real environment)"))
        return sr

    # Per-pattern schema validation — loud failure on bad agent input.
    errs = sorted(Draft202012Validator(spec.schema).iter_errors(suite), key=lambda e: list(e.path))
    if errs:
        sr = SuiteResult(pattern=pattern, suite_id=suite_id)
        msg = "; ".join(f"{'/'.join(map(str, e.path)) or '<suite>'}: {e.message}" for e in errs[:6])
        sr.add(CheckResult(pattern=pattern, target=suite_id, status=Status.ERROR,
                           message=f"invalid suite spec: {msg}"))
        return sr

    try:
        return spec.runner(suite, ctx)
    except Exception as e:  # noqa: BLE001 — runner crash (incl. ConfigError) -> ERROR
        sr = SuiteResult(pattern=pattern, suite_id=suite_id)
        sr.add(CheckResult(pattern=pattern, target=suite_id, status=Status.ERROR,
                           message=f"{type(e).__name__}: {e}"))
        return sr


def require(ctx: Context, *kinds: str) -> None:
    """Build the engines a runner needs up front, so a missing env var fails fast
    (ConfigError -> ERROR) before any partial work runs."""
    for k in kinds:
        ctx._engine(k)
