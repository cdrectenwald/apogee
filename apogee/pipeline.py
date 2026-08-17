from __future__ import annotations

import json
import shutil
import time
from dataclasses import dataclass
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
DB_PATH = DATA_DIR / "apogee.duckdb"
LAKE_DIR = DATA_DIR / "lake"


@dataclass(frozen=True)
class BuildResult:
    raw: int
    silver: int
    duplicates_removed: int
    quarantined: int
    late_events: int
    anomalous_windows: int
    elapsed_seconds: float


def connect(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(DB_PATH), read_only=read_only)


def reset() -> None:
    if DATA_DIR.exists():
        shutil.rmtree(DATA_DIR)


def _schema(db: duckdb.DuckDBPyConnection) -> None:
    db.execute(
        """
        CREATE SCHEMA bronze;
        CREATE SCHEMA silver;
        CREATE SCHEMA gold;
        CREATE SCHEMA ops;

        CREATE TABLE bronze.llm_request_events (
          request_id VARCHAR NOT NULL,
          trace_id VARCHAR,
          tenant_id VARCHAR,
          event_ts TIMESTAMPTZ,
          ingest_ts TIMESTAMPTZ NOT NULL,
          model_name VARCHAR,
          prompt_version VARCHAR,
          input_tokens BIGINT,
          output_tokens BIGINT,
          latency_ms DOUBLE,
          cost_usd DOUBLE,
          quality_score DOUBLE,
          groundedness_score DOUBLE,
          status_code INTEGER,
          quarantine BOOLEAN NOT NULL,
          quarantine_reason VARCHAR,
          event_date DATE NOT NULL
        );

        CREATE TABLE silver.llm_requests (
          request_id VARCHAR PRIMARY KEY,
          trace_id VARCHAR NOT NULL,
          tenant_id VARCHAR NOT NULL,
          event_ts TIMESTAMPTZ NOT NULL,
          ingest_ts TIMESTAMPTZ NOT NULL,
          model_name VARCHAR NOT NULL,
          prompt_version VARCHAR NOT NULL,
          input_tokens BIGINT NOT NULL,
          output_tokens BIGINT NOT NULL,
          total_tokens BIGINT NOT NULL,
          latency_ms DOUBLE NOT NULL,
          cost_usd DOUBLE NOT NULL,
          quality_score DOUBLE NOT NULL,
          groundedness_score DOUBLE NOT NULL,
          status_code INTEGER NOT NULL,
          arrival_delay_seconds DOUBLE NOT NULL,
          event_date DATE NOT NULL
        );

        CREATE TABLE gold.agg_model_metrics_5m (
          window_start TIMESTAMPTZ NOT NULL,
          model_name VARCHAR NOT NULL,
          prompt_version VARCHAR NOT NULL,
          requests BIGINT NOT NULL,
          p50_latency_ms DOUBLE NOT NULL,
          p95_latency_ms DOUBLE NOT NULL,
          avg_output_tokens DOUBLE NOT NULL,
          total_cost_usd DOUBLE NOT NULL,
          cost_per_request DOUBLE NOT NULL,
          avg_quality DOUBLE NOT NULL,
          avg_groundedness DOUBLE NOT NULL,
          error_rate DOUBLE NOT NULL,
          PRIMARY KEY (window_start, model_name, prompt_version)
        );

        CREATE TABLE gold.fct_rollout_anomaly (
          window_start TIMESTAMPTZ NOT NULL,
          model_name VARCHAR NOT NULL,
          prompt_version VARCHAR NOT NULL,
          latency_ratio DOUBLE NOT NULL,
          cost_ratio DOUBLE NOT NULL,
          quality_delta DOUBLE NOT NULL,
          groundedness_delta DOUBLE NOT NULL,
          severity VARCHAR NOT NULL,
          PRIMARY KEY (window_start, model_name, prompt_version)
        );

        CREATE TABLE gold.mart_prompt_performance (
          model_name VARCHAR NOT NULL,
          prompt_version VARCHAR NOT NULL,
          requests BIGINT NOT NULL,
          p95_latency_ms DOUBLE NOT NULL,
          total_cost_usd DOUBLE NOT NULL,
          cost_per_request DOUBLE NOT NULL,
          avg_quality DOUBLE NOT NULL,
          avg_groundedness DOUBLE NOT NULL,
          error_rate DOUBLE NOT NULL,
          PRIMARY KEY (model_name, prompt_version)
        );

        CREATE TABLE ops.pipeline_runs (
          run_id UUID DEFAULT uuid(),
          run_at TIMESTAMPTZ NOT NULL,
          action VARCHAR NOT NULL,
          scope VARCHAR NOT NULL,
          rows_touched BIGINT NOT NULL,
          duration_ms BIGINT NOT NULL,
          evidence JSON NOT NULL
        );
        """
    )


def _generate(db: duckdb.DuckDBPyConnection, requests: int, seed: int) -> None:
    db.execute(
        """
        INSERT INTO bronze.llm_request_events
        WITH coordinates AS (
          SELECT i,
                 TIMESTAMPTZ '2026-07-30 14:00:00+00'
                   + i * INTERVAL '1 second' event_ts,
                 hash(i, ?, 'model') % 100 model_bucket,
                 ((hash(i, ?, 'u1') % 9999) + 1) / 10000.0 u1,
                 (hash(i, ?, 'u2') % 10000) / 10000.0 u2,
                 hash(i, ?, 'delay') % 6 delay_bucket
          FROM range(?) t(i)
        ),
        shaped AS (
          SELECT *,
                 CASE WHEN model_bucket < 55 THEN 'atlas-small'
                      WHEN model_bucket < 90 THEN 'atlas-pro'
                      ELSE 'atlas-reasoner' END model_name,
                 sqrt(-2 * ln(u1)) * cos(2 * pi() * u2) gaussian,
                 i >= CAST(? * 0.62 AS BIGINT) rollout_active,
                 CASE delay_bucket WHEN 0 THEN INTERVAL '1 second'
                   WHEN 1 THEN INTERVAL '4 seconds' WHEN 2 THEN INTERVAL '20 seconds'
                   WHEN 3 THEN INTERVAL '90 seconds' WHEN 4 THEN INTERVAL '8 minutes'
                   ELSE INTERVAL '35 minutes' END ingest_delay
          FROM coordinates
        ),
        measured AS (
          SELECT *,
                 CASE WHEN model_name='atlas-pro' AND rollout_active THEN 'support-v8'
                      WHEN model_name='atlas-pro' THEN 'support-v7'
                      ELSE 'default-v3' END prompt_version,
                 greatest(40, CAST(520 + gaussian * 125 AS BIGINT)) input_tokens,
                 greatest(20, CAST(
                   (CASE model_name WHEN 'atlas-small' THEN 170
                                    WHEN 'atlas-pro' THEN 310 ELSE 570 END)
                   * CASE WHEN model_name='atlas-pro' AND rollout_active THEN 1.72 ELSE 1 END
                   + gaussian * 38 AS BIGINT)) output_tokens,
                 greatest(80,
                   (CASE model_name WHEN 'atlas-small' THEN 620
                                    WHEN 'atlas-pro' THEN 1180 ELSE 3100 END)
                   * CASE WHEN model_name='atlas-pro' AND rollout_active THEN 1.88 ELSE 1 END
                   + gaussian * 125) latency_ms,
                 least(1, greatest(0,
                   (CASE model_name WHEN 'atlas-small' THEN .84
                                    WHEN 'atlas-pro' THEN .91 ELSE .93 END)
                   - CASE WHEN model_name='atlas-pro' AND rollout_active THEN .15 ELSE 0 END
                   + gaussian * .035)) quality_score,
                 least(1, greatest(0,
                   (CASE model_name WHEN 'atlas-small' THEN .82
                                    WHEN 'atlas-pro' THEN .90 ELSE .92 END)
                   - CASE WHEN model_name='atlas-pro' AND rollout_active THEN .20 ELSE 0 END
                   + gaussian * .04)) groundedness_score
          FROM shaped
        ),
        canonical AS (
          SELECT printf('req-%08d', i) request_id,
                 printf('trace-%08d', i) trace_id,
                 printf('tenant-%03d', (hash(i, ?, 'tenant') % 40) + 1) tenant_id,
                 event_ts, event_ts + ingest_delay ingest_ts, model_name, prompt_version,
                 input_tokens, output_tokens, latency_ms,
                 ((input_tokens / 1000000.0) *
                    CASE model_name WHEN 'atlas-small' THEN .15 WHEN 'atlas-pro' THEN 2 ELSE 5 END)
                 + ((output_tokens / 1000000.0) *
                    CASE model_name WHEN 'atlas-small' THEN .60 WHEN 'atlas-pro' THEN 8 ELSE 20 END)
                   cost_usd,
                 quality_score, groundedness_score,
                 CASE WHEN hash(i, ?, 'status') % 100 < 2 THEN 500 ELSE 200 END status_code,
                 false quarantine, NULL::VARCHAR quarantine_reason, event_ts::DATE event_date
          FROM measured
        )
        SELECT * FROM canonical
        UNION ALL SELECT * FROM canonical WHERE CAST(substr(request_id, 5) AS BIGINT) % 211 = 0
        """,
        [seed, seed, seed, seed, requests, requests, seed, seed],
    )
    db.execute(
        """
        INSERT INTO bronze.llm_request_events
        SELECT 'malformed-' || i, NULL, NULL, current_timestamp, current_timestamp,
               NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0,
               true, 'missing trace/model/token fields', current_date
        FROM range(20) t(i)
        """
    )


def _transform(db: duckdb.DuckDBPyConnection) -> None:
    db.execute(
        """
        INSERT INTO silver.llm_requests
        SELECT request_id, trace_id, tenant_id, event_ts, ingest_ts, model_name,
               prompt_version, input_tokens, output_tokens,
               input_tokens + output_tokens, latency_ms, cost_usd, quality_score,
               groundedness_score, status_code,
               epoch(ingest_ts - event_ts), event_date
        FROM bronze.llm_request_events
        WHERE NOT quarantine
        QUALIFY row_number() OVER (
          PARTITION BY request_id ORDER BY ingest_ts
        ) = 1
        """
    )
    db.execute(
        """
        INSERT INTO gold.agg_model_metrics_5m
        SELECT time_bucket(INTERVAL '5 minutes', event_ts) window_start,
               model_name, prompt_version, count(*) requests,
               quantile_cont(latency_ms, .50), quantile_cont(latency_ms, .95),
               avg(output_tokens), sum(cost_usd), avg(cost_usd),
               avg(quality_score), avg(groundedness_score),
               count_if(status_code >= 500)::DOUBLE / count(*)
        FROM silver.llm_requests
        GROUP BY 1, 2, 3
        """
    )
    db.execute(
        """
        INSERT INTO gold.mart_prompt_performance
        SELECT model_name, prompt_version, count(*),
               quantile_cont(latency_ms, .95), sum(cost_usd), avg(cost_usd),
               avg(quality_score), avg(groundedness_score),
               count_if(status_code >= 500)::DOUBLE / count(*)
        FROM silver.llm_requests GROUP BY 1, 2
        """
    )
    db.execute(
        """
        INSERT INTO gold.fct_rollout_anomaly
        WITH baseline AS (
          SELECT p95_latency_ms AS baseline_latency,
                 cost_per_request AS baseline_cost,
                 avg_quality AS baseline_quality,
                 avg_groundedness AS baseline_groundedness
          FROM gold.mart_prompt_performance
          WHERE model_name='atlas-pro' AND prompt_version='support-v7'
        )
        SELECT m.window_start, m.model_name, m.prompt_version,
               m.p95_latency_ms / b.baseline_latency,
               m.cost_per_request / b.baseline_cost,
               m.avg_quality - b.baseline_quality,
               m.avg_groundedness - b.baseline_groundedness,
               CASE WHEN m.p95_latency_ms / b.baseline_latency >= 1.7
                          AND m.avg_groundedness - b.baseline_groundedness <= -.15
                    THEN 'critical' ELSE 'warning' END
        FROM gold.agg_model_metrics_5m m CROSS JOIN baseline b
        WHERE m.model_name='atlas-pro' AND m.prompt_version='support-v8'
          AND (m.p95_latency_ms / b.baseline_latency >= 1.5
            OR m.cost_per_request / b.baseline_cost >= 1.4
            OR m.avg_quality - b.baseline_quality <= -.08)
        """
    )


def _write_parquet(db: duckdb.DuckDBPyConnection) -> None:
    LAKE_DIR.mkdir(parents=True, exist_ok=True)
    exports = (
        ("bronze", "llm_request_events", "event_date, model_name"),
        ("silver", "llm_requests", "event_date, model_name"),
        ("gold", "agg_model_metrics_5m", "model_name"),
        ("gold", "fct_rollout_anomaly", "model_name"),
    )
    for layer, table, partition in exports:
        target = LAKE_DIR / layer / table
        if target.exists():
            shutil.rmtree(target)
        target.parent.mkdir(parents=True, exist_ok=True)
        db.execute(
            f"COPY {layer}.{table} TO ? "
            f"(FORMAT PARQUET, PARTITION_BY ({partition}), OVERWRITE_OR_IGNORE)",
            [str(target)],
        )


def build(seed: int = 42, requests: int = 18_000) -> BuildResult:
    started = time.perf_counter()
    reset()
    db = connect()
    try:
        _schema(db)
        _generate(db, requests, seed)
        _transform(db)
        audit(db, raise_on_failure=True)
        _write_parquet(db)
        counts = db.execute(
            """
            SELECT (SELECT count(*) FROM bronze.llm_request_events),
                   (SELECT count(*) FROM silver.llm_requests),
                   (SELECT count(*) FROM bronze.llm_request_events WHERE quarantine),
                   (SELECT count(*) FROM silver.llm_requests
                     WHERE arrival_delay_seconds > 60),
                   (SELECT count(*) FROM gold.fct_rollout_anomaly)
            """
        ).fetchone()
        raw, silver, quarantined, late, anomaly_windows = counts
        duration_ms = int((time.perf_counter() - started) * 1000)
        evidence = {"seed": seed, "requests": requests, "profile": "embedded"}
        db.execute(
            "INSERT INTO ops.pipeline_runs "
            "(run_at, action, scope, rows_touched, duration_ms, evidence) "
            "VALUES (current_timestamp, 'build', 'all', ?, ?, ?)",
            [silver, duration_ms, json.dumps(evidence)],
        )
        return BuildResult(
            raw=raw,
            silver=silver,
            duplicates_removed=raw - quarantined - silver,
            quarantined=quarantined,
            late_events=late,
            anomalous_windows=anomaly_windows,
            elapsed_seconds=duration_ms / 1000,
        )
    finally:
        db.close()


def audit(
    db: duckdb.DuckDBPyConnection | None = None, raise_on_failure: bool = False
) -> list[dict]:
    owns_connection = db is None
    db = db or connect(read_only=True)
    checks = {
        "request_id_is_unique": """
          SELECT count(*) = count(DISTINCT request_id) FROM silver.llm_requests
        """,
        "quarantine_has_reason": """
          SELECT count(*) = 0 FROM bronze.llm_request_events
          WHERE quarantine AND quarantine_reason IS NULL
        """,
        "tokens_are_nonnegative": """
          SELECT count(*) = 0 FROM silver.llm_requests
          WHERE input_tokens < 0 OR output_tokens < 0
        """,
        "cost_is_nonnegative": """
          SELECT count(*) = 0 FROM silver.llm_requests WHERE cost_usd < 0
        """,
        "scores_are_bounded": """
          SELECT count(*) = 0 FROM silver.llm_requests
          WHERE quality_score NOT BETWEEN 0 AND 1
             OR groundedness_score NOT BETWEEN 0 AND 1
        """,
        "event_precedes_ingest": """
          SELECT count(*) = 0 FROM silver.llm_requests WHERE event_ts > ingest_ts
        """,
        "aggregate_requests_reconcile": """
          SELECT (SELECT sum(requests) FROM gold.agg_model_metrics_5m)
               = (SELECT count(*) FROM silver.llm_requests)
        """,
        "anomalies_reference_known_windows": """
          SELECT count(*) = 0 FROM gold.fct_rollout_anomaly a
          LEFT JOIN gold.agg_model_metrics_5m m
            USING (window_start, model_name, prompt_version)
          WHERE m.window_start IS NULL
        """,
    }
    results = [
        {"name": name, "passed": bool(db.execute(sql).fetchone()[0])}
        for name, sql in checks.items()
    ]
    if owns_connection:
        db.close()
    failed = [item["name"] for item in results if not item["passed"]]
    if failed and raise_on_failure:
        raise AssertionError(f"data audits failed: {', '.join(failed)}")
    return results


def investigation() -> dict:
    db = connect(read_only=True)
    try:
        baseline = db.execute(
            "SELECT * FROM gold.mart_prompt_performance "
            "WHERE model_name='atlas-pro' AND prompt_version='support-v7'"
        ).fetchone()
        rollout = db.execute(
            "SELECT * FROM gold.mart_prompt_performance "
            "WHERE model_name='atlas-pro' AND prompt_version='support-v8'"
        ).fetchone()
        first = db.execute(
            "SELECT min(window_start)::VARCHAR FROM gold.fct_rollout_anomaly"
        ).fetchone()[0]
        series_rows = db.execute(
            """
            SELECT window_start::VARCHAR, prompt_version, requests,
                   p95_latency_ms, cost_per_request, avg_quality, avg_groundedness
            FROM gold.agg_model_metrics_5m
            WHERE model_name='atlas-pro'
            ORDER BY window_start, prompt_version
            """
        ).fetchall()
        series = [
            {
                "window_start": row[0], "prompt_version": row[1], "requests": row[2],
                "p95_latency_ms": row[3], "cost_per_request": row[4],
                "avg_quality": row[5], "avg_groundedness": row[6],
            }
            for row in series_rows
        ]
        model_rows = db.execute(
            "SELECT model_name, prompt_version, requests, p95_latency_ms, "
            "cost_per_request, avg_quality, avg_groundedness, error_rate "
            "FROM gold.mart_prompt_performance ORDER BY model_name, prompt_version"
        ).fetchall()
        models = [
            {
                "model_name": row[0], "prompt_version": row[1], "requests": row[2],
                "p95_latency_ms": row[3], "cost_per_request": row[4],
                "avg_quality": row[5], "avg_groundedness": row[6],
                "error_rate": row[7],
            }
            for row in model_rows
        ]
        affected = rollout[2]
        excess_cost = (rollout[5] - baseline[5]) * affected
        quality = audit(db)
        return {
            "incident": {
                "status": "regression detected",
                "model_name": "atlas-pro",
                "prompt_version": "support-v8",
                "previous_version": "support-v7",
                "first_detected": first,
                "affected_requests": affected,
                "latency_before_ms": baseline[3],
                "latency_after_ms": rollout[3],
                "latency_ratio": rollout[3] / baseline[3],
                "cost_before": baseline[5],
                "cost_after": rollout[5],
                "cost_ratio": rollout[5] / baseline[5],
                "quality_before": baseline[6],
                "quality_after": rollout[6],
                "groundedness_before": baseline[7],
                "groundedness_after": rollout[7],
                "observed_excess_cost": excess_cost,
            },
            "series": series,
            "models": models,
            "root_cause": [
                {"label": "Service", "value": "customer-support copilot"},
                {"label": "Model", "value": "atlas-pro"},
                {"label": "Prompt rollout", "value": "support-v8"},
                {"label": "Change", "value": "longer context + verbose output"},
                {"label": "Impact", "value": "latency, spend, groundedness"},
            ],
            "quality": {
                "duplicates_removed": db.execute(
                    "SELECT count(*) - count(DISTINCT request_id) "
                    "FROM bronze.llm_request_events WHERE NOT quarantine"
                ).fetchone()[0],
                "quarantined": db.execute(
                    "SELECT count(*) FROM bronze.llm_request_events WHERE quarantine"
                ).fetchone()[0],
                "late_events": db.execute(
                    "SELECT count(*) FROM silver.llm_requests "
                    "WHERE arrival_delay_seconds > 60"
                ).fetchone()[0],
                "parquet_files": sum(1 for _ in LAKE_DIR.rglob("*.parquet")),
                "audits_passed": sum(item["passed"] for item in quality),
                "audits_total": len(quality),
            },
        }
    finally:
        db.close()


def mitigate() -> dict:
    dossier = investigation()
    db = connect()
    try:
        incident = dossier["incident"]
        rollout_requests = incident["affected_requests"]
        hours = db.execute(
            "SELECT epoch(max(event_ts)-min(event_ts))/3600 FROM silver.llm_requests"
        ).fetchone()[0]
        projected_daily_requests = int((rollout_requests / max(hours * .38, .1)) * 24)
        daily_savings = (
            incident["cost_after"] - incident["cost_before"]
        ) * projected_daily_requests
        evidence = {
            "action": "rollback support-v8 to support-v7",
            "projected_daily_requests": projected_daily_requests,
            "projected_daily_savings_usd": daily_savings,
            "expected_p95_reduction_ms": (
                incident["latency_after_ms"] - incident["latency_before_ms"]
            ),
            "expected_groundedness_recovery": (
                incident["groundedness_before"] - incident["groundedness_after"]
            ),
            "decision": "rollback recommended",
        }
        db.execute(
            "INSERT INTO ops.pipeline_runs "
            "(run_at, action, scope, rows_touched, duration_ms, evidence) "
            "VALUES (current_timestamp, 'mitigate', 'support-v8', ?, 0, ?)",
            [rollout_requests, json.dumps(evidence)],
        )
        return evidence
    finally:
        db.close()


def summary() -> dict:
    dossier = investigation()
    return {
        "counts": dossier["quality"],
        "incident": dossier["incident"],
        "series": dossier["series"],
    }
