# Apogee

**Open-source observability and analytics for production AI systems.**

An LLM rollout can pass its deploy checks while quietly increasing latency,
token spend, and low-quality answers. The evidence usually lives in separate
places: application logs, provider invoices, traces, and evaluation runs.
Apogee turns every model request into one queryable event so a team can answer:

> What changed, which model or prompt version caused it, who was affected, and
> what do we recover by rolling it back?

The included incident is synthetic and deterministic. A customer-support prompt
rollout (`support-v8`) produces longer completions, nearly doubles p95 latency,
raises cost per request, and lowers groundedness. Apogee detects the shift in
five-minute event-time windows and quantifies the rollback.

## Run it

Python 3.11+ is the only prerequisite for the embedded profile.

```bash
python -m pip install -e .
python -m apogee demo
```

On Windows, `./demo.ps1` performs the same workflow. Open
<http://127.0.0.1:8000> and use the four interactive incident controls.

To run the distributed profile on Windows, including the WSL Docker fallback
used when Docker Desktop is unavailable:

```powershell
.\infra\distributed\manage.ps1 up
.\infra\distributed\manage.ps1 status
```

## What the demo actually does

1. Generates 18,000 request traces across three models and four prompt variants.
2. Records model, prompt version, tokens, latency, cost, status, quality, and
   groundedness for every request.
3. Preserves producer retries and invalid events in bronze.
4. Deduplicates request effects and quarantines malformed records.
5. Computes five-minute model/prompt metrics by event time.
6. Compares the new prompt with its own pre-rollout baseline.
7. Detects simultaneous latency, cost, quality, and groundedness regressions.
8. Isolates `atlas-pro / support-v8` as the responsible rollout.
9. Estimates the latency, quality, and cost recovered by rolling back.
10. Writes bronze, silver, and gold data to partitioned Parquet.

The default local run currently produces 18,106 bronze events, 18,000 unique
requests, 23 anomalous windows, 20 quarantined events, and 86 duplicate retries.
These are deterministic demo observations, not production throughput claims.

## Data model

```text
bronze.llm_request_events       raw request telemetry and quarantine evidence
silver.llm_requests             typed, deduplicated request facts
gold.agg_model_metrics_5m       rolling latency, cost, quality, and error metrics
gold.fct_rollout_anomaly        baseline-relative anomalous windows
gold.mart_prompt_performance    model and prompt-version comparison
ops.pipeline_runs               build and mitigation evidence
```

## Two profiles

### Embedded profile — running and tested

```text
Python simulator → DuckDB transformations → partitioned Parquet
                                      └──→ investigation API and UI
```

This profile optimizes clone-to-demo reliability. It proves the data model,
event-time windows, idempotency, metrics, anomaly logic, contracts, and decision
workflow without requiring cloud credentials or a container cluster.

### Distributed profile — running locally

```text
LLM gateway → Kafka/Redpanda → Flink → Iceberg on MinIO
                                      ├──→ PostgreSQL catalog metadata
                                      ├──→ Trino ad hoc SQL
                                      └──→ Grafana metrics and alerts
```

The distributed profile now runs end to end: a paced producer writes request
events to Redpanda, Flink shares one deduplicated stream across raw and
five-minute Iceberg sinks, PostgreSQL coordinates concurrent catalog commits,
and Trino and Grafana read the result. The verified local smoke run committed
18,000 rows with 18,000 distinct request IDs and completed four consecutive
MinIO-backed checkpoints. These are correctness observations, not production
scale claims. See `infra/distributed/README.md` and
`bench/DISTRIBUTED_SMOKE.md`.

## Correctness gates

```bash
python -m pip install -e ".[dev]"
python -m ruff check .
python -m pytest -q
python -m apogee demo --no-serve
python -m apogee audit
python -m apogee contract-check
python -m apogee mitigate
```

Audits verify request uniqueness, quarantine reasons, nonnegative token/cost
values, bounded eval scores, event-time ordering, aggregate reconciliation, and
anomaly lineage. The YAML source contract is checked against the physical
bronze table.

## Why this is a data-engineering project

The user interface is the last mile. The core work is building a trustworthy
chain from unreliable high-volume events to an operational decision:

- durable and idempotent event ingestion;
- event-time windowing and late-data semantics;
- open historical storage and partition design;
- streaming and historical metric reconciliation;
- version-aware model and prompt attribution;
- quality scores joined with operational and financial telemetry;
- contract enforcement, data audits, and replayable evidence.

## Open source

Apogee is MIT licensed and uses synthetic data only. Read
`CONTRIBUTING.md`, `SECURITY.md`, and `CODE_OF_CONDUCT.md` before contributing.
Performance claims must include the commit, command, hardware, input shape, and
raw output.
