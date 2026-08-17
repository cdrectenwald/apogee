# Distributed profile

This profile maps the tested embedded semantics onto a production-shaped open
source stack:

```text
LLM gateway
  -> Kafka / Redpanda topic: llm.request.v1
  -> Flink event-time jobs
  -> Iceberg request and five-minute metric tables on MinIO
  -> PostgreSQL-backed REST catalog metadata
  -> Trino for investigative SQL
  -> Grafana for operational metrics and alerts
```

## Component responsibilities

- **Kafka/Redpanda:** durable, replayable request events and producer retries.
- **Flink:** idempotency, watermarks, five-minute windows, version baselines,
  and anomaly signals with checkpointed state.
- **Iceberg:** atomic historical tables, schema evolution, snapshot rollback,
  and partition evolution.
- **PostgreSQL:** concurrent Iceberg catalog commits without a single-file
  metadata lock.
- **Trino:** ad hoc SQL across traces, rollout history, spend, and evaluations.
- **Grafana:** on-call dashboards and alert routing.

## Completion gate

The distributed profile is not benchmark-complete until CI or a documented
test environment demonstrates:

1. producer retry with exactly-once downstream effect;
2. broker restart without acknowledged-event loss;
3. Flink checkpoint recovery during an active rollout;
4. late events revising the correct event-time windows;
5. Iceberg commit recovery and snapshot inspection;
6. streaming/gold reconciliation;
7. sustained throughput and p99 metric freshness with stated hardware.

No number belongs in the root README until its command and raw result are
checked into `bench/`.

## Run locally

Docker needs at least 8 GB of memory available to its Linux engine. On Windows,
the launcher uses Docker Desktop when available and automatically falls back to
the Docker engine in the `Ubuntu` WSL distro.

```powershell
.\infra\distributed\manage.ps1 up
.\infra\distributed\manage.ps1 status
```

The portable Compose command remains:

```powershell
docker compose -f compose.distributed.yaml up -d --build
docker compose -f compose.distributed.yaml logs -f request-producer flink-submit
```

Surfaces:

- Redpanda Console: <http://localhost:8081>
- Flink: <http://localhost:8082>
- MinIO: <http://localhost:9001> (`admin` / `password123`)
- Trino: <http://localhost:8083>
- Grafana: <http://localhost:3000> (`admin` / `admin`)

Verify the Iceberg tables through Trino:

```powershell
docker compose -f compose.distributed.yaml exec -T trino trino `
  --execute "SELECT count(*) FROM iceberg.apogee.llm_requests"

docker compose -f compose.distributed.yaml exec -T trino trino `
  --execute "SELECT model_name, prompt_version, approx_percentile(latency_ms, 0.95), avg(cost_usd), avg(groundedness_score) FROM iceberg.apogee.llm_requests GROUP BY 1,2 ORDER BY 1,2"
```

Stop the profile without deleting its data:

```powershell
.\infra\distributed\manage.ps1 down
```

Use `down -v` only when you intentionally want to remove the MinIO warehouse,
Flink checkpoints, and PostgreSQL catalog metadata.
