# Distributed correctness smoke run

This is a local correctness observation, not a production benchmark. The
repository had no commit yet, so the result must be repeated from a clean,
committed revision before it is used as a portfolio performance claim.

## Environment

- Date: 2026-08-02
- Host: Lenovo 82KD, AMD Ryzen 5 5500U (6 cores / 12 logical processors),
  13.8 GB RAM
- Host OS: Windows 10.0.26200.0
- Runtime: Ubuntu on WSL2, Linux 6.6.114.1, Docker Engine 29.1.3
- Input: 18,000 deterministic unique request IDs plus replayed producer events
- Producer target: 1,500 unique requests per second

## Commands

```powershell
.\infra\distributed\manage.ps1 up

wsl -d Ubuntu -u root -- docker exec apogee-distributed-trino-1 trino `
  --execute 'SELECT count(*), count(DISTINCT request_id) FROM iceberg.apogee.llm_requests'
```

## Raw observations

```text
producer elapsed_seconds=12.00032269
producer events_per_second=1499.95966483

Flink job state=RUNNING
checkpoints completed=4 failed=0
latest checkpoint duration_ms=170
latest checkpoint state_size_bytes=1393533
checkpoint location=s3://warehouse/flink-checkpoints/66f3f62c54173429c1771717c219f429/chk-4

Trino row count=18000
Trino distinct request_id count=18000
```

The equality of row count and distinct request ID count is the downstream
idempotency assertion. Broker-loss recovery, task-manager failure recovery,
late-event correction, and sustained-load freshness remain separate gates.
