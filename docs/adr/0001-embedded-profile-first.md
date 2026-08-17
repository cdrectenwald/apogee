# ADR 0001: Prove semantics in an embedded profile first

- Status: Accepted
- Date: 2026-07-31

## Context

The project needs to prove request identity, event-time metrics, prompt-version
attribution, anomaly logic, and decision evidence. Requiring five distributed
services before those semantics work would make the demo fragile without making
the data model more correct.

## Decision

Use DuckDB and partitioned Parquet for the default profile. Preserve explicit
interfaces at the event log, stream transformation, historical table, SQL, and
dashboard boundaries so the distributed profile can replace each component.

## Consequence

The default demo is fast and reproducible. It cannot claim broker recovery,
streaming checkpoint recovery, or concurrent lakehouse writes. Those must be
measured separately with Kafka/Redpanda, Flink, and Iceberg.
