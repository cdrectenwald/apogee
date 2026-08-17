# ADR 0003: Open storage with an Iceberg scale path

- Status: Accepted
- Date: 2026-07-31

## Decision

Store embedded-profile data as Parquet partitioned by event date and model.
Adopt Iceberg in the distributed profile when atomic commits, concurrent
writers, time travel, schema evolution, and partition evolution are required.

## Consequence

Local artifacts remain inspectable by many engines. Parquet alone is not
presented as a transactional table layer; Iceberg is introduced when the
operational requirements justify it.
