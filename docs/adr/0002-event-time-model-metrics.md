# ADR 0002: Model metrics use event time

- Status: Accepted
- Date: 2026-07-31

## Decision

Every request records both `event_ts` and `ingest_ts`. Five-minute model and
prompt metrics are keyed by event time so producer buffering and retries do not
move a rollout regression into the wrong interval. In the distributed profile,
Flink owns watermarks and late-event state.

## Consequence

Operational charts align with the actual rollout timeline. Late events may
revise a recent metric window, so streaming and historical results must be
reconciled by audit.
