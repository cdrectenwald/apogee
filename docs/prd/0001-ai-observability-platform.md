# AI Observability and Analytics Platform

## Problem

Production AI teams cannot explain regressions quickly because request traces,
provider cost, application latency, prompt versions, and evaluation scores live
in separate systems. A rollout may keep returning HTTP 200 while becoming
slower, more expensive, and less grounded.

## North-star question

Which model or prompt rollout caused the change in customer experience, what
did it cost, and what will the team recover by rolling it back?

## Users

- AI platform engineer investigating rollout regressions.
- Product engineer comparing prompt and model versions.
- FinOps owner tracking token cost and provider spend.
- On-call engineer deciding whether to roll back.

## v0 acceptance criteria

- Capture a complete request event with model, prompt version, tokens, latency,
  cost, status, and quality scores.
- Provide exactly-once effect when producers retry an event.
- Compute five-minute metrics by event time.
- Compare rollout performance against a pre-rollout baseline.
- Detect latency, cost, quality, and groundedness regressions.
- Attribute the incident to a model and prompt version.
- Quantify the expected rollback impact.
- Preserve raw and conformed history in partitioned Parquet.
- Run locally without credentials and enforce contracts and quality audits.

## Explicitly out of scope for the embedded profile

Provider credentials, real customer prompts, distributed fault tolerance, and
unmeasured throughput claims. The distributed profile owns those concerns.
