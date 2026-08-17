from __future__ import annotations

import json
import os
import random
import time
from datetime import UTC, datetime, timedelta

from confluent_kafka import Producer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
COUNT = int(os.getenv("REQUEST_COUNT", "18000"))
RATE = int(os.getenv("PRODUCER_RATE", "1500"))
SEED = int(os.getenv("SEED", "42"))
TOPIC = os.getenv("KAFKA_TOPIC", "llm.request.v1")


def request_event(index: int, rng: random.Random) -> dict:
    event_ts = datetime(2026, 7, 30, 14, tzinfo=UTC) + timedelta(seconds=index)
    model_roll = rng.random()
    model = "atlas-small" if model_roll < .55 else "atlas-pro" if model_roll < .90 else "atlas-reasoner"
    rollout = index >= int(COUNT * .62)
    prompt = "support-v8" if model == "atlas-pro" and rollout else "support-v7" if model == "atlas-pro" else "default-v3"
    gaussian = rng.gauss(0, 1)
    input_tokens = max(40, int(520 + gaussian * 125))
    output_base = {"atlas-small": 170, "atlas-pro": 310, "atlas-reasoner": 570}[model]
    output_tokens = max(20, int(output_base * (1.72 if prompt == "support-v8" else 1) + gaussian * 38))
    latency_base = {"atlas-small": 620, "atlas-pro": 1180, "atlas-reasoner": 3100}[model]
    latency_ms = max(80, latency_base * (1.88 if prompt == "support-v8" else 1) + gaussian * 125)
    quality = min(1, max(0, {"atlas-small": .84, "atlas-pro": .91, "atlas-reasoner": .93}[model] - (.15 if prompt == "support-v8" else 0) + gaussian * .035))
    groundedness = min(1, max(0, {"atlas-small": .82, "atlas-pro": .90, "atlas-reasoner": .92}[model] - (.20 if prompt == "support-v8" else 0) + gaussian * .04))
    input_rate, output_rate = {"atlas-small": (.15, .60), "atlas-pro": (2, 8), "atlas-reasoner": (5, 20)}[model]
    cost = input_tokens / 1_000_000 * input_rate + output_tokens / 1_000_000 * output_rate
    ingest_ts = event_ts + timedelta(seconds=rng.choice([1, 4, 20, 90, 480, 2100]))
    return {
        "request_id": f"req-{index:08d}", "trace_id": f"trace-{index:08d}",
        "tenant_id": f"tenant-{rng.randint(1, 40):03d}",
        "event_ts": event_ts.isoformat().replace("+00:00", "Z"),
        "ingest_ts": ingest_ts.isoformat().replace("+00:00", "Z"),
        "model_name": model, "prompt_version": prompt,
        "input_tokens": input_tokens, "output_tokens": output_tokens,
        "latency_ms": round(latency_ms, 3), "cost_usd": cost,
        "quality_score": quality, "groundedness_score": groundedness,
        "status_code": 500 if rng.random() < .02 else 200,
    }


def main() -> None:
    rng = random.Random(SEED)
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all"})
    started = time.perf_counter()
    for i in range(COUNT):
        event = request_event(i, rng)
        payload = json.dumps(event).encode()
        producer.produce(TOPIC, key=event["request_id"], value=payload)
        if i and i % 211 == 0:
            producer.produce(TOPIC, key=event["request_id"], value=payload)
        if i % 100 == 0:
            producer.poll(0)
        if RATE > 0 and (i + 1) % 100 == 0:
            remaining = started + (i + 1) / RATE - time.perf_counter()
            if remaining > 0:
                time.sleep(remaining)
    producer.flush(30)
    elapsed = time.perf_counter() - started
    print(json.dumps({"topic": TOPIC, "unique_requests": COUNT, "elapsed_seconds": elapsed,
                      "events_per_second": COUNT / elapsed}))


if __name__ == "__main__":
    main()
