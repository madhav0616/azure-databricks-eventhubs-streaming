from __future__ import annotations

import json
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer


TOPIC = "orders-events"
BOOTSTRAP = "localhost:9092"
STORES = ["NYC", "SFO", "CHI", "DAL"]
EVENT_TYPES = ["ORDER", "REFUND", "CANCEL"]


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def make_event() -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_ts": now_iso(),
        "customer_id": f"C{random.randint(1, 50):03d}",
        "store_id": random.choice(STORES),
        "amount": round(random.uniform(5, 250), 2),
        "event_type": random.choice(EVENT_TYPES),
    }


def main() -> None:
    p = Producer({"bootstrap.servers": BOOTSTRAP})
    for _ in range(200):
        evt = make_event()
        p.produce(TOPIC, value=json.dumps(evt).encode("utf-8"))
        p.poll(0)
        time.sleep(0.05)
    p.flush()
    print("✅ Produced 200 events to", TOPIC)


if __name__ == "__main__":
    main()
