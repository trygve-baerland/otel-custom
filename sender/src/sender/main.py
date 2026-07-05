"""Minimal Kafka producer.

Publishes a JSON message to a topic on a fixed interval. Instrumentation
(OpenTelemetry) is intentionally left out for now — this is the plain,
working baseline we'll build on.
"""

import json
import os
import signal
import time
import uuid

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "events")
INTERVAL_SECONDS = float(os.environ.get("SEND_INTERVAL_SECONDS", "2"))

_running = True


def _stop(signum, frame):
    global _running
    _running = False


def make_message(seq: int) -> dict:
    return {
        "id": str(uuid.uuid4()),
        "seq": seq,
        "sent_at": time.time(),
        "payload": f"hello #{seq}",
    }


def main() -> None:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    print(f"sender: connecting to {BOOTSTRAP_SERVERS}, topic={TOPIC!r}", flush=True)
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        # keep retrying on startup while the broker comes up
        retry_backoff_ms=1000,
        reconnect_backoff_max_ms=10000,
    )

    seq = 0
    while _running:
        seq += 1
        msg = make_message(seq)
        future = producer.send(TOPIC, key=msg["id"], value=msg)
        try:
            meta = future.get(timeout=10)
            print(
                f"sender: sent seq={seq} -> {meta.topic}[{meta.partition}]@{meta.offset}",
                flush=True,
            )
        except Exception as exc:  # noqa: BLE001 - demo: log and keep going
            print(f"sender: send failed for seq={seq}: {exc}", flush=True)
        time.sleep(INTERVAL_SECONDS)

    print("sender: flushing and shutting down", flush=True)
    producer.flush()
    producer.close()


if __name__ == "__main__":
    main()
