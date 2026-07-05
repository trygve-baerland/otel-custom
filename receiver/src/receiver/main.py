"""Minimal Kafka consumer.

Subscribes to a topic and prints each message it receives. Instrumentation
(OpenTelemetry) is intentionally left out for now — the plain, working
baseline that mirrors the sender.
"""

import json
import os
import signal

from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "events")
GROUP_ID = os.environ.get("KAFKA_GROUP_ID", "receiver")

_running = True


def _stop(signum, frame):
    global _running
    _running = False


def main() -> None:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    print(
        f"receiver: connecting to {BOOTSTRAP_SERVERS}, "
        f"topic={TOPIC!r}, group={GROUP_ID!r}",
        flush=True,
    )
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        # short poll timeout so we notice shutdown signals promptly
        consumer_timeout_ms=1000,
        retry_backoff_ms=1000,
    )

    while _running:
        # consumer_timeout_ms makes this loop return periodically even with no
        # messages, so we can re-check the shutdown flag.
        for record in consumer:
            if not _running:
                break
            print(
                f"receiver: got seq={record.value.get('seq')} "
                f"key={record.key} from {record.topic}[{record.partition}]@{record.offset}",
                flush=True,
            )

    print("receiver: shutting down", flush=True)
    consumer.close()


if __name__ == "__main__":
    main()
