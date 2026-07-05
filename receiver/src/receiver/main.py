"""Kafka consumer with hand-rolled OpenTelemetry messaging spans.

Each message gets its own CONSUMER span in a NEW trace, carrying a span *link*
back to the producer span found in the message headers -- deliberately not a
parent-child relationship. Attribute keys come from the OTel semconv package
so they track the current spec version.
"""

import json
import os
import signal

from kafka import KafkaConsumer
from opentelemetry import trace
from opentelemetry.propagate import extract
from opentelemetry.semconv._incubating.attributes import messaging_attributes as msg
from opentelemetry.semconv.attributes import server_attributes as srv

from .telemetry import setup_telemetry

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "events")
GROUP_ID = os.environ.get("KAFKA_GROUP_ID", "receiver")

_running = True


def _stop(signum, frame):
    global _running
    _running = False


def _broker_host_port(bootstrap: str):
    """First bootstrap server -> (host, port) for server.address/server.port."""
    first = bootstrap.split(",")[0].strip()
    host, _, port = first.partition(":")
    return host, int(port) if port else None


def _producer_link(record) -> list:
    """Span link to the producer, from the trace context in the Kafka headers.

    We extract the propagated context but deliberately do NOT use it as the
    parent -- the consumer span is its own root trace, joined to the producer
    only by this link.
    """
    carrier = {
        key: value.decode("utf-8")
        for key, value in (record.headers or [])
        if value is not None
    }
    producer_ctx = extract(carrier)
    producer_sc = trace.get_current_span(producer_ctx).get_span_context()
    if producer_sc.is_valid:
        return [trace.Link(producer_sc)]
    return []


def main() -> None:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    provider = setup_telemetry("receiver")
    tracer = trace.get_tracer("receiver")
    broker_host, broker_port = _broker_host_port(BOOTSTRAP_SERVERS)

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
        consumer_timeout_ms=1000,
        retry_backoff_ms=1000,
    )

    while _running:
        for record in consumer:
            if not _running:
                break
            # New root trace, linked (not parented) to the producer span.
            with tracer.start_as_current_span(
                f"receive {record.topic}",
                kind=trace.SpanKind.CONSUMER,
                links=_producer_link(record),
            ) as span:
                span.set_attribute(msg.MESSAGING_SYSTEM, "kafka")
                span.set_attribute(msg.MESSAGING_DESTINATION_NAME, record.topic)
                span.set_attribute(msg.MESSAGING_OPERATION_NAME, "receive")
                span.set_attribute(msg.MESSAGING_OPERATION_TYPE, "receive")
                span.set_attribute(
                    msg.MESSAGING_DESTINATION_PARTITION_ID, str(record.partition)
                )
                span.set_attribute(msg.MESSAGING_KAFKA_OFFSET, record.offset)
                span.set_attribute(msg.MESSAGING_CONSUMER_GROUP_NAME, GROUP_ID)
                if record.key:
                    span.set_attribute(msg.MESSAGING_KAFKA_MESSAGE_KEY, record.key)
                if isinstance(record.value, dict) and record.value.get("id"):
                    span.set_attribute(msg.MESSAGING_MESSAGE_ID, record.value["id"])
                if broker_host:
                    span.set_attribute(srv.SERVER_ADDRESS, broker_host)
                if broker_port:
                    span.set_attribute(srv.SERVER_PORT, broker_port)

                seq = (
                    record.value.get("seq")
                    if isinstance(record.value, dict)
                    else None
                )
                print(
                    f"receiver: got seq={seq} key={record.key} "
                    f"from {record.topic}[{record.partition}]@{record.offset}",
                    flush=True,
                )

    print("receiver: shutting down", flush=True)
    consumer.close()
    provider.shutdown()


if __name__ == "__main__":
    main()
