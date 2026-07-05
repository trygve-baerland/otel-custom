"""Kafka producer with hand-rolled OpenTelemetry messaging spans.

We create the PRODUCER span ourselves (rather than via auto-instrumentation)
so we control the semantic-convention attributes and the trace topology:
trace context is injected into the Kafka message headers, and the consumer
will *link* to this span rather than be parented by it.
"""

import json
import os
import signal
import time
import uuid

from kafka import KafkaProducer
from opentelemetry import trace
from opentelemetry.propagate import inject
from opentelemetry.semconv._incubating.attributes import messaging_attributes as msg
from opentelemetry.semconv.attributes import server_attributes as srv

from .telemetry import setup_telemetry

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "events")
INTERVAL_SECONDS = float(os.environ.get("SEND_INTERVAL_SECONDS", "2"))

_running = True


def _stop(signum, frame):
    global _running
    _running = False


def _broker_host_port(bootstrap: str):
    """First bootstrap server -> (host, port) for server.address/server.port."""
    first = bootstrap.split(",")[0].strip()
    host, _, port = first.partition(":")
    return host, int(port) if port else None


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

    provider = setup_telemetry("sender")
    tracer = trace.get_tracer("sender")
    broker_host, broker_port = _broker_host_port(BOOTSTRAP_SERVERS)

    print(f"sender: connecting to {BOOTSTRAP_SERVERS}, topic={TOPIC!r}", flush=True)
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        retry_backoff_ms=1000,
        reconnect_backoff_max_ms=10000,
    )

    seq = 0
    while _running:
        seq += 1
        message = make_message(seq)
        body = json.dumps(message).encode("utf-8")

        # Span name is "{operation.name} {destination.name}" per messaging semconv.
        with tracer.start_as_current_span(
            f"send {TOPIC}", kind=trace.SpanKind.PRODUCER
        ) as span:
            span.set_attribute(msg.MESSAGING_SYSTEM, "kafka")
            span.set_attribute(msg.MESSAGING_DESTINATION_NAME, TOPIC)
            span.set_attribute(msg.MESSAGING_OPERATION_NAME, "send")
            span.set_attribute(msg.MESSAGING_OPERATION_TYPE, "send")
            span.set_attribute(msg.MESSAGING_MESSAGE_ID, message["id"])
            span.set_attribute(msg.MESSAGING_KAFKA_MESSAGE_KEY, message["id"])
            span.set_attribute(msg.MESSAGING_MESSAGE_BODY_SIZE, len(body))
            if broker_host:
                span.set_attribute(srv.SERVER_ADDRESS, broker_host)
            if broker_port:
                span.set_attribute(srv.SERVER_PORT, broker_port)

            # Inject W3C trace context into Kafka headers so the consumer can
            # link back to this span.
            carrier: dict[str, str] = {}
            inject(carrier)
            headers = [(k, v.encode("utf-8")) for k, v in carrier.items()]

            future = producer.send(
                TOPIC, key=message["id"], value=message, headers=headers
            )
            try:
                meta = future.get(timeout=10)
                span.set_attribute(
                    msg.MESSAGING_DESTINATION_PARTITION_ID, str(meta.partition)
                )
                span.set_attribute(msg.MESSAGING_KAFKA_OFFSET, meta.offset)
                print(
                    f"sender: sent seq={seq} -> {meta.topic}[{meta.partition}]@{meta.offset}",
                    flush=True,
                )
            except Exception as exc:  # noqa: BLE001 - demo: record and keep going
                span.record_exception(exc)
                span.set_status(trace.Status(trace.StatusCode.ERROR, str(exc)))
                print(f"sender: send failed for seq={seq}: {exc}", flush=True)

        time.sleep(INTERVAL_SECONDS)

    print("sender: flushing and shutting down", flush=True)
    producer.flush()
    producer.close()
    provider.shutdown()


if __name__ == "__main__":
    main()
