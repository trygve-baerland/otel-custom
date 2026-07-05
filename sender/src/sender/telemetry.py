"""OpenTelemetry setup, shared shape across services.

We wire the SDK explicitly and create the messaging spans by hand in the
service code (see main.py) rather than using auto-instrumentation, so we
control both the semantic-convention attributes and the trace topology.
"""

import os

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    ConsoleSpanExporter,
    SimpleSpanProcessor,
)


def setup_telemetry(default_service_name: str) -> TracerProvider:
    service_name = os.environ.get("OTEL_SERVICE_NAME", default_service_name)
    endpoint = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")

    resource = Resource.create({"service.name": service_name})
    provider = TracerProvider(resource=resource)
    # insecure=True: collector's OTLP gRPC endpoint is plaintext in this demo.
    provider.add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint, insecure=True))
    )
    # Debug aid: print spans to stdout so we can see whether they're generated
    # at all, independent of the collector. Toggle with OTEL_DEBUG_CONSOLE.
    if os.environ.get("OTEL_DEBUG_CONSOLE", "").lower() in ("1", "true", "yes"):
        provider.add_span_processor(SimpleSpanProcessor(ConsoleSpanExporter()))
    trace.set_tracer_provider(provider)

    # No auto-instrumentation to install: the service code creates spans
    # directly and uses the default W3C propagator for Kafka-header context.

    print(
        f"otel: service.name={service_name!r} exporting OTLP -> {endpoint}",
        flush=True,
    )
    return provider
