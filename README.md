`msggraph` connector
====================

This entire repo is meant to help developing and testing a
[custom open telemetry collector connector][otel-custom-connector].
The connector is supposed to work as an add-on to the 
[servicegraphconnector].

What `msggraph` does
--------------------

The connector fills in (what I consider) a missing piece
in the service graph connector, viz. edges in the node graph
for send- and receive spans when `span.kind == producer|consumer`.

In particular:

* When `span.kind == producer` and `span.operation.type == send`,
    an edge is created with "client" set to `service.name`, and
    "server" set to `{messaging.system}/{messaging.destination.name}`.
* When `span.kind == consumer` and `span.operation.type == receive`,
    and edge is created with "client" set to `{messaging.system}/{messaging.destination.name}`
    and "server" set to `service.name`.

See [Open Telemetry's semantic messaging convenctions][otel-semconv-messaging]
for further details.

The connector is implemented in go in the otel-collector/msggraph folder.

The metrics that are actually updated through this connector is:

1. `traces_service_graph_request_total`
2. `traces_service_graph_request_failed_total`
3. `traces_service_graph_request_server_second`

The rest of the owl
-------------------

There's a whole lot of other stuff in the repo, and most of this is for
creating a locally reproducible environment to test and develop `msggraph`
in.

- In `otel-collector/` there are, in addition to the already-mentioned
    `mssgraph` implementation, a `build-config.yaml` together with a `Dockerfile`
    to build a docker image that runs an Open Telemetry collector with `mssgraph`
    available as a connector.
- `docker-compose.yaml` sets up an architecture to test the `msggraph` image.
    It contains:
        * A basic `kafka` service, working as a messaging broker.
        * Basic sender and receiver services, which, you guessed it,
            sends and received messages on kafka, respectively.
            These services are instrumented to create send and receive traces
            that will be sent to the collector.
        * grafana, mimir, and tempo, serving as visualization and backend for metrics
            and traces, respectively.

Running whole environment shouldn't be any more difficult than a simple

```bash
docker compose up --build -d
```

If all goes well, the sender service will send messages on the kafka topic `events`
every `2` seconds, which should be picked up and read by the receiver.
The traces emitted by the sender and receiver will be sent to the open telemetry collector,
and eventually be viewable in grafana.
What `msggraph` brings to the table is that these traces will show up in the service graph
panel with a virtual broker node. In this case called `kafka/events`.

[otel-custom-connector]: https://opentelemetry.io/docs/collector/extend/custom-component/connector/
[otel-semconv-messaging]: https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/
[servicegraphconnector]: https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/connector/servicegraphconnector