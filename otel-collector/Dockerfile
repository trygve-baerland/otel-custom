# --- Build the custom collector distribution with ocb ---
FROM golang:1.26-bookworm AS build
WORKDIR /build

# The OpenTelemetry Collector Builder, version-matched to builder-config.yaml.
RUN go install go.opentelemetry.io/collector/cmd/builder@v0.155.0

# Manifest + the local connector module. The manifest's `path: ./msggraph`
# resolves relative to this WORKDIR, and output goes to ./_build.
COPY builder-config.yaml .
COPY msggraph ./msggraph
RUN builder --config=builder-config.yaml

# --- Runtime image ---
FROM gcr.io/distroless/base-debian12:nonroot
COPY --from=build /build/_build/otelcol-msggraph /otelcol-msggraph
# Baked config; the compose file mounts over it for quick iteration.
COPY config.yaml /etc/otel/config.yaml
ENTRYPOINT ["/otelcol-msggraph"]
CMD ["--config=/etc/otel/config.yaml"]
