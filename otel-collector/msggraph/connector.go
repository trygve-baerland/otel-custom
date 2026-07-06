package msggraph

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	conventions "go.opentelemetry.io/otel/semconv/v1.40.0"

	"go.uber.org/zap"
)

// scopeName is the instrumentation scope stamped on the metrics we emit.
const scopeName = "otelcol/msggraph"

type connectorImp struct {
	config          Config
	metricsConsumer consumer.Metrics
	logger          *zap.Logger

	flushInterval time.Duration

	// startTime is the cumulative-series start; constant for the process
	// lifetime so Prometheus reads a monotonic counter rather than resets.
	startTime pcommon.Timestamp

	mu    sync.Mutex
	edges map[edgeKey]*edgeStats

	ticker *time.Ticker
	done   chan struct{}
}

// edgeKey identifies one directed edge in the service graph.
type edgeKey struct {
	source, target string
}

// edgeStats is the cumulative aggregation for a single edge. Every field only
// ever grows over the process lifetime (cumulative temporality).
type edgeStats struct {
	requests uint64
	failed   uint64
}

// Capabilities implements [connector.Traces].
func (c *connectorImp) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{
		MutatesData: false,
	}
}

// Start launches the periodic flush loop.
func (c *connectorImp) Start(_ context.Context, _ component.Host) error {
	c.ticker = time.NewTicker(c.flushInterval)
	c.done = make(chan struct{})
	go func() {
		for {
			select {
			case <-c.ticker.C:
				if err := c.flush(context.Background()); err != nil {
					c.logger.Error("msggraph flush failed", zap.Error(err))
				}
			case <-c.done:
				return
			}
		}
	}()
	return nil
}

// Shutdown stops the flush loop and emits a final snapshot.
func (c *connectorImp) Shutdown(ctx context.Context) error {
	if c.ticker != nil {
		c.ticker.Stop()
	}
	if c.done != nil {
		close(c.done)
	}
	return c.flush(ctx)
}

// ConsumeTraces implements [connector.Traces].
func (c *connectorImp) ConsumeTraces(ctx context.Context, td ptrace.Traces) error {
	return c.aggregateMetrics(ctx, td)
}

func newConnector(
	logger *zap.Logger,
	config component.Config,
	nextConsumer consumer.Metrics,
) (*connectorImp, error) {
	logger.Info("Building msggraph connector")
	cfg := config.(*Config)

	return &connectorImp{
		config:          *cfg,
		logger:          logger,
		metricsConsumer: nextConsumer,
		flushInterval:   cfg.flushInterval(),
		startTime:       pcommon.NewTimestampFromTime(time.Now()),
		edges:           make(map[edgeKey]*edgeStats),
	}, nil
}

var _ connector.Traces = new(connectorImp)

func (c *connectorImp) aggregateMetrics(ctx context.Context, td ptrace.Traces) error {
	rss := td.ResourceSpans()

	for _, rs := range rss.All() {
		rattr := rs.Resource().Attributes()

		serviceName, ok := findServiceName(rattr)
		// If no service name, we skip
		if !ok {
			continue
		}

		for _, scopeSpan := range rs.ScopeSpans().All() {
			for _, span := range scopeSpan.Spans().All() {
				switch span.Kind() {
				case ptrace.SpanKindConsumer:
					edge, ok := buildReceiverEdge(span, serviceName)
					if !ok {
						continue
					}
					c.aggregateEdgeMetrics(edge)
				case ptrace.SpanKindProducer:
					edge, ok := buildSenderEdge(span, serviceName)
					if !ok {
						continue
					}
					c.aggregateEdgeMetrics(edge)
				default:
					continue
				}
			}
		}
	}
	return nil
}

type edgeData struct {
	Source, Target string
	Failed         bool
	LatencySec     float64
}

// aggregateEdgeMetrics folds one observed edge into the cumulative store.
// Safe for concurrent callers (ConsumeTraces may run on multiple goroutines).
func (c *connectorImp) aggregateEdgeMetrics(edge edgeData) bool {
	key := edgeKey{source: edge.Source, target: edge.Target}

	c.mu.Lock()
	defer c.mu.Unlock()

	st, ok := c.edges[key]
	if !ok {
		st = &edgeStats{}
		c.edges[key] = st
	}

	st.requests++
	if edge.Failed {
		st.failed++
	}

	return true
}

// flush builds a cumulative snapshot of every edge and pushes it downstream.
func (c *connectorImp) flush(ctx context.Context) error {
	m := c.buildMetrics(pcommon.NewTimestampFromTime(time.Now()))
	if m.DataPointCount() == 0 {
		return nil
	}
	return c.metricsConsumer.ConsumeMetrics(ctx, m)
}

// buildMetrics renders the current edge store into the two service-graph
// counters Grafana queries: request_total and request_failed_total.
func (c *connectorImp) buildMetrics(now pcommon.Timestamp) pmetric.Metrics {
	c.mu.Lock()
	defer c.mu.Unlock()

	m := pmetric.NewMetrics()
	sm := m.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	sm.Scope().SetName(scopeName)

	requests := sm.Metrics().AppendEmpty()
	requests.SetName("traces_service_graph_request_total")
	reqSum := requests.SetEmptySum()
	reqSum.SetIsMonotonic(true)
	reqSum.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)

	failed := sm.Metrics().AppendEmpty()
	failed.SetName("traces_service_graph_request_failed_total")
	failSum := failed.SetEmptySum()
	failSum.SetIsMonotonic(true)
	failSum.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)

	for key, st := range c.edges {
		reqDP := reqSum.DataPoints().AppendEmpty()
		reqDP.SetStartTimestamp(c.startTime)
		reqDP.SetTimestamp(now)
		reqDP.SetIntValue(int64(st.requests))
		setEdgeAttrs(reqDP.Attributes(), key)

		failDP := failSum.DataPoints().AppendEmpty()
		failDP.SetStartTimestamp(c.startTime)
		failDP.SetTimestamp(now)
		failDP.SetIntValue(int64(st.failed))
		setEdgeAttrs(failDP.Attributes(), key)
	}

	return m
}

// setEdgeAttrs stamps the client/server labels the service graph joins on.
// connection_type mirrors the stock connector's messaging edges.
func setEdgeAttrs(attrs pcommon.Map, key edgeKey) {
	attrs.PutStr("client", key.source)
	attrs.PutStr("server", key.target)
	attrs.PutStr("connection_type", "messaging_system")
}

func buildReceiverEdge(span ptrace.Span, serviceName string) (edgeData, bool) {
	attrs, ok := findMessagingAttributes(span.Attributes())
	if !ok {
		return edgeData{}, false
	}
	if attrs.Operation != conventions.MessagingOperationTypeReceive.Value.AsString() {
		return edgeData{}, false
	}

	return edgeData{
		Source:     fmt.Sprintf("%s/%s", attrs.System, attrs.Destination),
		Target:     serviceName,
		Failed:     span.Status().Code() == ptrace.StatusCodeError,
		LatencySec: spanDuration(span),
	}, true
}

func buildSenderEdge(span ptrace.Span, serviceName string) (edgeData, bool) {
	attrs, ok := findMessagingAttributes(span.Attributes())
	if !ok {
		return edgeData{}, false
	}
	if attrs.Operation != conventions.MessagingOperationTypeSend.Value.AsString() {
		return edgeData{}, false
	}

	return edgeData{
		Source:     serviceName,
		Target:     fmt.Sprintf("%s/%s", attrs.System, attrs.Destination),
		Failed:     span.Status().Code() == ptrace.StatusCodeError,
		LatencySec: spanDuration(span),
	}, true
}

func spanDuration(span ptrace.Span) float64 {
	return float64(span.EndTimestamp()-span.StartTimestamp()) / float64(time.Second.Nanoseconds())
}

func findServiceName(attributes pcommon.Map) (string, bool) {
	if val, ok := attributes.Get(string(conventions.ServiceNameKey)); ok {
		return val.AsString(), ok
	}
	return "", false
}

type msgAttrs struct {
	System, Destination, Operation string
}

func findMessagingAttributes(attributes pcommon.Map) (msgAttrs, bool) {
	result := msgAttrs{}

	if sys, ok := attributes.Get(string(conventions.MessagingSystemKey)); ok {
		result.System = sys.AsString()
	} else {
		return result, false
	}

	if dest, ok := attributes.Get(string(conventions.MessagingDestinationNameKey)); ok {
		result.Destination = dest.AsString()
	} else {
		return result, false
	}

	if op, ok := attributes.Get(string(conventions.MessagingOperationTypeKey)); ok {
		result.Operation = op.AsString()
	} else {
		return result, false
	}

	return result, true
}
