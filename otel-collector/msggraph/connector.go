package msggraph

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	conventions "go.opentelemetry.io/otel/semconv/v1.40.0"

	"go.uber.org/zap"
)

// scopeName is the instrumentation scope stamped on the metrics we emit.
const scopeName = "otelcol/msggraph"

// connectionType mirrors the stock connector's messaging edges.
const connectionType = "messaging_system"

// Metric names queried by Grafana's service graph.
const (
	requestMetricName = "traces_service_graph_request_total"
	failedMetricName  = "traces_service_graph_request_failed_total"
	latencyMetricName = "traces_service_graph_request_server_seconds"
)

type connectorImp struct {
	config          Config
	metricsConsumer consumer.Metrics
	logger          *zap.Logger

	flushInterval time.Duration

	// The metric SDK owns aggregation: instruments hold the running series,
	// the ManualReader snapshots them, temporality/start-timestamps and
	// histogram bucketing are all handled for us.
	meterProvider *sdkmetric.MeterProvider
	reader        sdkmetric.Reader

	requestCount  metric.Int64Counter
	failedCount   metric.Int64Counter
	serverLatency metric.Float64Histogram

	ticker *time.Ticker
	done   chan struct{}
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

// Shutdown stops the flush loop, emits a final snapshot, and tears down the
// meter provider.
func (c *connectorImp) Shutdown(ctx context.Context) error {
	if c.ticker != nil {
		c.ticker.Stop()
	}
	if c.done != nil {
		close(c.done)
	}
	if err := c.flush(ctx); err != nil {
		return err
	}
	return c.meterProvider.Shutdown(ctx)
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

	// A ManualReader lets flush() pull a cumulative snapshot on demand; the
	// View makes the histogram's bucket boundaries configurable declaratively.
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(reader),
		sdkmetric.WithView(sdkmetric.NewView(
			sdkmetric.Instrument{Name: latencyMetricName},
			sdkmetric.Stream{Aggregation: sdkmetric.AggregationExplicitBucketHistogram{
				Boundaries: cfg.latencyBuckets(),
			}},
		)),
	)
	meter := mp.Meter(scopeName)

	requestCount, err := meter.Int64Counter(
		requestMetricName,
		metric.WithDescription("Total messaging-graph requests observed per edge."),
	)
	if err != nil {
		return nil, fmt.Errorf("creating request counter: %w", err)
	}
	failedCount, err := meter.Int64Counter(
		failedMetricName,
		metric.WithDescription("Failed messaging-graph requests observed per edge."),
	)
	if err != nil {
		return nil, fmt.Errorf("creating failed counter: %w", err)
	}
	serverLatency, err := meter.Float64Histogram(
		latencyMetricName,
		metric.WithUnit("s"),
		metric.WithDescription("Observed edge latency in seconds."),
	)
	if err != nil {
		return nil, fmt.Errorf("creating latency histogram: %w", err)
	}

	return &connectorImp{
		config:          *cfg,
		logger:          logger,
		metricsConsumer: nextConsumer,
		flushInterval:   cfg.flushInterval(),
		meterProvider:   mp,
		reader:          reader,
		requestCount:    requestCount,
		failedCount:     failedCount,
		serverLatency:   serverLatency,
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
					c.recordEdge(ctx, edge)
				case ptrace.SpanKindProducer:
					edge, ok := buildSenderEdge(span, serviceName)
					if !ok {
						continue
					}
					c.recordEdge(ctx, edge)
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

// recordEdge folds one observed edge into the SDK instruments. The instruments
// are safe for concurrent callers, so no locking is needed here.
func (c *connectorImp) recordEdge(ctx context.Context, edge edgeData) {
	attrs := metric.WithAttributeSet(attribute.NewSet(
		attribute.String("client", edge.Source),
		attribute.String("server", edge.Target),
		attribute.String("connection_type", connectionType),
	))

	c.requestCount.Add(ctx, 1, attrs)
	if edge.Failed {
		c.failedCount.Add(ctx, 1, attrs)
	}
	c.serverLatency.Record(ctx, edge.LatencySec, attrs)
}

// flush pulls a cumulative snapshot from the SDK reader and pushes it
// downstream in the collector's pdata representation.
func (c *connectorImp) flush(ctx context.Context) error {
	var rm metricdata.ResourceMetrics
	if err := c.reader.Collect(ctx, &rm); err != nil {
		return fmt.Errorf("collecting metrics: %w", err)
	}

	m := metricsFromSDK(rm)
	if m.DataPointCount() == 0 {
		return nil
	}
	return c.metricsConsumer.ConsumeMetrics(ctx, m)
}

// metricsFromSDK bridges the metric SDK's data model (metricdata) into the
// collector's pdata model (pmetric). It handles the only shapes this connector
// emits: monotonic int64 sums and float64 histograms.
func metricsFromSDK(rm metricdata.ResourceMetrics) pmetric.Metrics {
	m := pmetric.NewMetrics()

	for _, sm := range rm.ScopeMetrics {
		destSM := m.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
		destSM.Scope().SetName(sm.Scope.Name)
		if sm.Scope.Version != "" {
			destSM.Scope().SetVersion(sm.Scope.Version)
		}

		for _, md := range sm.Metrics {
			switch data := md.Data.(type) {
			case metricdata.Sum[int64]:
				dst := destSM.Metrics().AppendEmpty()
				setMetricMeta(dst, md)
				sum := dst.SetEmptySum()
				sum.SetIsMonotonic(data.IsMonotonic)
				sum.SetAggregationTemporality(toTemporality(data.Temporality))
				for _, dp := range data.DataPoints {
					d := sum.DataPoints().AppendEmpty()
					d.SetStartTimestamp(pcommon.NewTimestampFromTime(dp.StartTime))
					d.SetTimestamp(pcommon.NewTimestampFromTime(dp.Time))
					d.SetIntValue(dp.Value)
					putAttrs(d.Attributes(), dp.Attributes)
				}

			case metricdata.Histogram[float64]:
				dst := destSM.Metrics().AppendEmpty()
				setMetricMeta(dst, md)
				h := dst.SetEmptyHistogram()
				h.SetAggregationTemporality(toTemporality(data.Temporality))
				for _, dp := range data.DataPoints {
					d := h.DataPoints().AppendEmpty()
					d.SetStartTimestamp(pcommon.NewTimestampFromTime(dp.StartTime))
					d.SetTimestamp(pcommon.NewTimestampFromTime(dp.Time))
					d.SetCount(dp.Count)
					d.SetSum(dp.Sum)
					d.ExplicitBounds().FromRaw(dp.Bounds)
					d.BucketCounts().FromRaw(dp.BucketCounts)
					if v, ok := dp.Min.Value(); ok {
						d.SetMin(v)
					}
					if v, ok := dp.Max.Value(); ok {
						d.SetMax(v)
					}
					putAttrs(d.Attributes(), dp.Attributes)
				}
			}
		}
	}

	return m
}

func setMetricMeta(dst pmetric.Metric, md metricdata.Metrics) {
	dst.SetName(md.Name)
	dst.SetDescription(md.Description)
	dst.SetUnit(md.Unit)
}

func toTemporality(t metricdata.Temporality) pmetric.AggregationTemporality {
	switch t {
	case metricdata.DeltaTemporality:
		return pmetric.AggregationTemporalityDelta
	case metricdata.CumulativeTemporality:
		return pmetric.AggregationTemporalityCumulative
	default:
		return pmetric.AggregationTemporalityUnspecified
	}
}

func putAttrs(dst pcommon.Map, set attribute.Set) {
	for it := set.Iter(); it.Next(); {
		kv := it.Attribute()
		k := string(kv.Key)
		switch kv.Value.Type() {
		case attribute.STRING:
			dst.PutStr(k, kv.Value.AsString())
		case attribute.BOOL:
			dst.PutBool(k, kv.Value.AsBool())
		case attribute.INT64:
			dst.PutInt(k, kv.Value.AsInt64())
		case attribute.FLOAT64:
			dst.PutDouble(k, kv.Value.AsFloat64())
		default:
			dst.PutStr(k, kv.Value.Emit())
		}
	}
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
