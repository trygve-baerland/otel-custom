package msggraph

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

func TestConsumeTraces(t *testing.T) {
	// create a test consumer that captures metrics
	metricsConsumer := &consumertest.MetricsSink{}

	cfg := &Config{}

	connector, err := newConnector(zap.NewNop(), cfg, metricsConsumer)
	require.NoError(t, err)

	t.Run("span with kind client does not generate metrics", func(t *testing.T) {
		metricsConsumer.Reset()

		traces := ptrace.NewTraces()
		resourceSpan := traces.ResourceSpans().AppendEmpty()
		resourceSpan.Resource().Attributes().PutStr("service.name", "test-client-span")
		scopeSpan := resourceSpan.ScopeSpans().AppendEmpty()
		span := scopeSpan.Spans().AppendEmpty()
		span.SetKind(ptrace.SpanKindClient)

		err := connector.ConsumeTraces(t.Context(), traces)
		require.NoError(t, err)

		assert.Len(t, metricsConsumer.AllMetrics(), 0)
	})
}
