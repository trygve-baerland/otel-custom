package msggraph

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

type connectorImp struct {
	config          Config
	metricsConsumer consumer.Metrics
	logger          *zap.Logger
	component.StartFunc
	component.ShutdownFunc
}

// Capabilities implements [connector.Traces].
func (c *connectorImp) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{
		MutatesData: false,
	}
}

// ConsumeTraces implements [connector.Traces].
func (c *connectorImp) ConsumeTraces(ctx context.Context, td ptrace.Traces) error {
	c.logger.Info("msggraph received some traces")
	return nil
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
	}, nil
}

var _ connector.Traces = new(connectorImp)
