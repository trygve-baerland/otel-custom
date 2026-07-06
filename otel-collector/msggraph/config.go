package msggraph

import (
	"time"

	"go.opentelemetry.io/collector/component"
)

const defaultFlushInterval = 15 * time.Second

type Config struct {
	// MetricsFlushInterval is how often the accumulated edge counters are
	// pushed downstream. Zero falls back to defaultFlushInterval.
	MetricsFlushInterval time.Duration `mapstructure:"metrics_flush_interval"`
}

func (c *Config) Validate() error {
	return nil
}

func (c *Config) flushInterval() time.Duration {
	if c.MetricsFlushInterval <= 0 {
		return defaultFlushInterval
	}
	return c.MetricsFlushInterval
}

func createDefaultConfig() component.Config {
	return &Config{}
}
