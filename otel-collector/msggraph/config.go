package msggraph

import (
	"time"

	"go.opentelemetry.io/collector/component"
)

const defaultFlushInterval = 15 * time.Second

// defaultLatencyBuckets mirrors the stock servicegraph connector's explicit
// bucket boundaries (seconds). Applied as a metric View so the histogram
// aggregation stays declarative rather than hand-rolled.
var defaultLatencyBuckets = []float64{
	0.002, 0.004, 0.006, 0.008, 0.01,
	0.05, 0.1, 0.2, 0.4, 0.8,
	1, 1.4, 2, 5, 10, 15,
}

type Config struct {
	// MetricsFlushInterval is how often the accumulated edge counters are
	// pushed downstream. Zero falls back to defaultFlushInterval.
	MetricsFlushInterval time.Duration `mapstructure:"metrics_flush_interval"`

	// LatencyHistogramBuckets sets the explicit bucket boundaries (seconds)
	// for the server-latency histogram. Empty falls back to
	// defaultLatencyBuckets.
	LatencyHistogramBuckets []float64 `mapstructure:"latency_histogram_buckets"`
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

func (c *Config) latencyBuckets() []float64 {
	if len(c.LatencyHistogramBuckets) == 0 {
		return defaultLatencyBuckets
	}
	return c.LatencyHistogramBuckets
}

func createDefaultConfig() component.Config {
	return &Config{}
}
