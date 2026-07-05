package msggraph

import "go.opentelemetry.io/collector/component"

type Config struct {
}

func (c *Config) Validate() error {
	return nil
}

func createDefaultConfig() component.Config {
	return &Config{}
}
