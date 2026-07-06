package msggraph

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/vibeus/opentelemetry-collector/confmap/xconfmap"
)

func TestConfigValidation(t *testing.T) {
	t.Run("valid config", func(t *testing.T) {
		cfg := &Config{}
		assert.NoError(t, xconfmap.Validate(cfg))
	})
}
