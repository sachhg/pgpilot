package config_test

import (
	"testing"

	"github.com/sachhg/pgpilot/internal/config"
)

func TestLoad_ExampleConfig(t *testing.T) {
	c, err := config.Load("../../pgpilot.example.json")
	if err != nil {
		t.Fatalf("pgpilot.example.json doesn't load: %v", err)
	}
	if c.TLS.Mode != config.TLSDisable {
		t.Errorf("example tls.mode = %q, want %q so it runs without certs", c.TLS.Mode, config.TLSDisable)
	}
}
