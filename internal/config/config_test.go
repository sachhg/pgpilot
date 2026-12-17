package config_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/config"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pgpilot.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoad_Valid(t *testing.T) {
	path := writeConfig(t, `{
		"listen": "127.0.0.1:6432",
		"primary": "127.0.0.1:55432",
		"users": [{"name": "pgpilot", "password": "pw"}],
		"pool": {"max_size": 8, "max_waiters": 50, "acquire_timeout": "3s", "idle_timeout": "2m"}
	}`)
	c, err := config.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Listen != "127.0.0.1:6432" || c.Primary != "127.0.0.1:55432" {
		t.Errorf("addresses = %q / %q", c.Listen, c.Primary)
	}
	if c.Pool.MaxSize != 8 || c.Pool.MaxWaiters != 50 {
		t.Errorf("pool sizes = %+v", c.Pool)
	}
	if c.Pool.AcquireTimeout.Std() != 3*time.Second || c.Pool.IdleTimeout.Std() != 2*time.Minute {
		t.Errorf("durations = %v / %v", c.Pool.AcquireTimeout.Std(), c.Pool.IdleTimeout.Std())
	}
	if u, ok := c.User("pgpilot"); !ok || u.Password != "pw" {
		t.Errorf("User lookup = %+v, %v", u, ok)
	}
	if _, ok := c.User("nobody"); ok {
		t.Error("unexpected user found")
	}
}

func TestLoad_AppliesDefaults(t *testing.T) {
	path := writeConfig(t, `{
		"listen": "127.0.0.1:6432",
		"primary": "127.0.0.1:55432",
		"users": [{"name": "u", "password": "p"}]
	}`)
	c, err := config.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Pool.MaxSize != 10 {
		t.Errorf("default MaxSize = %d, want 10", c.Pool.MaxSize)
	}
	if c.Pool.AcquireTimeout.Std() != 5*time.Second {
		t.Errorf("default AcquireTimeout = %v, want 5s", c.Pool.AcquireTimeout.Std())
	}
	if c.Pool.IdleTimeout.Std() != 5*time.Minute {
		t.Errorf("default IdleTimeout = %v, want 5m", c.Pool.IdleTimeout.Std())
	}
	if c.Pool.Mode != config.ModeSession {
		t.Errorf("default Mode = %q, want %q", c.Pool.Mode, config.ModeSession)
	}
}

func TestLoad_TransactionMode(t *testing.T) {
	path := writeConfig(t, `{
		"listen": "127.0.0.1:6432",
		"primary": "127.0.0.1:55432",
		"users": [{"name": "u", "password": "p"}],
		"pool": {"mode": "transaction"}
	}`)
	c, err := config.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Pool.Mode != config.ModeTransaction {
		t.Errorf("Mode = %q, want %q", c.Pool.Mode, config.ModeTransaction)
	}
}

func TestLoad_MaxPreparedStatements(t *testing.T) {
	for _, tc := range []struct {
		pool string
		want int
	}{
		{`{}`, config.DefaultMaxPreparedStatements},
		{`{"max_prepared_statements": 0}`, 0},
		{`{"max_prepared_statements": 50}`, 50},
	} {
		path := writeConfig(t, `{"listen": "x", "primary": "y", "users": [{"name": "u", "password": "p"}], "pool": `+tc.pool+`}`)
		c, err := config.Load(path)
		if err != nil {
			t.Fatalf("Load(%s): %v", tc.pool, err)
		}
		if got := c.Pool.PreparedStatementLimit(); got != tc.want {
			t.Errorf("pool %s: limit = %d, want %d", tc.pool, got, tc.want)
		}
	}
}

func TestLoad_ReplicasAndHealth(t *testing.T) {
	path := writeConfig(t, `{
		"listen": "127.0.0.1:6432",
		"primary": "127.0.0.1:55432",
		"replicas": ["127.0.0.1:55433", "127.0.0.1:55434"],
		"users": [{"name": "u", "password": "p"}],
		"health": {"interval": "2s", "failure_threshold": 5}
	}`)
	c, err := config.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(c.Replicas) != 2 {
		t.Errorf("replicas = %v, want 2", c.Replicas)
	}
	if c.Health.Interval.Std() != 2*time.Second {
		t.Errorf("health interval = %v, want 2s", c.Health.Interval.Std())
	}
	if c.Health.FailureThreshold != 5 {
		t.Errorf("failure threshold = %d, want 5", c.Health.FailureThreshold)
	}
	// Health defaults are applied when omitted.
	if c.Health.BaseBackoff.Std() != time.Second || c.Health.MaxBackoff.Std() != 30*time.Second {
		t.Errorf("backoff defaults = %v / %v", c.Health.BaseBackoff.Std(), c.Health.MaxBackoff.Std())
	}
}

func TestLoad_Fencing(t *testing.T) {
	path := writeConfig(t, `{
		"listen": "x", "primary": "y",
		"users": [{"name": "u", "password": "p"}],
		"fencing": {"mode": "bounded", "bounded_ms": 250}
	}`)
	c, err := config.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Fencing.Mode != config.FenceBounded || c.Fencing.BoundedMs != 250 {
		t.Errorf("fencing = %+v", c.Fencing)
	}

	def := writeConfig(t, `{"listen":"x","primary":"y","users":[{"name":"u","password":"p"}]}`)
	dc, _ := config.Load(def)
	if dc.Fencing.Mode != config.FenceStrict {
		t.Errorf("default fencing mode = %q, want strict", dc.Fencing.Mode)
	}

	bad := writeConfig(t, `{"listen":"x","primary":"y","users":[{"name":"u","password":"p"}],"fencing":{"mode":"nope"}}`)
	if _, err := config.Load(bad); err == nil {
		t.Error("expected an error for an invalid fencing mode")
	}
}

func TestLoad_Observability(t *testing.T) {
	path := writeConfig(t, `{
		"listen": "x", "primary": "y",
		"users": [{"name": "u", "password": "p"}],
		"observability": {"metrics_addr": "127.0.0.1:9090", "pprof": true}
	}`)
	c, err := config.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Observability.MetricsAddr != "127.0.0.1:9090" || !c.Observability.Pprof {
		t.Errorf("observability = %+v", c.Observability)
	}

	// Omitted: the endpoint is disabled and pprof is off.
	def := writeConfig(t, `{"listen":"x","primary":"y","users":[{"name":"u","password":"p"}]}`)
	dc, err := config.Load(def)
	if err != nil {
		t.Fatalf("Load default: %v", err)
	}
	if dc.Observability.MetricsAddr != "" || dc.Observability.Pprof {
		t.Errorf("default observability = %+v, want disabled", dc.Observability)
	}
}

func TestLoad_Routing(t *testing.T) {
	path := writeConfig(t, `{
		"listen": "x", "primary": "y",
		"users": [{"name": "u", "password": "p"}],
		"routing": {"policy": "scored"}
	}`)
	c, err := config.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Routing.Policy != "scored" {
		t.Errorf("routing policy = %q, want scored", c.Routing.Policy)
	}

	def := writeConfig(t, `{"listen":"x","primary":"y","users":[{"name":"u","password":"p"}]}`)
	dc, err := config.Load(def)
	if err != nil {
		t.Fatalf("Load default: %v", err)
	}
	if dc.Routing.Policy != "least-in-flight" {
		t.Errorf("default routing policy = %q, want least-in-flight", dc.Routing.Policy)
	}

	bad := writeConfig(t, `{"listen":"x","primary":"y","users":[{"name":"u","password":"p"}],"routing":{"policy":"nope"}}`)
	if _, err := config.Load(bad); err == nil {
		t.Error("expected an error for an invalid routing policy")
	}
}

func TestLoad_HealthDefaults(t *testing.T) {
	path := writeConfig(t, `{"listen":"x","primary":"y","users":[{"name":"u","password":"p"}]}`)
	c, err := config.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.Health.Interval.Std() != time.Second || c.Health.FailureThreshold != 3 {
		t.Errorf("health defaults = %+v", c.Health)
	}
}

func TestLoad_Errors(t *testing.T) {
	cases := map[string]string{
		"missing listen":  `{"primary":"x","users":[{"name":"u","password":"p"}]}`,
		"missing primary": `{"listen":"x","users":[{"name":"u","password":"p"}]}`,
		"no users":        `{"listen":"x","primary":"y","users":[]}`,
		"duplicate user":  `{"listen":"x","primary":"y","users":[{"name":"u","password":"a"},{"name":"u","password":"b"}]}`,
		"bad duration":    `{"listen":"x","primary":"y","users":[{"name":"u","password":"p"}],"pool":{"acquire_timeout":"nope"}}`,
		"bad pool mode":   `{"listen":"x","primary":"y","users":[{"name":"u","password":"p"}],"pool":{"mode":"bogus"}}`,
		"negative cap":    `{"listen":"x","primary":"y","users":[{"name":"u","password":"p"}],"pool":{"max_prepared_statements":-1}}`,
		"unknown field":   `{"listen":"x","primary":"y","users":[{"name":"u","password":"p"}],"bogus":1}`,
		"bad json":        `{`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			path := writeConfig(t, body)
			if _, err := config.Load(path); err == nil {
				t.Errorf("Load(%s) succeeded, want an error", name)
			}
		})
	}
}

func TestLoad_MissingFile(t *testing.T) {
	if _, err := config.Load(filepath.Join(t.TempDir(), "nope.json")); err == nil {
		t.Error("Load of a missing file should fail")
	}
}
