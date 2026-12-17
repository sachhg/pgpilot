// Package config loads pgpilot's JSON configuration: the listen address, the
// backend to route to, the users pgpilot authenticates (used both to verify
// clients and to authenticate its own pooled backend connections), and pool
// sizing. Hot-reload arrives in Phase 6.
package config

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/sachhg/pgpilot/internal/router"
	"github.com/sachhg/pgpilot/internal/tlsconf"
)

// Config is the top-level pgpilot configuration.
type Config struct {
	Listen        string        `json:"listen"`
	Primary       string        `json:"primary"`
	Replicas      []string      `json:"replicas"`
	Users         []User        `json:"users"`
	Pool          Pool          `json:"pool"`
	Health        Health        `json:"health"`
	Fencing       Fencing       `json:"fencing"`
	Routing       Routing       `json:"routing"`
	Observability Observability `json:"observability"`
	TLS           TLS           `json:"tls"`
	// BackendTLS configures TLS from pgpilot to the primary and every
	// replica.
	BackendTLS BackendTLS `json:"backend_tls"`
	// BackendAuth configures how pgpilot authenticates to its backends.
	BackendAuth BackendAuth `json:"backend_auth"`
	// AuthenticationTimeout bounds how long a client has to get through
	// startup: the TLS handshake, the StartupMessage and SCRAM. Like
	// Postgres's authentication_timeout it defaults to 60s.
	AuthenticationTimeout Duration `json:"authentication_timeout"`
}

// TLS-mode values.
const (
	// TLSDisable answers every SSLRequest with N, so clients stay in cleartext.
	TLSDisable = "disable"
	// TLSAllow runs TLS for clients that ask for it and lets the rest connect
	// in cleartext.
	TLSAllow = "allow"
	// TLSRequire runs TLS for clients that ask for it and turns away cleartext
	// StartupMessages with SQLSTATE 28000 before authentication.
	TLSRequire = "require"
)

// TLS configures TLS between clients and pgpilot.
type TLS struct {
	// Mode is "disable", "allow" or "require". Left empty, it's "require"
	// when ClientCAFile is set, "allow" when any other TLS setting is, and
	// "disable" when none is.
	Mode string `json:"mode"`
	// CertFile and KeyFile are the PEM certificate chain and private key
	// pgpilot presents to clients.
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
	// ClientCAFile, when set, turns on mutual TLS: every client has to present
	// a certificate signed by one of these CAs. It only works with "require",
	// since "allow" would let cleartext clients skip the check.
	ClientCAFile string `json:"client_ca_file"`
	// MinVersion is the oldest TLS version accepted, "1.2" (default) or "1.3".
	MinVersion string `json:"min_version"`

	// server is the tls.Config built from the files while validating, so a
	// reload puts in service exactly what it checked.
	server *tls.Config
}

// ServerConfig returns the server TLS config built when the config was
// loaded, or nil when TLS is off (or the Config didn't come from Load).
func (t TLS) ServerConfig() *tls.Config { return t.server }

// Settings returns the file paths and version in the form tlsconf loads.
func (t TLS) Settings() tlsconf.ServerSettings {
	return tlsconf.ServerSettings{
		CertFile:     t.CertFile,
		KeyFile:      t.KeyFile,
		ClientCAFile: t.ClientCAFile,
		MinVersion:   t.MinVersion,
	}
}

// BackendAuth configures how pgpilot authenticates to its backends.
type BackendAuth struct {
	// AllowTrust lets a backend accept pgpilot without asking for a password
	// (trust in pg_hba.conf). Off by default: a backend has to prove it knows
	// the password with SCRAM, because otherwise anything in the path could
	// answer AuthenticationOk and pose as the database.
	AllowTrust bool `json:"allow_trust"`
}

// BackendTLS configures TLS from pgpilot to its backends. One section covers
// the primary and every replica.
type BackendTLS struct {
	// Mode works like libpq's sslmode: "disable", "prefer" (the default),
	// "require", "verify-ca" or "verify-full". Only the verify modes stop a
	// man in the middle.
	Mode string `json:"mode"`
	// RootCertFile is a PEM bundle of the CAs backend certs must chain to.
	// verify-ca requires it; verify-full uses the system pool when it's empty.
	RootCertFile string `json:"root_cert_file"`
	// CertFile and KeyFile are a client cert and key pgpilot presents to the
	// backend, for pg_hba cert auth or clientcert=verify-*. Optional.
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
	// MinVersion is "1.2" (default) or "1.3".
	MinVersion string `json:"min_version"`
	// ServerName overrides the SNI name and the name verify-full checks the
	// cert against. Empty means the host part of each backend address. Handy
	// when the backends are dialed by IP.
	ServerName string `json:"server_name"`

	// client is built from the files while validating, so a reload puts in
	// service exactly what it checked.
	client *tlsconf.ClientConfig
}

// ClientConfig returns the backend TLS settings built when the config was
// loaded, or nil if the Config didn't come from Load.
func (b BackendTLS) ClientConfig() *tlsconf.ClientConfig { return b.client }

// Settings returns the settings in the form tlsconf loads.
func (b BackendTLS) Settings() tlsconf.ClientSettings {
	return tlsconf.ClientSettings{
		Mode:         b.Mode,
		RootCertFile: b.RootCertFile,
		CertFile:     b.CertFile,
		KeyFile:      b.KeyFile,
		MinVersion:   b.MinVersion,
		ServerName:   b.ServerName,
	}
}

// validate loads the backend TLS files and checks the mode can work, the
// same way TLS.validate does for the client side.
func (b *BackendTLS) validate(backends []string) error {
	client, err := tlsconf.BuildClientConfig(b.Settings())
	if err != nil {
		return fmt.Errorf("config: backend_tls: %w", err)
	}
	if b.Mode == tlsconf.ModeVerifyFull && b.ServerName == "" {
		// verify-full checks the cert against the host in each address, so
		// every address needs one.
		for _, addr := range backends {
			host, _, err := net.SplitHostPort(addr)
			if err != nil || host == "" {
				return fmt.Errorf("config: backend_tls.mode %q needs a host name to check the cert against, and backend address %q has none; fix the address or set backend_tls.server_name", b.Mode, addr)
			}
		}
	}
	b.client = client
	return nil
}

// Observability configures the metrics and profiling HTTP endpoint.
type Observability struct {
	// MetricsAddr is the listen address for the Prometheus /metrics endpoint
	// (e.g. "127.0.0.1:9090"). Empty disables the endpoint entirely.
	MetricsAddr string `json:"metrics_addr"`
	// Pprof also serves net/http/pprof handlers on the metrics endpoint. It has
	// no effect unless MetricsAddr is set.
	Pprof bool `json:"pprof"`
}

// Routing configures how reads are balanced across the replicas eligible to
// serve them (those healthy and fresh enough under the fencing rules).
type Routing struct {
	// Policy is "round-robin" (even rotation), "least-in-flight" (fewest
	// outstanding reads wins), or "scored" (rank by estimated completion time,
	// learning per-query-shape latency). "scored" costs one pg_query fingerprint
	// per read, so "least-in-flight" is the default.
	Policy string `json:"policy"`
}

// Fencing-mode values.
const (
	FenceStrict  = "strict"
	FenceBounded = "bounded"
	FenceRelaxed = "relaxed"
)

// Fencing configures LSN fencing, which decides when a read may be served by a
// replica.
type Fencing struct {
	// Mode is "strict" (a replica may serve a read only once it has replayed the
	// session's write fence), "bounded" (a replica within BoundedMs of staleness
	// may serve the read), or "relaxed" (any healthy replica may).
	Mode string `json:"mode"`
	// BoundedMs is the staleness bound, in milliseconds, for bounded mode.
	BoundedMs int `json:"bounded_ms"`
}

// Health configures the background poller that tracks each backend's recovery
// state and replication lag and trips a circuit breaker on failure.
type Health struct {
	// Interval is how often a healthy backend is polled.
	Interval Duration `json:"interval"`
	// FailureThreshold is the number of consecutive poll failures after which a
	// backend is marked unhealthy (the breaker trips).
	FailureThreshold int `json:"failure_threshold"`
	// BaseBackoff and MaxBackoff bound the exponential backoff between poll
	// attempts while a backend is failing.
	BaseBackoff Duration `json:"base_backoff"`
	MaxBackoff  Duration `json:"max_backoff"`
}

// User is a role pgpilot authenticates. The password is used both to verify a
// connecting client (SCRAM server side) and to open pooled backend connections
// (SCRAM client side).
type User struct {
	Name     string `json:"name"`
	Password string `json:"password"`
}

// Pool-mode values.
const (
	ModeSession     = "session"
	ModeTransaction = "transaction"
)

// Pool holds connection-pool sizing and the pooling mode, shared by every
// (user, database) pool.
type Pool struct {
	// Mode is "session" (a client holds a backend for its whole session) or
	// "transaction" (a backend is returned to the pool between transactions).
	Mode           string   `json:"mode"`
	MaxSize        int      `json:"max_size"`
	MaxWaiters     int      `json:"max_waiters"`
	AcquireTimeout Duration `json:"acquire_timeout"`
	IdleTimeout    Duration `json:"idle_timeout"`
	// MaxPreparedStatements caps how many named prepared statements pgpilot
	// keeps prepared on each backend connection when it routes them. Unset
	// means DefaultMaxPreparedStatements. 0 turns named-statement routing off:
	// a session that names a statement pins to the primary instead.
	MaxPreparedStatements *int `json:"max_prepared_statements"`
}

// DefaultMaxPreparedStatements is the per-connection prepared statement cap
// when the config doesn't set one. It's pgbouncer's default too.
const DefaultMaxPreparedStatements = 200

// PreparedStatementLimit returns the per-connection prepared statement cap,
// applying the default when it's unset.
func (p Pool) PreparedStatementLimit() int {
	if p.MaxPreparedStatements == nil {
		return DefaultMaxPreparedStatements
	}
	return *p.MaxPreparedStatements
}

// Duration is a time.Duration that marshals to and from a Go duration string
// (e.g. "5s", "5m") in JSON.
type Duration time.Duration

// Std returns the value as a time.Duration.
func (d Duration) Std() time.Duration { return time.Duration(d) }

// UnmarshalJSON parses a duration from a JSON string.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("config: duration must be a string: %w", err)
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("config: invalid duration %q: %w", s, err)
	}
	*d = Duration(parsed)
	return nil
}

// MarshalJSON renders the duration as a Go duration string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// Load reads and validates the config file at path, applying defaults.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}
	var c Config
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("config: parse %s: %w", path, err)
	}
	c.applyDefaults()
	if err := c.validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) applyDefaults() {
	if c.Pool.Mode == "" {
		c.Pool.Mode = ModeSession
	}
	if c.Pool.MaxSize == 0 {
		c.Pool.MaxSize = 10
	}
	if c.Pool.AcquireTimeout == 0 {
		c.Pool.AcquireTimeout = Duration(5 * time.Second)
	}
	if c.Pool.IdleTimeout == 0 {
		c.Pool.IdleTimeout = Duration(5 * time.Minute)
	}
	if c.Health.Interval == 0 {
		c.Health.Interval = Duration(time.Second)
	}
	if c.Health.FailureThreshold == 0 {
		c.Health.FailureThreshold = 3
	}
	if c.Health.BaseBackoff == 0 {
		c.Health.BaseBackoff = Duration(time.Second)
	}
	if c.Health.MaxBackoff == 0 {
		c.Health.MaxBackoff = Duration(30 * time.Second)
	}
	if c.Fencing.Mode == "" {
		c.Fencing.Mode = FenceStrict
	}
	if c.Fencing.BoundedMs == 0 {
		c.Fencing.BoundedMs = 100
	}
	if c.Routing.Policy == "" {
		c.Routing.Policy = router.PolicyLeastInFlight
	}
	if c.TLS.Mode == "" {
		switch {
		case c.TLS.ClientCAFile != "":
			c.TLS.Mode = TLSRequire
		case c.TLS.CertFile != "" || c.TLS.KeyFile != "" || c.TLS.MinVersion != "":
			c.TLS.Mode = TLSAllow
		default:
			c.TLS.Mode = TLSDisable
		}
	}
	if c.TLS.MinVersion == "" {
		c.TLS.MinVersion = tlsconf.Version12
	}
	if c.BackendTLS.Mode == "" {
		c.BackendTLS.Mode = tlsconf.ModePrefer
	}
	if c.BackendTLS.MinVersion == "" {
		c.BackendTLS.MinVersion = tlsconf.Version12
	}
	if c.AuthenticationTimeout == 0 {
		c.AuthenticationTimeout = Duration(60 * time.Second)
	}
}

func (c *Config) validate() error {
	if c.Listen == "" {
		return fmt.Errorf("config: listen is required")
	}
	if c.Primary == "" {
		return fmt.Errorf("config: primary is required")
	}
	if len(c.Users) == 0 {
		return fmt.Errorf("config: at least one user is required")
	}
	seen := make(map[string]struct{}, len(c.Users))
	for _, u := range c.Users {
		if u.Name == "" {
			return fmt.Errorf("config: a user is missing a name")
		}
		if _, dup := seen[u.Name]; dup {
			return fmt.Errorf("config: duplicate user %q", u.Name)
		}
		seen[u.Name] = struct{}{}
	}
	if c.Pool.MaxSize < 1 {
		return fmt.Errorf("config: pool.max_size must be >= 1")
	}
	if c.Pool.PreparedStatementLimit() < 0 {
		return fmt.Errorf("config: pool.max_prepared_statements must be >= 0")
	}
	if c.Pool.Mode != ModeSession && c.Pool.Mode != ModeTransaction {
		return fmt.Errorf("config: pool.mode must be %q or %q, got %q", ModeSession, ModeTransaction, c.Pool.Mode)
	}
	switch c.Fencing.Mode {
	case FenceStrict, FenceBounded, FenceRelaxed:
	default:
		return fmt.Errorf("config: fencing.mode must be %q, %q, or %q, got %q",
			FenceStrict, FenceBounded, FenceRelaxed, c.Fencing.Mode)
	}
	switch c.Routing.Policy {
	case router.PolicyRoundRobin, router.PolicyLeastInFlight, router.PolicyScored:
	default:
		return fmt.Errorf("config: routing.policy must be %q, %q, or %q, got %q",
			router.PolicyRoundRobin, router.PolicyLeastInFlight, router.PolicyScored, c.Routing.Policy)
	}
	if c.AuthenticationTimeout < 0 {
		return fmt.Errorf("config: authentication_timeout must be positive")
	}
	if err := c.TLS.validate(); err != nil {
		return err
	}
	return c.BackendTLS.validate(append([]string{c.Primary}, c.Replicas...))
}

// validate checks the mode and, when TLS is on, builds the server config from
// the files, so a missing file or a key that doesn't match the cert fails at
// startup (or fails a SIGHUP reload) instead of on the first client.
func (t *TLS) validate() error {
	if _, err := tlsconf.ParseVersion(t.MinVersion); err != nil {
		return fmt.Errorf("config: %w", err)
	}
	switch t.Mode {
	case TLSDisable:
		return nil
	case TLSAllow, TLSRequire:
	default:
		return fmt.Errorf("config: tls.mode must be %q, %q, or %q, got %q", TLSDisable, TLSAllow, TLSRequire, t.Mode)
	}
	if t.CertFile == "" || t.KeyFile == "" {
		return fmt.Errorf("config: TLS is on (tls.mode %q), so tls.cert_file and tls.key_file are both required", t.Mode)
	}
	if t.ClientCAFile != "" && t.Mode != TLSRequire {
		return fmt.Errorf("config: tls.client_ca_file needs tls.mode %q: with %q, cleartext clients would skip the client certificate check", TLSRequire, t.Mode)
	}
	server, err := tlsconf.BuildServerConfig(t.Settings())
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	t.server = server
	return nil
}

// User returns the named user's configuration and whether it exists.
func (c *Config) User(name string) (User, bool) {
	for _, u := range c.Users {
		if u.Name == name {
			return u, true
		}
	}
	return User{}, false
}
