// Command pgpilot is a transparent, LSN-fencing PostgreSQL connection router.
//
// At this phase it is an authenticating connection pooler that also tracks the
// health and replication lag of the primary and its replicas. Read/write
// routing and fencing arrive in later phases. See the roadmap in README.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/metrics"
	"github.com/sachhg/pgpilot/internal/proxy"
	"github.com/sachhg/pgpilot/internal/registry"
	"github.com/sachhg/pgpilot/internal/router"
	"github.com/sachhg/pgpilot/internal/tlsconf"
)

// Build metadata, set at link time with
// -ldflags "-X main.version=... -X main.commit=...". A plain `go build` leaves
// version as "dev" and falls back to the VCS revision Go embeds, if any.
var (
	version = "dev"
	commit  = ""
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "pgpilot:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("pgpilot", flag.ContinueOnError)
	configPath := fs.String("config", "pgpilot.json", "path to the JSON config file")
	logLevel := fs.String("log-level", "info", "log level: debug, info, warn, or error")
	showVersion := fs.Bool("version", false, "print version and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if *showVersion {
		fmt.Println(versionString())
		return nil
	}

	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		return fmt.Errorf("invalid -log-level %q: %w", *logLevel, err)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	var clientTLS *tlsconf.Server
	if sc := cfg.TLS.ServerConfig(); sc != nil {
		clientTLS = tlsconf.NewServerFromConfig(sc)
	}
	m := metrics.New()
	bs := newBackends(cfg, m, logger)
	mgr, reg := bs.mgr, bs.reg
	defer mgr.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg.Start(ctx, backendsFrom(cfg))

	// Catch SIGHUP from here on so an early one doesn't kill the process. The
	// buffered channel holds it until the reloader starts below.
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)

	policy, err := router.New(cfg.Routing.Policy)
	if err != nil {
		return err
	}

	m.EnableStateCollector(stateSource{reg: reg, mgr: mgr})
	serveObservability(ctx, cfg.Observability, m, logger)

	pcfg := proxy.Config{
		ListenAddr: cfg.Listen,
		Users:      cfg,
		Manager:    mgr,
		Registry:   reg,
		Policy:     policy,
		Metrics:    m,
		Logger:     logger,
		// Cancels go through the same Dialer as everything else, so they
		// follow backend_tls.
		Dialer: bs.dialer,
	}
	if clientTLS != nil {
		pcfg.TLS = clientTLS.Config()
	}
	srv, err := proxy.New(pcfg)
	if err != nil {
		return err
	}
	rl := &reloader{
		path: *configPath, log: logger, backends: reg, tls: clientTLS, tlsMode: cfg.TLS.Mode,
		backendTLS: bs.tls, backendAuth: bs.dialer, proxy: srv,
	}
	go rl.run(ctx, hup)
	addr, err := srv.Listen()
	if err != nil {
		return err
	}
	logger.Info("pgpilot listening",
		"addr", addr.String(), "primary", cfg.Primary, "replicas", len(cfg.Replicas),
		"tls", cfg.TLS.Mode, "backend_tls", cfg.BackendTLS.Mode, "version", version)

	if err := srv.Serve(ctx); err != nil {
		return err
	}
	reg.Wait()
	logger.Info("pgpilot stopped")
	return nil
}

// backendSet is everything that opens connections to Postgres: the pool
// manager, the health poller and, through dialer, forwarded cancel requests.
// All of them go through one Dialer, so backend_tls covers pooled
// connections, fence queries (which run on them), health and lag polls and
// cancels alike, and a reload that swaps tls reaches all of them.
type backendSet struct {
	tls    *tlsconf.Client
	dialer *backend.Dialer
	mgr    *backend.Manager
	reg    *registry.Registry
}

// newBackends builds the backend dialer, pool manager and health registry
// from cfg. obs gets the per-backend connection metrics and may be nil.
func newBackends(cfg *config.Config, obs backend.Observer, logger *slog.Logger) *backendSet {
	tlsClient := tlsconf.NewClient(cfg.BackendTLS.ClientConfig())
	dialer := backend.NewDialer(backend.DialerConfig{TLS: tlsClient, Observer: obs, Logger: logger})
	dialer.SetAllowTrust(cfg.BackendAuth.AllowTrust)
	users := make(map[string]string, len(cfg.Users))
	for _, u := range cfg.Users {
		users[u.Name] = u.Password
	}
	mgr := backend.NewManager(cfg.Primary, users, dialer, backend.PoolConfig{
		MaxSize:        cfg.Pool.MaxSize,
		MaxWaiters:     cfg.Pool.MaxWaiters,
		AcquireTimeout: cfg.Pool.AcquireTimeout.Std(),
		IdleTimeout:    cfg.Pool.IdleTimeout.Std(),
	})
	// The health poller uses the first configured user to reach each backend.
	pollUser := cfg.Users[0]
	reg := registry.New(registry.Config{
		Interval:         cfg.Health.Interval.Std(),
		FailureThreshold: cfg.Health.FailureThreshold,
		BaseBackoff:      cfg.Health.BaseBackoff.Std(),
		MaxBackoff:       cfg.Health.MaxBackoff.Std(),
		Logger:           logger,
		Dialer: func(dctx context.Context, addr string) (registry.Conn, error) {
			conn, derr := dialer.Dial(dctx, addr, pollUser.Name, pollUser.Password, pollUser.Name)
			if derr != nil {
				return nil, derr
			}
			return conn, nil
		},
	})
	return &backendSet{tls: tlsClient, dialer: dialer, mgr: mgr, reg: reg}
}

// versionString reports the version, commit, and Go toolchain the binary was
// built with, e.g. "pgpilot 0.2.0 (commit 1a2b3c4, go1.23.4 linux/amd64)".
func versionString() string {
	v := version
	if v == "" {
		v = "dev"
	}
	return fmt.Sprintf("pgpilot %s (commit %s, %s %s/%s)",
		v, buildCommit(), runtime.Version(), runtime.GOOS, runtime.GOARCH)
}

// buildCommit returns the commit set via ldflags, or else the revision the Go
// toolchain stamped into the binary, or "unknown".
func buildCommit() string {
	if commit != "" {
		return commit
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" && s.Value != "" {
				if len(s.Value) > 12 {
					return s.Value[:12]
				}
				return s.Value
			}
		}
	}
	return "unknown"
}

// stateSource adapts the registry and connection manager to the metrics state
// collector, which reads them fresh on every scrape.
type stateSource struct {
	reg *registry.Registry
	mgr *backend.Manager
}

func (s stateSource) BackendStats() []metrics.BackendStat {
	snap := s.reg.Snapshot()
	out := make([]metrics.BackendStat, len(snap))
	for i, st := range snap {
		out[i] = metrics.BackendStat{
			Addr:       st.Addr,
			Role:       st.Role.String(),
			Healthy:    st.Healthy,
			LagBytes:   st.LagBytes,
			LagSeconds: st.LagSeconds,
		}
	}
	return out
}

func (s stateSource) PoolStats() []metrics.PoolStat {
	stats := s.mgr.StatsByAddr()
	out := make([]metrics.PoolStat, len(stats))
	for i, p := range stats {
		out[i] = metrics.PoolStat{Addr: p.Addr, Idle: p.Idle, InUse: p.InUse, Waiters: p.Waiters}
	}
	return out
}

// serveObservability starts the metrics (and optional pprof) HTTP endpoint when
// configured, shutting it down when ctx is cancelled. An empty address disables
// it entirely.
func serveObservability(ctx context.Context, o config.Observability, m *metrics.Metrics, log *slog.Logger) {
	if o.MetricsAddr == "" {
		return
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", m.Handler())
	if o.Pprof {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	srv := &http.Server{Addr: o.MetricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	// A fresh context on purpose: ctx is already cancelled by the time this
	// fires, so reusing it would abort the shutdown grace period immediately.
	go func() { //nolint:gosec // G118: intentional fresh deadline for graceful shutdown
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	log.Info("observability endpoint", "addr", o.MetricsAddr, "pprof", o.Pprof)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("observability server failed", "error", err)
		}
	}()
}

// backendsFrom builds the registry's backend list from the config: the primary
// plus each replica.
func backendsFrom(cfg *config.Config) []registry.Backend {
	backends := []registry.Backend{{Name: "primary", Addr: cfg.Primary}}
	for i, addr := range cfg.Replicas {
		backends = append(backends, registry.Backend{Name: fmt.Sprintf("replica%d", i+1), Addr: addr})
	}
	return backends
}

// reloader re-reads the config on SIGHUP. It swaps in the new replica set,
// reloads the client TLS certificate, key and client CA, and swaps in the new
// backend_tls settings, so replicas can come and go and certificates can
// rotate without a restart. Changing tls.mode still needs one; changing
// backend_tls.mode doesn't.
type reloader struct {
	path     string
	log      *slog.Logger
	backends interface{ Reconfigure([]registry.Backend) }
	// tls is nil when pgpilot started with TLS off.
	tls     *tlsconf.Server
	tlsMode string
	// backendTLS is what every backend dial reads its TLS settings from.
	// Nil skips it.
	backendTLS *tlsconf.Client
	// backendAuth takes the new backend_auth.allow_trust. Nil skips it.
	backendAuth interface{ SetAllowTrust(bool) }
	// proxy takes the new authentication_timeout. Nil skips it.
	proxy interface{ SetAuthTimeout(time.Duration) }
}

// run reloads on every signal from hup until ctx is done.
func (r *reloader) run(ctx context.Context, hup <-chan os.Signal) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-hup:
			r.reload()
		}
	}
}

// reload loads the config once. Load reads and checks everything, the TLS
// files included, before anything changes, and nothing after it can fail, so
// a reload is all or nothing. A config whose TLS mode differs from the one
// running is turned down whole: the mode can't change without a restart, and
// applying the rest would pair new TLS settings with the old mode (a client
// CA put in service while the proxy still lets cleartext clients in under
// allow, say). TLS goes first so the new cert is in service by the time the
// replica set moves, and the new backend_tls settings are in place before a
// new replica is dialed.
//
// backend_tls, mode included, applies to the next backend connection. When
// it changed, every connection dialed under the old settings is retired:
// idle pooled ones on their next acquire, ones a session holds when it hands
// them back (so a transaction or a pinned session finishes on the connection
// it started on), and the health poller's before its next poll.
func (r *reloader) reload() {
	cfg, err := config.Load(r.path)
	if err != nil {
		r.log.Warn("config reload failed", "error", err)
		return
	}
	if cfg.TLS.Mode != r.tlsMode {
		r.log.Error("config reload rejected: the TLS mode changed, so restart pgpilot to apply it; nothing was reloaded",
			"running", r.tlsMode, "config", cfg.TLS.Mode)
		return
	}
	if sc := cfg.TLS.ServerConfig(); r.tls != nil && sc != nil {
		r.tls.Swap(sc)
		r.log.Info("tls certificate reloaded", "cert_file", cfg.TLS.CertFile)
	}
	if cc := cfg.BackendTLS.ClientConfig(); r.backendTLS != nil && cc != nil {
		old := r.backendTLS.Current()
		if r.backendTLS.Swap(cc) {
			from := ""
			if old != nil {
				from = old.Mode()
			}
			r.log.Info("backend_tls changed; backend connections dialed under the old settings will be replaced as they come free",
				"from", from, "to", cc.Mode())
		}
	}
	if r.backendAuth != nil {
		r.backendAuth.SetAllowTrust(cfg.BackendAuth.AllowTrust)
	}
	if r.proxy != nil {
		r.proxy.SetAuthTimeout(cfg.AuthenticationTimeout.Std())
	}
	r.backends.Reconfigure(backendsFrom(cfg))
	r.log.Info("config reloaded", "replicas", len(cfg.Replicas), "backend_tls", cfg.BackendTLS.Mode,
		"authentication_timeout", cfg.AuthenticationTimeout.Std())
}
