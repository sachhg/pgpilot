// Package proxy is pgpilot's client-facing server. It accepts client
// connections, runs TLS with them when configured, authenticates each client
// with SCRAM-SHA-256, acquires a pooled backend connection for the client's
// (user, database), and relays protocol messages between them for the life of
// the session.
package proxy

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sachhg/pgpilot/internal/backend"
	"github.com/sachhg/pgpilot/internal/config"
	"github.com/sachhg/pgpilot/internal/metrics"
	"github.com/sachhg/pgpilot/internal/protocol"
	"github.com/sachhg/pgpilot/internal/registry"
	"github.com/sachhg/pgpilot/internal/router"
)

// Config configures a proxy Server.
type Config struct {
	// ListenAddr is the TCP address the proxy accepts client connections on.
	ListenAddr string
	// Users holds the credentials pgpilot verifies clients against, and the
	// primary/replica/fencing settings the router reads.
	Users *config.Config
	// Manager supplies pooled, authenticated backend connections.
	Manager *backend.Manager
	// Registry reports backend health and lag for read routing. Nil disables
	// routing (every session is served by the primary).
	Registry *registry.Registry
	// Policy selects which eligible replica serves each read. Nil resolves the
	// policy named in Users.Routing.Policy, defaulting to least-in-flight.
	Policy router.Policy
	// Metrics receives instrumentation. Nil creates a private, unexported
	// instance so the proxy still runs (its metrics are simply not served).
	Metrics *metrics.Metrics
	// Logger receives structured logs. Nil selects slog.Default.
	Logger *slog.Logger
	// TLS is the server config for client TLS, typically from
	// tlsconf.Server.Config so it picks up reloads. Users.TLS.Mode picks the
	// mode: "allow" or "require" need TLS set (New fails without it, rather
	// than quietly letting cleartext clients in), "disable" ignores it, and
	// an empty mode means "allow" when TLS is set and "disable" when it isn't.
	TLS *tls.Config
	// Dialer sends CancelRequests on to backends. Nil uses the Manager's,
	// which is the same one in pgpilot itself.
	Dialer *backend.Dialer
}

// Server is pgpilot's client-facing proxy. Construct it with New, then call
// Listen and Serve.
type Server struct {
	cfg     Config
	log     *slog.Logger
	policy  router.Policy
	metrics *metrics.Metrics
	tlsMode string
	cancels *canceler
	// authTimeout bounds startup, the TLS handshake and authentication, in
	// nanoseconds. Each new connection reads it, so a reload can change it.
	authTimeout atomic.Int64

	sessions atomic.Uint64
	wg       sync.WaitGroup

	mu       sync.Mutex
	listener net.Listener
}

// defaultAuthTimeout matches Postgres's authentication_timeout default. It
// applies when the config doesn't set one.
const defaultAuthTimeout = 60 * time.Second

// New builds a Server from cfg. It fails if the config asks for TLS but no TLS
// config was supplied.
func New(cfg Config) (*Server, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	m := cfg.Metrics
	if m == nil {
		m = metrics.New()
	}
	mode, err := resolveTLSMode(cfg)
	if err != nil {
		return nil, err
	}
	authTimeout := defaultAuthTimeout
	if cfg.Users != nil && cfg.Users.AuthenticationTimeout > 0 {
		authTimeout = cfg.Users.AuthenticationTimeout.Std()
	}
	dialer := cfg.Dialer
	if dialer == nil && cfg.Manager != nil {
		dialer = cfg.Manager.Dialer()
	}
	s := &Server{cfg: cfg, log: logger, policy: resolvePolicy(cfg), metrics: m, tlsMode: mode, cancels: newCanceler(dialer, m)}
	s.SetAuthTimeout(authTimeout)
	return s, nil
}

// SetAuthTimeout changes authentication_timeout for connections accepted from
// now on. Zero or less restores the 60s default.
func (s *Server) SetAuthTimeout(d time.Duration) {
	if d <= 0 {
		d = defaultAuthTimeout
	}
	s.authTimeout.Store(int64(d))
}

// resolveTLSMode works out the TLS mode from the injected TLS config and the
// mode in the config file.
func resolveTLSMode(cfg Config) (string, error) {
	mode := ""
	if cfg.Users != nil {
		mode = cfg.Users.TLS.Mode
	}
	switch mode {
	case "":
		if cfg.TLS == nil {
			return config.TLSDisable, nil
		}
		return config.TLSAllow, nil
	case config.TLSDisable:
		return config.TLSDisable, nil
	case config.TLSAllow, config.TLSRequire:
		if cfg.TLS == nil {
			return "", fmt.Errorf("proxy: tls.mode is %q but no TLS config was given", mode)
		}
		return mode, nil
	default:
		return "", fmt.Errorf("proxy: unknown tls.mode %q", mode)
	}
}

// resolvePolicy returns cfg.Policy, or constructs the policy named in the config
// (defaulting to least-in-flight) when the caller did not inject one. The single
// returned instance is shared across every session, since load-aware policies
// track in-flight work across the whole proxy.
func resolvePolicy(cfg Config) router.Policy {
	if cfg.Policy != nil {
		return cfg.Policy
	}
	name := router.PolicyLeastInFlight
	if cfg.Users != nil && cfg.Users.Routing.Policy != "" {
		name = cfg.Users.Routing.Policy
	}
	p, err := router.New(name)
	if err != nil {
		return router.NewLeastInFlight()
	}
	return p
}

// Listen binds the configured listen address and returns the resolved address.
// It must be called once, before Serve.
func (s *Server) Listen() (net.Addr, error) {
	ln, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return nil, fmt.Errorf("proxy: listen on %q: %w", s.cfg.ListenAddr, err)
	}
	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()
	return ln.Addr(), nil
}

// Addr returns the address the proxy is listening on, or nil before Listen.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return nil
	}
	return s.listener.Addr()
}

// Serve accepts connections until ctx is cancelled, then drains in-flight
// sessions and returns.
func (s *Server) Serve(ctx context.Context) error {
	s.mu.Lock()
	ln := s.listener
	s.mu.Unlock()
	if ln == nil {
		return errors.New("proxy: Serve called before Listen")
	}

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	for {
		client, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			s.log.Warn("accept failed", "error", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handle(ctx, client)
		}()
	}

	s.wg.Wait()
	return nil
}

// handle runs one client connection and logs its lifecycle. It only counts
// as a session once its startup packet turns out not to be a CancelRequest:
// serve opens it then, and handle closes it.
func (s *Server) handle(ctx context.Context, client net.Conn) {
	id := s.sessions.Add(1)
	log := s.log.With("session", id, "client", client.RemoteAddr().String())

	sess := &session{
		client:      client,
		cfg:         s.cfg.Users,
		manager:     s.cfg.Manager,
		registry:    s.cfg.Registry,
		policy:      s.policy,
		metrics:     s.metrics,
		log:         log,
		tracker:     &protocol.TxTracker{},
		tlsMode:     s.tlsMode,
		authTimeout: time.Duration(s.authTimeout.Load()),
		cancels:     s.cancels,
		cancel:      newCancelSlot(),
	}
	if s.tlsMode != config.TLSDisable {
		sess.tlsConfig = s.cfg.TLS
	}
	err := sess.serve(ctx)
	if !sess.opened {
		switch {
		case errors.Is(err, errSilentClose):
			log.Debug("connection closed before startup", "error", err)
		case err != nil:
			log.Warn("connection closed before startup", "error", err)
		}
		return
	}
	s.metrics.SessionClosed()
	if err != nil {
		log.Warn("session closed", "error", err)
		return
	}
	log.Info("session closed")
}
