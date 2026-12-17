// Package metrics defines pgpilot's Prometheus instrumentation: the event
// counters and histograms the proxy updates inline (sessions, routing decisions,
// fence fallbacks, query latency) and, in state.go, a scrape-time collector for
// gauges that reflect current state (backend lag, pool saturation). Everything
// registers on a private registry so the collectors never touch global state and
// tests can scrape an isolated instance.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const namespace = "pgpilot"

// Target label values: which kind of backend served a query or decision.
const (
	TargetPrimary = "primary"
	TargetReplica = "replica"
)

// Reason label values: why a query went where it did.
const (
	// ReasonWrite: a write, routed to the primary.
	ReasonWrite = "write"
	// ReasonRead: a read, routed to an eligible replica.
	ReasonRead = "read"
	// ReasonFenceFallback: a read sent to the primary because no replica was
	// eligible under the fence.
	ReasonFenceFallback = "fence_fallback"
	// ReasonPinned: a statement served by the session's already-pinned backend
	// (an open transaction, or a session-state statement).
	ReasonPinned = "pinned"
	// ReasonExtended: an extended-protocol batch routing can't handle (a
	// FunctionCall, an unknown message, a message too big to buffer, or a named
	// statement when pool.max_prepared_statements is 0), which pins the session
	// to the primary.
	ReasonExtended = "extended"
	// ReasonFlush: an extended-protocol batch that hit Flush before Sync. The
	// client wants output before the batch is complete, so routing can't see
	// what the rest will do and sends it to the primary.
	ReasonFlush = "flush"
)

// Drop reason label values: why a CancelRequest went nowhere.
const (
	// DropUnknownKey: no live session has that pid and secret key.
	DropUnknownKey = "unknown_key"
	// DropNotHeld: the session holds no backend right now, so nothing of its
	// is running (transaction pooling between transactions, say).
	DropNotHeld = "not_held"
	// DropIdle: the session's backend is at ReadyForQuery with nothing sent
	// since, so there's nothing to cancel and Postgres would ignore it.
	DropIdle = "idle"
	// DropInFlight: a cancel for the same session is already on its way.
	DropInFlight = "already_in_flight"
	// DropOverloaded: too many cancels were being forwarded already.
	DropOverloaded = "overloaded"
)

// Metrics holds pgpilot's event instruments and the registry they live on.
type Metrics struct {
	reg *prometheus.Registry

	sessionsOpened prometheus.Counter
	sessionsClosed prometheus.Counter
	sessionsActive prometheus.Gauge
	tlsSessions    *prometheus.CounterVec
	tlsFailures    prometheus.Counter
	backendConns   *prometheus.CounterVec
	backendTLSFail *prometheus.CounterVec
	routing        *prometheus.CounterVec
	fenceFallbacks prometheus.Counter
	readFailovers  prometheus.Counter
	queryLatency   *prometheus.HistogramVec
	cancels        prometheus.Counter
	cancelsSent    prometheus.Counter
	cancelsDropped *prometheus.CounterVec
	cancelErrors   prometheus.Counter
}

// New builds the metrics, registered on a fresh registry that also carries the
// Go runtime and process collectors (goroutines, memory, CPU, open FDs).
func New() *Metrics {
	m := &Metrics{
		reg: prometheus.NewRegistry(),
		sessionsOpened: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "sessions_opened_total",
			Help: "Client sessions accepted since start.",
		}),
		sessionsClosed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "sessions_closed_total",
			Help: "Client sessions closed since start.",
		}),
		sessionsActive: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Name: "sessions_active",
			Help: "Client sessions currently open.",
		}),
		tlsSessions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "client_tls_sessions_total",
			Help: "Client sessions that negotiated TLS, by TLS version. Sessions that stayed in cleartext are the rest of sessions_opened_total.",
		}, []string{"version"}),
		tlsFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "client_tls_handshake_failures_total",
			Help: "Client TLS handshakes that failed (bad or missing client certificate, version too old, not TLS at all).",
		}),
		backendConns: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "backend_connections_total",
			Help: "Connections opened to each backend, by negotiated TLS version (\"none\" for cleartext). Counts pooled connections and health polls alike.",
		}, []string{"backend", "tls"}),
		backendTLSFail: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "backend_tls_failures_total",
			Help: "Backend connections that failed TLS negotiation: TLS refused when backend_tls requires it, a bad SSLRequest answer, or a failed handshake or certificate check.",
		}, []string{"backend"}),
		routing: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "routing_decisions_total",
			Help: "Routing decisions by target backend and reason.",
		}, []string{"target", "reason"}),
		fenceFallbacks: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "fence_fallbacks_total",
			Help: "Reads sent to the primary because no replica had replayed the fence.",
		}),
		readFailovers: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "read_failovers_total",
			Help: "Reads that failed on one backend and were retried on another.",
		}),
		queryLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Name: "query_duration_seconds",
			Help: "Round-trip latency of a routed query or extended-protocol batch, from dispatch to ReadyForQuery.",
			// ~0.5ms to ~16s, so p50/p95/p99 resolve across cheap and heavy reads.
			Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16),
		}, []string{"target"}),
		cancels: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "cancel_requests_total",
			Help: "CancelRequests received from clients, over TLS or not.",
		}),
		cancelsSent: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "cancel_requests_forwarded_total",
			Help: "CancelRequests forwarded to the backend running the session's query, and acknowledged by it closing the connection.",
		}),
		cancelsDropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "cancel_requests_dropped_total",
			Help: "CancelRequests that went nowhere, by reason: unknown_key (no session has that key), not_held (the session held no backend), idle (its backend had nothing running), already_in_flight (a cancel for the session was already on its way), overloaded (too many forwards at once).",
		}, []string{"reason"}),
		cancelErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "cancel_forward_errors_total",
			Help: "CancelRequests pgpilot tried to forward that failed: the backend couldn't be reached, or didn't close the cancel connection in time.",
		}),
	}
	m.reg.MustRegister(
		m.sessionsOpened, m.sessionsClosed, m.sessionsActive,
		m.tlsSessions, m.tlsFailures, m.backendConns, m.backendTLSFail, m.routing, m.fenceFallbacks, m.readFailovers, m.queryLatency,
		m.cancels, m.cancelsSent, m.cancelsDropped, m.cancelErrors,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

// Registry returns the underlying registry, for wiring extra collectors or an
// alternate handler.
func (m *Metrics) Registry() *prometheus.Registry { return m.reg }

// Handler serves the metrics in Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{Registry: m.reg})
}

// SessionOpened records a newly accepted client session.
func (m *Metrics) SessionOpened() {
	m.sessionsOpened.Inc()
	m.sessionsActive.Inc()
}

// SessionClosed records a client session ending.
func (m *Metrics) SessionClosed() {
	m.sessionsClosed.Inc()
	m.sessionsActive.Dec()
}

// TLSSession records a client session that negotiated TLS at the given
// version (e.g. "TLS 1.3").
func (m *Metrics) TLSSession(version string) {
	m.tlsSessions.WithLabelValues(version).Inc()
}

// TLSHandshakeFailed records a client TLS handshake that didn't complete.
func (m *Metrics) TLSHandshakeFailed() {
	m.tlsFailures.Inc()
}

// BackendConnection records a new connection to backend, with the TLS
// version it negotiated ("TLS 1.3") or "none" for cleartext.
func (m *Metrics) BackendConnection(backend, tlsVersion string) {
	m.backendConns.WithLabelValues(backend, tlsVersion).Inc()
}

// BackendTLSFailed records a connection to backend that failed TLS
// negotiation.
func (m *Metrics) BackendTLSFailed(backend string) {
	m.backendTLSFail.WithLabelValues(backend).Inc()
}

// RoutingDecision records that a statement went to target for the given reason.
func (m *Metrics) RoutingDecision(target, reason string) {
	m.routing.WithLabelValues(target, reason).Inc()
}

// FenceFallback records a read that fell back to the primary for lack of an
// eligible replica. It also counts as a routing decision.
func (m *Metrics) FenceFallback() {
	m.fenceFallbacks.Inc()
	m.RoutingDecision(TargetPrimary, ReasonFenceFallback)
}

// ReadFailover records a read that failed on one backend and was retried on
// another (a replica dying or a severed connection), so it never reached the
// client as an error.
func (m *Metrics) ReadFailover() {
	m.readFailovers.Inc()
}

// ObserveQueryLatency records the round-trip latency in seconds of a routed
// query or batch against the target that served it.
func (m *Metrics) ObserveQueryLatency(target string, seconds float64) {
	m.queryLatency.WithLabelValues(target).Observe(seconds)
}

// CancelReceived records a CancelRequest from a client.
func (m *Metrics) CancelReceived() { m.cancels.Inc() }

// CancelForwarded records a CancelRequest the backend acknowledged.
func (m *Metrics) CancelForwarded() { m.cancelsSent.Inc() }

// CancelDropped records a CancelRequest that wasn't forwarded, with one of
// the Drop reasons.
func (m *Metrics) CancelDropped(reason string) { m.cancelsDropped.WithLabelValues(reason).Inc() }

// CancelForwardFailed records a forward that failed or timed out.
func (m *Metrics) CancelForwardFailed() { m.cancelErrors.Inc() }
