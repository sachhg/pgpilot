package backend

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/sachhg/pgpilot/internal/pool"
)

// errStale turns away a pooled connection dialed under old backend_tls
// settings, so the pool opens a new one instead.
var errStale = errors.New("backend: dialed under old backend_tls settings")

// PoolConfig sizes each per-(user, database, address) pool.
type PoolConfig struct {
	MaxSize        int
	MaxWaiters     int
	AcquireTimeout time.Duration
	IdleTimeout    time.Duration
}

// Manager owns one connection pool per (user, database, backend address), each
// holding SCRAM-authenticated connections. It is safe for concurrent use.
type Manager struct {
	primary string
	users   map[string]string // user name -> password
	dialer  *Dialer
	poolCfg PoolConfig

	mu    sync.Mutex
	pools map[poolKey]*pool.Pool
}

type poolKey struct {
	user     string
	database string
	addr     string
}

// NewManager creates a Manager whose primary-only methods route to primary and
// which authenticates with the given user passwords (keyed by user name).
// Every connection it opens goes through dialer, which must not be nil.
func NewManager(primary string, users map[string]string, dialer *Dialer, cfg PoolConfig) *Manager {
	if dialer == nil {
		panic("backend: NewManager needs a Dialer")
	}
	return &Manager{
		primary: primary,
		users:   users,
		dialer:  dialer,
		poolCfg: cfg,
		pools:   make(map[poolKey]*pool.Pool),
	}
}

// Dialer returns the Dialer every connection of this Manager goes through.
func (m *Manager) Dialer() *Dialer { return m.dialer }

// Primary returns the primary's address, where Acquire and Release go.
func (m *Manager) Primary() string { return m.primary }

// Acquire returns a pooled connection to the primary for (user, database).
func (m *Manager) Acquire(ctx context.Context, user, database string) (*Conn, error) {
	return m.AcquireAt(ctx, user, database, m.primary)
}

// Release returns a primary connection to its pool.
func (m *Manager) Release(user, database string, c *Conn) {
	m.ReleaseAt(user, database, m.primary, c)
}

// Discard closes a primary connection instead of reusing it.
func (m *Manager) Discard(user, database string, c *Conn) {
	m.DiscardAt(user, database, m.primary, c)
}

// AcquireAt returns a pooled connection to a specific backend address, used by
// the router to reach a chosen replica.
func (m *Manager) AcquireAt(ctx context.Context, user, database, addr string) (*Conn, error) {
	p, err := m.poolFor(user, database, addr)
	if err != nil {
		return nil, err
	}
	c, err := p.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	return c.(*Conn), nil
}

// ReleaseAt returns a connection to the pool for a specific backend address.
// A connection dialed under backend_tls settings a reload has since replaced
// is closed instead, so the pool refills under the new ones.
func (m *Manager) ReleaseAt(user, database, addr string, c *Conn) {
	if p := m.lookup(user, database, addr); p != nil {
		if c.Stale() {
			p.Discard(c)
			return
		}
		p.Release(c)
		return
	}
	_ = c.Close()
}

// DiscardAt closes a connection to a specific backend address.
func (m *Manager) DiscardAt(user, database, addr string, c *Conn) {
	if p := m.lookup(user, database, addr); p != nil {
		p.Discard(c)
		return
	}
	_ = c.Close()
}

// PoolStat is one backend's pool occupancy, summed across the (user, database)
// pools that share a backend address so each address reports one figure.
type PoolStat struct {
	Addr    string
	Idle    int
	InUse   int
	Waiters int
}

// StatsByAddr returns pool occupancy aggregated per backend address. It snapshots
// the pool set under the lock, then reads each pool's stats without holding it.
func (m *Manager) StatsByAddr() []PoolStat {
	m.mu.Lock()
	type entry struct {
		addr string
		p    *pool.Pool
	}
	snap := make([]entry, 0, len(m.pools))
	for key, p := range m.pools {
		snap = append(snap, entry{key.addr, p})
	}
	m.mu.Unlock()

	byAddr := make(map[string]*PoolStat)
	for _, e := range snap {
		s := e.p.Stats()
		agg := byAddr[e.addr]
		if agg == nil {
			agg = &PoolStat{Addr: e.addr}
			byAddr[e.addr] = agg
		}
		agg.Idle += s.Idle
		agg.InUse += s.InUse
		agg.Waiters += s.Waiters
	}
	out := make([]PoolStat, 0, len(byAddr))
	for _, s := range byAddr {
		out = append(out, *s)
	}
	return out
}

// Close closes every pool.
func (m *Manager) Close() {
	m.mu.Lock()
	pools := make([]*pool.Pool, 0, len(m.pools))
	for _, p := range m.pools {
		pools = append(pools, p)
	}
	m.pools = make(map[poolKey]*pool.Pool)
	m.mu.Unlock()
	for _, p := range pools {
		_ = p.Close()
	}
}

func (m *Manager) poolFor(user, database, addr string) (*pool.Pool, error) {
	password, ok := m.users[user]
	if !ok {
		return nil, fmt.Errorf("backend: unknown user %q", user)
	}
	key := poolKey{user: user, database: database, addr: addr}

	m.mu.Lock()
	defer m.mu.Unlock()
	if p, ok := m.pools[key]; ok {
		return p, nil
	}
	p, err := pool.New(pool.Config{
		MaxSize:        m.poolCfg.MaxSize,
		MaxWaiters:     m.poolCfg.MaxWaiters,
		AcquireTimeout: m.poolCfg.AcquireTimeout,
		IdleTimeout:    m.poolCfg.IdleTimeout,
		New: func(ctx context.Context) (pool.Conn, error) {
			return m.dialer.Dial(ctx, addr, user, password, database)
		},
		Ping: func(ctx context.Context, c pool.Conn) error {
			conn := c.(*Conn)
			if conn.Stale() {
				return errStale
			}
			return conn.Ping(ctx)
		},
	})
	if err != nil {
		return nil, err
	}
	m.pools[key] = p
	return p, nil
}

func (m *Manager) lookup(user, database, addr string) *pool.Pool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pools[poolKey{user: user, database: database, addr: addr}]
}
