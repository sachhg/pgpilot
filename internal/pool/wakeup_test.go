package pool_test

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/pool"
)

type stressConn struct{ closed atomic.Bool }

func (c *stressConn) Close() error { c.closed.Store(true); return nil }

// A dial that fails frees its slot, and a waiter behind it has to hear about
// it instead of sitting until its timeout.
func TestNew_FailedDialWakesAWaiter(t *testing.T) {
	var calls atomic.Int64
	gate := make(chan struct{})
	p, err := pool.New(pool.Config{MaxSize: 1, AcquireTimeout: 2 * time.Second,
		New: func(context.Context) (pool.Conn, error) {
			if calls.Add(1) == 2 {
				<-gate
				return nil, errors.New("dial failed")
			}
			return &stressConn{}, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	a, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 2)
	go func() { _, err := p.Acquire(context.Background()); errs <- err }() // b
	waitFor(t, func() bool { return p.Stats().Waiters == 1 })
	go func() { // c
		c, err := p.Acquire(context.Background())
		if err == nil {
			p.Release(c)
		}
		errs <- err
	}()
	waitFor(t, func() bool { return p.Stats().Waiters == 2 })
	p.Discard(a) // wakes b, whose dial then fails
	close(gate)
	start := time.Now()
	if err := <-errs; err == nil {
		t.Fatal("b's dial should have failed")
	}
	if err := <-errs; err != nil {
		t.Fatalf("c: %v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("c sat %v after a failed dial freed the slot", took)
	}
}

// A waiter whose context runs out while it pings a handed-over connection
// gives the slot up through its failed dial, so the next waiter gets it.
func TestPing_FailureDoesNotStrandAWaiter(t *testing.T) {
	p, err := pool.New(pool.Config{MaxSize: 1, AcquireTimeout: 2 * time.Second,
		New: func(ctx context.Context) (pool.Conn, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return &stressConn{}, nil
		},
		Ping: func(ctx context.Context, _ pool.Conn) error {
			<-ctx.Done()
			return ctx.Err()
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	a, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	bctx, cancel := context.WithCancel(context.Background())
	berr := make(chan error, 1)
	go func() { _, err := p.Acquire(bctx); berr <- err }()
	waitFor(t, func() bool { return p.Stats().Waiters == 1 })
	cerr := make(chan error, 1)
	go func() {
		c, err := p.Acquire(context.Background())
		if err == nil {
			p.Release(c)
		}
		cerr <- err
	}()
	waitFor(t, func() bool { return p.Stats().Waiters == 2 })
	p.Release(a) // b gets it and starts pinging
	waitFor(t, func() bool { return p.Stats().Waiters == 1 })
	cancel() // b's ping fails, then its dial
	if err := <-berr; err == nil {
		t.Fatal("b should have failed")
	}
	select {
	case err := <-cerr:
		if err != nil {
			t.Fatalf("c: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("c is still waiting after b gave up the slot")
	}
}

// Hammer Acquire, Release and Discard with some short timeouts. The pool
// must never open more than MaxSize, never hand out a closed connection or a
// slot marker, and with a generous timeout nobody should time out.
func TestPool_WakeupStress(t *testing.T) {
	var live, maxLive atomic.Int64
	p, err := pool.New(pool.Config{MaxSize: 3, AcquireTimeout: 5 * time.Second,
		New: func(context.Context) (pool.Conn, error) {
			n := live.Add(1)
			for {
				m := maxLive.Load()
				if n <= m || maxLive.CompareAndSwap(m, n) {
					break
				}
			}
			return &stressConn{}, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()
	var wg sync.WaitGroup
	var timeouts atomic.Int64
	for g := 0; g < 40; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < 300; i++ {
				ctx, cancel := context.Background(), context.CancelFunc(func() {})
				if r.Intn(10) == 0 {
					ctx, cancel = context.WithTimeout(ctx, time.Duration(r.Intn(200))*time.Microsecond)
				}
				c, err := p.Acquire(ctx)
				cancel()
				if err != nil {
					if errors.Is(err, pool.ErrTimeout) {
						timeouts.Add(1)
					}
					continue
				}
				sc, ok := c.(*stressConn)
				if !ok {
					t.Errorf("Acquire handed out a %T", c)
					return
				}
				if sc.closed.Load() {
					t.Error("Acquire handed out a closed connection")
				}
				time.Sleep(time.Duration(r.Intn(50)) * time.Microsecond)
				if r.Intn(2) == 0 {
					live.Add(-1)
					p.Discard(c)
				} else {
					p.Release(c)
				}
			}
		}(int64(g))
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("deadlock")
	}
	if m := maxLive.Load(); m > 3 {
		t.Fatalf("%d connections open at once, MaxSize is 3", m)
	}
	if n := timeouts.Load(); n > 0 {
		t.Fatalf("%d acquires timed out with a 5s timeout", n)
	}
	if st := p.Stats(); st.Open != st.Idle || st.Waiters != 0 || st.Open > 3 {
		t.Fatalf("stats once everyone's done: %+v", st)
	}
}
