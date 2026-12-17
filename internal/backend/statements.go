package backend

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"strconv"
	"sync"
	"sync/atomic"
)

// StatementPrefix starts the name of every prepared statement pgpilot creates
// on a backend connection. Clients never see these names.
const StatementPrefix = "pgpilot_"

// StatementKey identifies a prepared statement by what it is rather than what
// a client called it: a hash of its SQL and its parameter type OIDs. Two
// statements with the same key are interchangeable, so sessions that prepare
// the same query can share one server-side statement.
type StatementKey [sha256.Size]byte

// KeyFor returns the key of a statement with the given SQL and parameter types.
func KeyFor(sql string, paramOIDs []uint32) StatementKey {
	h := sha256.New()
	h.Write([]byte(sql))
	h.Write([]byte{0})
	var oid [4]byte
	for _, o := range paramOIDs {
		binary.BigEndian.PutUint32(oid[:], o)
		h.Write(oid[:])
	}
	var k StatementKey
	h.Sum(k[:0])
	return k
}

// Statements tracks the prepared statements pgpilot has created on one backend
// connection, by key, in least-recently-used order. Names come from a counter
// that never goes back, so a name is never reused on a connection. That makes
// forgetting a statement always safe: the worst case is that it stays on the
// server unused until the connection is reset, and the next use prepares it
// again under a new name.
//
// A connection is used by one session at a time, but that session can update
// the cache from the goroutine relaying replies while another builds requests,
// so the methods lock.
type Statements struct {
	mu    sync.Mutex
	byKey map[StatementKey]*list.Element
	lru   list.List // of *statement, most recently used at the front
	next  uint64
	// orphans are statements on the server that the cache no longer points
	// at: an older copy of a key that was prepared again, one the server
	// reported stale, or a session's private ones. They go out with the next
	// eviction.
	orphans []string
}

type statement struct {
	key   StatementKey
	name  string
	added uint64 // staleClock when it was added
	// shape is the result column types the server described for it, nil
	// until something describes it. A statement's shape never changes: if
	// its tables change under it, the server refuses to run it instead.
	shape []uint32
}

// Stale marks are shared by every connection: when one connection's copy of
// a statement turns out stale (its table changed shape), every other copy
// prepared before that is suspect too, and is parsed again rather than
// handed out. A mark is a tick of staleClock, which every Add also ticks, so
// a copy added after the mark is trusted.
var (
	staleClock atomic.Uint64
	staleMu    sync.Mutex
	staleAt    map[StatementKey]uint64
)

// maxStaleMarks bounds the marks kept. Forgetting them all only means a
// stale copy can be handed out once more, and dropped again when the server
// says so.
const maxStaleMarks = 10000

// MarkStale says every copy of statement k prepared until now, on any
// connection, is out of date.
func MarkStale(k StatementKey) {
	staleMu.Lock()
	defer staleMu.Unlock()
	if staleAt == nil || len(staleAt) >= maxStaleMarks {
		staleAt = make(map[StatementKey]uint64)
	}
	staleAt[k] = staleClock.Add(1)
}

func markedSince(k StatementKey, added uint64) bool {
	staleMu.Lock()
	defer staleMu.Unlock()
	return staleAt[k] > added
}

// Lookup returns the server-side name of the statement with key k, and marks
// it as just used.
func (s *Statements) Lookup(k StatementKey) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.byKey[k]
	if !ok {
		return "", false
	}
	st := e.Value.(*statement)
	if markedSince(k, st.added) {
		s.lru.Remove(e)
		delete(s.byKey, k)
		s.orphans = append(s.orphans, st.name)
		return "", false
	}
	s.lru.MoveToFront(e)
	return st.name, true
}

// NewName returns a statement name not used on this connection before.
func (s *Statements) NewName() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	return StatementPrefix + strconv.FormatUint(s.next, 10)
}

// NewPrivateName returns a name for a statement only one session uses, one
// parsed inside a transaction or a pinned session. It's never added to the
// cache, and the reset between transactions drops it. The p keeps it apart
// from the shared names.
func (s *Statements) NewPrivateName() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	return StatementPrefix + "p" + strconv.FormatUint(s.next, 10)
}

// Add records that the server now has statement k under name. If it already
// had k under another name, the newer one wins and the older becomes an
// orphan, to be closed.
func (s *Statements) Add(k StatementKey, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.byKey == nil {
		s.byKey = make(map[StatementKey]*list.Element)
	}
	if e, ok := s.byKey[k]; ok {
		st := e.Value.(*statement)
		if st.name != name {
			s.orphans = append(s.orphans, st.name)
			st.name, st.shape = name, nil
		}
		st.added = staleClock.Add(1)
		s.lru.MoveToFront(e)
		return
	}
	s.byKey[k] = s.lru.PushFront(&statement{key: k, name: name, added: staleClock.Add(1)})
}

// Shape returns the result column types the server described for statement
// k under name, if anything described it.
func (s *Statements) Shape(k StatementKey, name string) ([]uint32, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.byKey[k]; ok {
		if st := e.Value.(*statement); st.name == name && st.shape != nil {
			return st.shape, true
		}
	}
	return nil, false
}

// SetShape records the result column types the server described for
// statement k under name.
func (s *Statements) SetShape(k StatementKey, name string, shape []uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.byKey[k]; ok {
		if st := e.Value.(*statement); st.name == name {
			st.shape = shape
		}
	}
}

// Drop forgets statement k if the cache has it as name, and closes name with
// the next eviction either way. It's for a statement the server says is gone
// or no longer matches what it was parsed against.
func (s *Statements) Drop(k StatementKey, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.byKey[k]; ok && e.Value.(*statement).name == name {
		s.lru.Remove(e)
		delete(s.byKey, k)
	}
	s.orphans = append(s.orphans, name)
}

// Orphan closes names with the next eviction. They aren't in the cache.
func (s *Statements) Orphan(names ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.orphans = append(s.orphans, names...)
}

// Evict removes least recently used statements until no more than max are
// left, skipping any that keep reports as still needed, and returns their
// names along with every orphan. The caller closes them on the server.
func (s *Statements) Evict(max int, keep func(StatementKey) bool) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := s.orphans
	s.orphans = nil
	for e := s.lru.Back(); e != nil && s.lru.Len() > max; {
		prev := e.Prev()
		st := e.Value.(*statement)
		if keep == nil || !keep(st.key) {
			s.lru.Remove(e)
			delete(s.byKey, st.key)
			names = append(names, st.name)
		}
		e = prev
	}
	return names
}

// Len returns how many statements the cache holds.
func (s *Statements) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lru.Len()
}

// Clear forgets every statement, after the server dropped them all (DISCARD
// ALL, DEALLOCATE ALL) or when it might have.
func (s *Statements) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.byKey = nil
	s.lru.Init()
	s.orphans = nil
}
