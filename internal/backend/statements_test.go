package backend

import (
	"slices"
	"strings"
	"testing"
)

func TestKeyFor_DependsOnSQLAndTypes(t *testing.T) {
	a := KeyFor("SELECT $1", []uint32{23})
	if a != KeyFor("SELECT $1", []uint32{23}) {
		t.Error("same statement, different keys")
	}
	for _, other := range []StatementKey{
		KeyFor("SELECT $1", []uint32{25}),
		KeyFor("SELECT $1", nil),
		KeyFor("SELECT $2", []uint32{23}),
	} {
		if other == a {
			t.Error("different statements share a key")
		}
	}
}

func TestStatements_NamesAreNeverReused(t *testing.T) {
	var s Statements
	seen := map[string]bool{}
	for i := 0; i < 3; i++ {
		n := s.NewName()
		if seen[n] || !strings.HasPrefix(n, StatementPrefix) {
			t.Fatalf("name %q reused or unprefixed", n)
		}
		seen[n] = true
		s.Clear()
	}
}

func TestStatements_EvictsLeastRecentlyUsed(t *testing.T) {
	var s Statements
	keys := make([]StatementKey, 4)
	for i := range keys {
		keys[i] = KeyFor(strings.Repeat("x", i+1), nil)
		s.Add(keys[i], s.NewName())
	}
	s.Lookup(keys[0]) // the oldest becomes the newest

	// keys[1] is the least recently used, but the batch still needs it.
	got := s.Evict(2, func(k StatementKey) bool { return k == keys[1] })
	if len(got) != 2 || s.Len() != 2 {
		t.Fatalf("evicted %q, %d left; want 2 and 2", got, s.Len())
	}
	if _, ok := s.Lookup(keys[2]); ok {
		t.Error("keys[2] survived though it was next in line")
	}
	for _, k := range []StatementKey{keys[0], keys[1]} {
		if _, ok := s.Lookup(k); !ok {
			t.Error("a recently used or kept statement was evicted")
		}
	}
}

func TestStatements_SecondCopyIsAnOrphan(t *testing.T) {
	var s Statements
	k := KeyFor("SELECT 1", nil)
	first, second := s.NewName(), s.NewName()
	s.Add(k, first)
	s.Add(k, second)
	if name, _ := s.Lookup(k); name != first {
		t.Errorf("lookup = %q, want the first copy %q", name, first)
	}
	if got := s.Evict(10, nil); !slices.Equal(got, []string{second}) {
		t.Errorf("evict = %q, want only the orphan %q", got, second)
	}
	if s.Len() != 1 {
		t.Errorf("len = %d, want 1", s.Len())
	}
}
