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

func TestStatements_NewerCopyWins(t *testing.T) {
	var s Statements
	k := KeyFor("SELECT 1", nil)
	first, second := s.NewName(), s.NewName()
	s.Add(k, first)
	s.Add(k, second)
	if name, _ := s.Lookup(k); name != second {
		t.Errorf("lookup = %q, want the newer copy %q", name, second)
	}
	if got := s.Evict(10, nil); !slices.Equal(got, []string{first}) {
		t.Errorf("evict = %q, want only the orphan %q", got, first)
	}
	if s.Len() != 1 {
		t.Errorf("len = %d, want 1", s.Len())
	}
}

func TestStatements_DropForgetsAndCloses(t *testing.T) {
	var s Statements
	k := KeyFor("SELECT 1", nil)
	name := s.NewName()
	s.Add(k, name)
	s.Drop(k, "pgpilot_999") // not what the cache has: k stays
	if _, ok := s.Lookup(k); !ok {
		t.Fatal("dropping another name forgot k")
	}
	s.Drop(k, name)
	if _, ok := s.Lookup(k); ok {
		t.Error("k is still cached after Drop")
	}
	s.Orphan("pgpilot_p5")
	if got := s.Evict(10, nil); !slices.Equal(got, []string{"pgpilot_999", name, "pgpilot_p5"}) {
		t.Errorf("evict = %q", got)
	}
}

func TestStatements_PrivateNamesAreDistinct(t *testing.T) {
	var s Statements
	a, b := s.NewName(), s.NewPrivateName()
	if a == b || !strings.HasPrefix(b, StatementPrefix+"p") {
		t.Errorf("names %q and %q", a, b)
	}
}

func TestStatements_StaleMarkCoversOlderCopies(t *testing.T) {
	var a, b Statements
	k := KeyFor("SELECT stale_mark", nil)
	a.Add(k, "pgpilot_1")
	b.Add(k, "pgpilot_1")
	MarkStale(k)
	if _, ok := a.Lookup(k); ok {
		t.Error("a copy from before the mark is still handed out")
	}
	b.Add(k, "pgpilot_2") // parsed again after the mark
	if name, ok := b.Lookup(k); !ok || name != "pgpilot_2" {
		t.Errorf("lookup = %q %v, want the copy added after the mark", name, ok)
	}
	if got := a.Evict(10, nil); !slices.Equal(got, []string{"pgpilot_1"}) {
		t.Errorf("evict = %q, want the stale copy closed", got)
	}
}

func TestStatements_ShapeBelongsToOneCopy(t *testing.T) {
	var c Statements
	k := KeyFor("SELECT shape", nil)
	c.Add(k, "pgpilot_1")
	if _, ok := c.Shape(k, "pgpilot_1"); ok {
		t.Fatal("a shape before anything described it")
	}
	c.SetShape(k, "pgpilot_1", []uint32{23})
	c.SetShape(k, "pgpilot_9", []uint32{20}) // not the cached copy: ignored
	if got, ok := c.Shape(k, "pgpilot_1"); !ok || !slices.Equal(got, []uint32{23}) {
		t.Errorf("shape = %v %v, want [23]", got, ok)
	}
	c.Add(k, "pgpilot_2")
	if _, ok := c.Shape(k, "pgpilot_2"); ok {
		t.Error("a new copy kept the old copy's shape")
	}
}
