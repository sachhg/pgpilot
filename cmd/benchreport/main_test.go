package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sachhg/pgpilot/internal/bench"
)

func TestSortTargets_CanonicalOrder(t *testing.T) {
	in := []cell{
		{Result: bench.Result{Target: "pgpilot-relaxed"}},
		{Result: bench.Result{Target: "direct"}},
		{Result: bench.Result{Target: "pgpilot-strict"}},
		{Result: bench.Result{Target: "pgbouncer"}},
	}
	got := sortTargets(in)
	want := []string{"direct", "pgbouncer", "pgpilot-strict", "pgpilot-relaxed"}
	for i, w := range want {
		if got[i].Target != w {
			t.Errorf("position %d = %q, want %q", i, got[i].Target, w)
		}
	}
}

func TestMarkdownTable(t *testing.T) {
	cs := []cell{
		{Result: bench.Result{Target: "direct", TPS: 15000, P50: 400 * time.Microsecond, P95: time.Millisecond, P99: 2 * time.Millisecond}, Runs: 3, TPSMin: 14000, TPSMax: 16000},
		{Result: bench.Result{Target: "pgpilot-strict", TPS: 7000, P50: time.Millisecond, P95: 2 * time.Millisecond, P99: 3 * time.Millisecond, FenceFallbackRate: 0.99, Errors: 2}, Runs: 3, TPSMin: 6900, TPSMax: 7100},
	}
	table := markdownTable(cs)
	for _, want := range []string{"| target |", "| direct | 15000 | 14000 to 16000 |", "99.0%", "| pgpilot-strict | 7000 |", "| 3 | 2 |"} {
		if !strings.Contains(table, want) {
			t.Errorf("table missing %q:\n%s", want, table)
		}
	}
	// A zero fence-fallback rate renders as n/a, not 0%.
	if !strings.Contains(table, "| n/a |") {
		t.Errorf("expected n/a for zero fallback:\n%s", table)
	}
}

func TestSummarize_MediansAndRange(t *testing.T) {
	rs := []bench.Result{
		{Target: "direct", TPS: 100, P50: 3 * time.Millisecond, P99: 9 * time.Millisecond, Errors: 1},
		{Target: "direct", TPS: 300, P50: 1 * time.Millisecond, P99: 30 * time.Millisecond},
		{Target: "direct", TPS: 200, P50: 2 * time.Millisecond, P99: 10 * time.Millisecond, Errors: 2},
	}
	c := summarize(rs)
	if c.TPS != 200 || c.TPSMin != 100 || c.TPSMax != 300 {
		t.Errorf("tps median/min/max = %v/%v/%v, want 200/100/300", c.TPS, c.TPSMin, c.TPSMax)
	}
	if c.P50 != 2*time.Millisecond || c.P99 != 10*time.Millisecond {
		t.Errorf("p50/p99 = %v/%v, want the medians 2ms/10ms", c.P50, c.P99)
	}
	if c.Runs != 3 || c.Errors != 3 {
		t.Errorf("runs/errors = %d/%d, want 3/3", c.Runs, c.Errors)
	}
}

func TestMedian_Even(t *testing.T) {
	if got := median([]float64{4, 1, 3, 2}); got != 2.5 {
		t.Errorf("median = %v, want 2.5", got)
	}
}

func TestLoad_GroupsRunsAndOrdersScenarios(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, r bench.Result) {
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("zz-extra__direct.json", bench.Result{Target: "direct", TPS: 1})
	write("mixed__direct__r1.json", bench.Result{Target: "direct", TPS: 10})
	write("mixed__direct__r2.json", bench.Result{Target: "direct", TPS: 30})
	write("readonly__direct__r1.json", bench.Result{Target: "direct", TPS: 50})
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	scenarios, order, err := load(files)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(order, ","), "readonly,mixed,zz-extra"; got != want {
		t.Errorf("order = %s, want %s", got, want)
	}
	if c := scenarios["mixed"][0]; c.Runs != 2 || c.TPS != 20 {
		t.Errorf("mixed/direct = %d runs at %v tps, want 2 runs at 20", c.Runs, c.TPS)
	}
}

func TestLatencyChart_RendersTargets(t *testing.T) {
	cs := []cell{
		{Result: bench.Result{Target: "direct", P50: time.Millisecond, P95: 2 * time.Millisecond, P99: 3 * time.Millisecond}},
	}
	svg := latencyChart("readonly", cs)
	for _, want := range []string{"<svg", "Latency: readonly", "p50", "p95", "p99", "direct"} {
		if !strings.Contains(svg, want) {
			t.Errorf("chart missing %q", want)
		}
	}
}
