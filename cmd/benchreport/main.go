// Command benchreport turns the loadgen JSON results in a directory into a
// Markdown results table and SVG charts. Result files are named
// "<scenario>__<target>.json" for a single run or
// "<scenario>__<target>__r<N>.json" for run N of several. benchreport groups
// them by scenario and target, takes the median of each number across the
// runs of a cell, orders scenarios and targets canonically, and writes
// results.md plus a throughput and a latency chart per scenario.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/sachhg/pgpilot/internal/bench"
)

// targetOrder is the canonical left-to-right order of targets in tables/charts.
var targetOrder = []string{"direct", "pgbouncer", "pgpilot-strict", "pgpilot-relaxed", "pgpilot"}

// scenarioOrder is the order scenarios appear in results.md. The first two are
// the v0.1.0 scenarios; anything not listed follows in name order.
var scenarioOrder = []string{
	"readonly", "mixed",
	"readonly-unnamed", "mixed-unnamed",
	"readonly-named", "mixed-named",
	"readonly-named-tls",
}

// cell is one target in one scenario, summarized over its runs. Result holds
// the median of each number; the TPS range and the error total cover every run.
type cell struct {
	bench.Result
	Runs   int
	TPSMin float64
	TPSMax float64
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "benchreport:", err)
		os.Exit(1)
	}
}

func run() error {
	in := flag.String("in", "bench/results", "directory of <scenario>__<target>.json result files")
	out := flag.String("out", "bench/results", "directory to write results.md and charts into")
	flag.Parse()

	files, err := filepath.Glob(filepath.Join(*in, "*.json"))
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("no result files in %s", *in)
	}

	scenarios, order, err := load(files)
	if err != nil {
		return err
	}

	var md strings.Builder
	md.WriteString("# Benchmark results\n\n")
	md.WriteString("Each number is the median across a cell's runs; the tps range is the lowest and\n")
	md.WriteString("highest run. Errors are summed over all runs.\n\n")
	for _, sc := range order {
		cells := sortTargets(scenarios[sc])
		md.WriteString("## " + sc + "\n\n")
		if mode := cells[0].ExecMode; mode != "" {
			fmt.Fprintf(&md, "pgx exec mode: `%s`.\n\n", mode)
		}
		md.WriteString(markdownTable(cells))
		md.WriteString("\n")

		tput := filepath.Join(*out, "throughput-"+sc+".svg")
		lat := filepath.Join(*out, "latency-"+sc+".svg")
		if err := os.WriteFile(tput, []byte(throughputChart(sc, cells)), 0o600); err != nil {
			return err
		}
		if err := os.WriteFile(lat, []byte(latencyChart(sc, cells)), 0o600); err != nil {
			return err
		}
		fmt.Fprintf(&md, "![throughput](throughput-%s.svg)\n\n![latency](latency-%s.svg)\n\n", sc, sc)
	}
	return os.WriteFile(filepath.Join(*out, "results.md"), []byte(md.String()), 0o600)
}

// load reads each result file, groups the runs by scenario (the filename
// before the first "__") and target, and summarizes each group into a cell.
// It returns the cells per scenario and the scenarios in report order.
func load(files []string) (map[string][]cell, []string, error) {
	runs := map[string]map[string][]bench.Result{}
	sort.Strings(files)
	for _, f := range files {
		base := strings.TrimSuffix(filepath.Base(f), ".json")
		sc, _, ok := strings.Cut(base, "__")
		if !ok {
			continue
		}
		raw, err := os.ReadFile(f)
		if err != nil {
			return nil, nil, err
		}
		var r bench.Result
		if err := json.Unmarshal(raw, &r); err != nil {
			return nil, nil, fmt.Errorf("parse %s: %w", f, err)
		}
		if runs[sc] == nil {
			runs[sc] = map[string][]bench.Result{}
		}
		runs[sc][r.Target] = append(runs[sc][r.Target], r)
	}

	scenarios := map[string][]cell{}
	for sc, byTarget := range runs {
		for _, rs := range byTarget {
			scenarios[sc] = append(scenarios[sc], summarize(rs))
		}
	}
	return scenarios, orderScenarios(scenarios), nil
}

// summarize folds the runs of one cell into medians, the TPS range and the
// error total.
func summarize(rs []bench.Result) cell {
	pick := func(f func(bench.Result) float64) []float64 {
		vs := make([]float64, len(rs))
		for i, r := range rs {
			vs[i] = f(r)
		}
		return vs
	}
	tps := pick(func(r bench.Result) float64 { return r.TPS })
	c := cell{Result: rs[0], Runs: len(rs), TPSMin: tps[0], TPSMax: tps[0]}
	errs := 0
	for i, r := range rs {
		errs += r.Errors
		c.TPSMin = min(c.TPSMin, tps[i])
		c.TPSMax = max(c.TPSMax, tps[i])
	}
	c.Errors = errs
	c.TPS = median(tps)
	c.Mean = time.Duration(median(pick(func(r bench.Result) float64 { return float64(r.Mean) })))
	c.P50 = time.Duration(median(pick(func(r bench.Result) float64 { return float64(r.P50) })))
	c.P95 = time.Duration(median(pick(func(r bench.Result) float64 { return float64(r.P95) })))
	c.P99 = time.Duration(median(pick(func(r bench.Result) float64 { return float64(r.P99) })))
	c.FenceFallbackRate = median(pick(func(r bench.Result) float64 { return r.FenceFallbackRate }))
	return c
}

// median of vs, averaging the middle two for an even count.
func median(vs []float64) float64 {
	if len(vs) == 0 {
		return 0
	}
	s := append([]float64(nil), vs...)
	sort.Float64s(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

// orderScenarios lists the known scenarios in scenarioOrder, then the rest by
// name.
func orderScenarios(scenarios map[string][]cell) []string {
	var order, rest []string
	for _, sc := range scenarioOrder {
		if _, ok := scenarios[sc]; ok {
			order = append(order, sc)
		}
	}
	for sc := range scenarios {
		known := false
		for _, k := range scenarioOrder {
			if sc == k {
				known = true
				break
			}
		}
		if !known {
			rest = append(rest, sc)
		}
	}
	sort.Strings(rest)
	return append(order, rest...)
}

func sortTargets(rs []cell) []cell {
	rank := func(t string) int {
		for i, name := range targetOrder {
			if t == name {
				return i
			}
		}
		return len(targetOrder)
	}
	sort.SliceStable(rs, func(i, j int) bool { return rank(rs[i].Target) < rank(rs[j].Target) })
	return rs
}

func markdownTable(cs []cell) string {
	var b strings.Builder
	b.WriteString("| target | tps | tps range | p50 | p95 | p99 | fence-fallback | runs | errors |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, c := range cs {
		fallback := "n/a"
		if c.FenceFallbackRate > 0 {
			fallback = fmt.Sprintf("%.1f%%", c.FenceFallbackRate*100)
		}
		fmt.Fprintf(&b, "| %s | %.0f | %.0f to %.0f | %s | %s | %s | %s | %d | %d |\n",
			c.Target, c.TPS, c.TPSMin, c.TPSMax, dur(c.P50), dur(c.P95), dur(c.P99), fallback, c.Runs, c.Errors)
	}
	return b.String()
}

func throughputChart(scenario string, rs []cell) string {
	groups := make([]string, len(rs))
	vals := make([]float64, len(rs))
	for i, r := range rs {
		groups[i] = r.Target
		vals[i] = r.TPS
	}
	return bench.BarChartSVG("Throughput: "+scenario, "transactions/sec", groups,
		[]bench.Series{{Name: "tps", Values: vals}})
}

func latencyChart(scenario string, rs []cell) string {
	groups := make([]string, len(rs))
	p50 := make([]float64, len(rs))
	p95 := make([]float64, len(rs))
	p99 := make([]float64, len(rs))
	for i, r := range rs {
		groups[i] = r.Target
		p50[i] = ms(r.P50)
		p95[i] = ms(r.P95)
		p99[i] = ms(r.P99)
	}
	return bench.BarChartSVG("Latency: "+scenario, "milliseconds", groups, []bench.Series{
		{Name: "p50", Values: p50},
		{Name: "p95", Values: p95},
		{Name: "p99", Values: p99},
	})
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func dur(d time.Duration) string { return d.Round(10 * time.Microsecond).String() }
