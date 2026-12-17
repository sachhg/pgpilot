package backend

import (
	"bufio"
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// dialFile is the one file in the pgpilot binary allowed to open network
// connections. Everything else reaches a backend through a Dialer.
const dialFile = "internal/backend/dial.go"

// forbidden lists, per import path, the names that open an outbound
// connection. An empty list forbids the whole package.
var forbidden = map[string][]string{
	"net":               {"Dial", "DialTimeout", "DialTCP", "DialIP", "DialUnix", "Dialer"},
	"crypto/tls":        {"Dial", "DialWithDialer", "Dialer", "Client"},
	"database/sql":      nil,
	"github.com/lib/pq": nil,
}

// jackcPrefix covers pgx and every other jackc Postgres package. The binary
// may only use the ones in jackcAllowed, which parse and build protocol
// messages but never dial.
const jackcPrefix = "github.com/jackc/pg"

var jackcAllowed = map[string]bool{
	"github.com/jackc/pgx/v5/pgproto3": true,
}

// TestEveryBackendDialGoesThroughDialer walks every package the pgpilot
// binary is built from and fails if any of them, other than dial.go, opens
// a connection on its own. A health check, lag probe, cancel request or
// failover redial that dialed Postgres directly would skip backend_tls, so
// it would quietly talk cleartext to a server that expects TLS, or skip the
// cert check. This is the test that catches it.
func TestEveryBackendDialGoesThroughDialer(t *testing.T) {
	root, module := moduleRoot(t)
	problems, seen := scanDialPaths(t, root, module)
	for _, p := range problems {
		t.Error(p)
	}
	// Make sure the walk really covered the packages that talk to backends.
	for _, want := range []string{"/internal/backend", "/internal/registry", "/internal/proxy", "/internal/pool"} {
		if !seen[module+want] {
			t.Errorf("the walk from cmd/pgpilot never reached %s", want)
		}
	}
}

// scanDialPaths walks the packages reachable from cmd/pgpilot inside the
// module at root and returns every forbidden dial it finds, plus the set of
// packages it visited.
func scanDialPaths(t *testing.T, root, module string) ([]string, map[string]bool) {
	t.Helper()
	var problems []string
	seen := map[string]bool{}
	queue := []string{module + "/cmd/pgpilot"}
	fset := token.NewFileSet()
	for len(queue) > 0 {
		pkg := queue[0]
		queue = queue[1:]
		if seen[pkg] {
			continue
		}
		seen[pkg] = true
		dir := filepath.Join(root, strings.TrimPrefix(pkg, module))
		bp, err := build.ImportDir(dir, 0)
		if err != nil {
			t.Fatalf("%s: %v", pkg, err)
		}
		// Every non-test file, including cgo files and files this platform's
		// build tags leave out, so a dial behind a linux-only tag still shows.
		files := append(append(append([]string{}, bp.GoFiles...), bp.CgoFiles...), bp.IgnoredGoFiles...)
		for _, name := range files {
			path := filepath.Join(dir, name)
			rel, _ := filepath.Rel(root, path)
			f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			for _, imp := range f.Imports {
				ip, _ := strconv.Unquote(imp.Path.Value)
				if ip == module || strings.HasPrefix(ip, module+"/") {
					queue = append(queue, ip)
				}
			}
			if filepath.ToSlash(rel) == dialFile {
				continue
			}
			for _, bad := range dialsIn(fset, f) {
				problems = append(problems, fmt.Sprintf("%s: %s opens a connection itself; dial backends through backend.Dialer so backend_tls applies", rel, bad))
			}
		}
	}
	return problems, seen
}

// dialsIn returns the forbidden uses in f, each as "pkg.Name at line N".
func dialsIn(fset *token.FileSet, f *ast.File) []string {
	local := map[string]string{} // name in this file -> import path
	var out []string
	for _, imp := range f.Imports {
		path, _ := strconv.Unquote(imp.Path.Value)
		at := " at " + fset.Position(imp.Pos()).String()
		if strings.HasPrefix(path, jackcPrefix) && !jackcAllowed[path] {
			out = append(out, "importing "+path+at)
			continue
		}
		names, ok := forbidden[path]
		if !ok {
			continue
		}
		if names == nil {
			out = append(out, "importing "+path+at)
			continue
		}
		name := filepath.Base(path)
		if imp.Name != nil {
			name = imp.Name.Name
		}
		if name == "." {
			// A dot import makes Dial a bare name this check can't tie back
			// to its package, so it's refused outright.
			out = append(out, "dot-importing "+path+at)
			continue
		}
		local[name] = path
	}
	ast.Inspect(f, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		id, ok := sel.X.(*ast.Ident)
		if !ok {
			return true
		}
		path, ok := local[id.Name]
		if !ok {
			return true
		}
		for _, name := range forbidden[path] {
			if sel.Sel.Name == name {
				out = append(out, id.Name+"."+name+" at line "+strconv.Itoa(fset.Position(sel.Pos()).Line))
			}
		}
		return true
	})
	return out
}

// moduleRoot finds go.mod above the working directory and returns its
// directory and module path.
func moduleRoot(t *testing.T) (string, string) {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		f, err := os.Open(filepath.Join(dir, "go.mod"))
		if err == nil {
			defer func() { _ = f.Close() }()
			sc := bufio.NewScanner(f)
			for sc.Scan() {
				if mod, ok := strings.CutPrefix(strings.TrimSpace(sc.Text()), "module "); ok {
					return dir, strings.TrimSpace(mod)
				}
			}
			t.Fatal("go.mod has no module line")
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod above the working directory")
		}
		dir = parent
	}
}

// The check itself has to spot a dial, or it proves nothing.
func TestDialsIn_SpotsDirectDials(t *testing.T) {
	src := `package x
import (
	"context"
	stdnet "net"
	"crypto/tls"
)
func a() { stdnet.Dial("tcp", "db:5432") }
func b(ctx context.Context) { var d stdnet.Dialer; d.DialContext(ctx, "tcp", "db:5432") }
func c(n stdnet.Conn) { tls.Client(n, nil) }
func ok() { stdnet.Listen("tcp", ":0"); stdnet.SplitHostPort("a:1") }
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "x.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := dialsIn(fset, f)
	if len(got) != 3 {
		t.Fatalf("found %v, want the three dials", got)
	}

	f, err = parser.ParseFile(fset, "y.go", `package y
import (
	_ "github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgconn"
	_ "github.com/jackc/pgx/v5/pgproto3"
)
`, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := dialsIn(fset, f); len(got) != 3 {
		t.Fatalf("found %v, want the three jackc imports other than pgproto3", got)
	}
}

func TestDialsIn_SpotsDotImports(t *testing.T) {
	fset := token.NewFileSet()
	for _, src := range []string{
		"package x\nimport . \"net\"\nfunc a() { Dial(\"tcp\", \"db:5432\") }\n",
		"package x\nimport . \"crypto/tls\"\nfunc a() { Client(nil, nil) }\n",
	} {
		f, err := parser.ParseFile(fset, "x.go", src, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got := dialsIn(fset, f); len(got) == 0 {
			t.Errorf("dot import not spotted in:\n%s", src)
		}
	}
}

// Files a build tag leaves out on this platform, and cgo files, still get
// checked, and so do the packages only they import.
func TestScanDialPaths_CoversTaggedOutAndCgoFiles(t *testing.T) {
	root := t.TempDir()
	write := func(rel, src string) {
		path := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module example.com/m\n\ngo 1.22\n")
	write("cmd/pgpilot/main.go", "package main\n\nimport _ \"example.com/m/internal/a\"\n\nfunc main() {}\n")
	write("internal/a/a.go", "package a\n")
	write("internal/a/a_never.go", "//go:build pgpilot_never\n\npackage a\n\nimport (\n\t\"net\"\n\n\t_ \"example.com/m/internal/b\"\n)\n\nfunc f() { _, _ = net.Dial(\"tcp\", \"db:5432\") }\n")
	write("internal/a/a_cgo.go", "package a\n\n// int x;\nimport \"C\"\n\nimport \"crypto/tls\"\n\nvar _ = tls.Client\n")
	write("internal/b/b.go", "package b\n\nimport _ \"github.com/jackc/pgx/v5/pgconn\"\n")

	problems, seen := scanDialPaths(t, root, "example.com/m")
	if !seen["example.com/m/internal/b"] {
		t.Error("didn't follow an import that only a tagged-out file has")
	}
	if len(problems) != 3 {
		t.Fatalf("found %d problems, want the tagged-out dial, the cgo file's tls.Client and the pgconn import:\n%s",
			len(problems), strings.Join(problems, "\n"))
	}
}
