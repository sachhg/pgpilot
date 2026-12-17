package backend

import (
	"bufio"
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
	"net":                             {"Dial", "DialTimeout", "DialTCP", "DialIP", "DialUnix", "Dialer"},
	"crypto/tls":                      {"Dial", "DialWithDialer", "Dialer", "Client"},
	"database/sql":                    nil,
	"github.com/jackc/pgx/v5":         nil,
	"github.com/jackc/pgx/v5/pgconn":  nil,
	"github.com/jackc/pgx/v5/pgxpool": nil,
	"github.com/jackc/pgx/v5/stdlib":  nil,
	"github.com/lib/pq":               nil,
}

// TestEveryBackendDialGoesThroughDialer walks every package the pgpilot
// binary is built from and fails if any of them, other than dial.go, opens
// a connection on its own. A health check, lag probe, cancel request or
// failover redial that dialed Postgres directly would skip backend_tls, so
// it would quietly talk cleartext to a server that expects TLS, or skip the
// cert check. This is the test that catches it.
func TestEveryBackendDialGoesThroughDialer(t *testing.T) {
	root, module := moduleRoot(t)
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
		for _, imp := range bp.Imports {
			if imp == module || strings.HasPrefix(imp, module+"/") {
				queue = append(queue, imp)
			}
		}
		for _, name := range bp.GoFiles {
			path := filepath.Join(dir, name)
			rel, _ := filepath.Rel(root, path)
			if filepath.ToSlash(rel) == dialFile {
				continue
			}
			f, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			for _, bad := range dialsIn(fset, f) {
				t.Errorf("%s: %s opens a connection itself; dial backends through backend.Dialer so backend_tls applies", rel, bad)
			}
		}
	}
	// Make sure the walk really covered the packages that talk to backends.
	for _, want := range []string{"/internal/backend", "/internal/registry", "/internal/proxy", "/internal/pool"} {
		if !seen[module+want] {
			t.Errorf("the walk from cmd/pgpilot never reached %s", want)
		}
	}
}

// dialsIn returns the forbidden uses in f, each as "pkg.Name at line N".
func dialsIn(fset *token.FileSet, f *ast.File) []string {
	local := map[string]string{} // name in this file -> import path
	var out []string
	for _, imp := range f.Imports {
		path, _ := strconv.Unquote(imp.Path.Value)
		names, ok := forbidden[path]
		if !ok {
			continue
		}
		if names == nil {
			out = append(out, "importing "+path+" at "+fset.Position(imp.Pos()).String())
			continue
		}
		name := filepath.Base(path)
		if imp.Name != nil {
			name = imp.Name.Name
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
import _ "github.com/jackc/pgx/v5/pgconn"
`, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := dialsIn(fset, f); len(got) != 1 {
		t.Fatalf("found %v, want the pgconn import", got)
	}
}
