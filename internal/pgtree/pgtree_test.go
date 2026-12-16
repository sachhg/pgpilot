package pgtree_test

import (
	"testing"

	pg "github.com/pganalyze/pg_query_go/v6"

	"github.com/sachhg/pgpilot/internal/pgtree"
)

func TestWalkFindsNestedFunctionCalls(t *testing.T) {
	res, err := pg.Parse("SELECT a FROM t WHERE b = (SELECT pg_catalog.Set_Config('x', 'y', false))")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	pgtree.Walk(res.Stmts[0].Stmt, func(n *pg.Node) {
		if fc := n.GetFuncCall(); fc != nil {
			names = append(names, pgtree.FuncName(fc))
		}
	})
	if len(names) != 1 || names[0] != "set_config" {
		t.Errorf("found %q, want the schema-qualified call as set_config", names)
	}
}
