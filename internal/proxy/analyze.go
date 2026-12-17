package proxy

import (
	pg "github.com/pganalyze/pg_query_go/v6"

	"github.com/sachhg/pgpilot/internal/classify"
	"github.com/sachhg/pgpilot/internal/detect"
	"github.com/sachhg/pgpilot/internal/pgtree"
)

// sqlInfo is what pgpilot needs to know about a statement before it runs.
type sqlInfo struct {
	class classify.Class
	// breaks is set when it leaves session state behind, so the session pins.
	breaks bool
	// setsCtx is set when it can change how later statements in the same
	// transaction resolve names: SET, SET LOCAL, RESET, set_config.
	setsCtx bool
}

// or merges what two statements in one request do.
func (i sqlInfo) or(o sqlInfo) sqlInfo {
	if o.class == classify.Write {
		i.class = classify.Write
	}
	i.breaks = i.breaks || o.breaks
	i.setsCtx = i.setsCtx || o.setsCtx
	return i
}

// analyzeSQL works out a statement's sqlInfo from one parse. A statement that
// leaves state behind routes as a write, since pinning only ever happens on
// the primary. An unparseable statement is assumed to do everything.
func analyzeSQL(sql string) sqlInfo {
	result, err := pg.Parse(sql)
	if err != nil {
		return sqlInfo{class: classify.Write, breaks: true, setsCtx: true}
	}
	var info sqlInfo
	if _, breaks := detect.Statements(result.Stmts); breaks {
		info.class, info.breaks = classify.Write, true
	} else {
		info.class = classify.Statements(result.Stmts)
	}
	for _, raw := range result.Stmts {
		pgtree.Walk(raw.Stmt, func(n *pg.Node) {
			switch {
			case n.GetVariableSetStmt() != nil:
				info.setsCtx = true
			case n.GetFuncCall() != nil && pgtree.FuncName(n.GetFuncCall()) == "set_config":
				info.setsCtx = true
			}
		})
	}
	return info
}

// classifySQL returns where a statement may run and whether it leaves session
// state behind.
func classifySQL(sql string) (classify.Class, bool) {
	i := analyzeSQL(sql)
	return i.class, i.breaks
}
