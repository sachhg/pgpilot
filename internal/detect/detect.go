// Package detect identifies the client features that make sharing a backend
// connection unsafe. Between transactions a connection goes back to the pool
// and the next client gets it, so anything that leaves session state on it
// would leak: a prepared statement, a temporary table, a LISTEN registration, a
// session-level GUC (SET or set_config), a session advisory lock, or a WITH
// HOLD cursor. pgpilot detects these with pg_query (the real PostgreSQL parser,
// never regex) and pins the session to its backend when it sees one.
package detect

import (
	"strings"

	pg "github.com/pganalyze/pg_query_go/v6"

	"github.com/sachhg/pgpilot/internal/pgtree"
)

// Feature is a client feature that breaks transaction pooling.
type Feature string

const (
	// FeaturePreparedStatement is a SQL-level PREPARE (protocol-level prepared
	// statements are detected separately, from the extended-protocol messages).
	FeaturePreparedStatement Feature = "prepared statement"
	// FeatureTempTable is CREATE TEMP/TEMPORARY TABLE.
	FeatureTempTable Feature = "temporary table"
	// FeatureListenNotify is LISTEN, NOTIFY, or UNLISTEN.
	FeatureListenNotify Feature = "LISTEN/NOTIFY"
	// FeatureSessionGUC is a session-level SET or RESET (SET LOCAL is safe), or
	// a set_config call that isn't provably transaction-local.
	FeatureSessionGUC Feature = "session GUC"
	// FeatureAdvisoryLock is a session-level advisory lock. The _xact_ variants
	// end with the transaction and are safe.
	FeatureAdvisoryLock Feature = "session advisory lock"
	// FeatureHoldCursor is a cursor declared WITH HOLD, which outlives its
	// transaction.
	FeatureHoldCursor Feature = "WITH HOLD cursor"
	// FeatureUnparseable is returned for SQL pgpilot cannot parse; it is treated
	// as breaking so an unrecognized statement never silently leaks state.
	FeatureUnparseable Feature = "unparseable statement"
)

// BreaksTxPooling reports the first feature in sql that makes transaction
// pooling unsafe, or ("", false) if the statement is safe to pool. sql is a
// simple-query string, which may contain multiple statements.
func BreaksTxPooling(sql string) (Feature, bool) {
	result, err := pg.Parse(sql)
	if err != nil {
		return FeatureUnparseable, true
	}
	return Statements(result.Stmts)
}

// Statements is BreaksTxPooling for statements that are already parsed.
func Statements(stmts []*pg.RawStmt) (Feature, bool) {
	for _, raw := range stmts {
		if f, ok := breakingStmt(raw.Stmt); ok {
			return f, true
		}
		if f, ok := breakingCall(raw.Stmt); ok {
			return f, true
		}
	}
	return "", false
}

// cursorOptHold is CURSOR_OPT_HOLD from PostgreSQL's parsenodes.h.
const cursorOptHold = 0x0020

func breakingStmt(n *pg.Node) (Feature, bool) {
	switch {
	case n.GetPrepareStmt() != nil:
		return FeaturePreparedStatement, true
	case n.GetListenStmt() != nil, n.GetNotifyStmt() != nil, n.GetUnlistenStmt() != nil:
		return FeatureListenNotify, true
	case n.GetCreateStmt() != nil:
		if isTemp(n.GetCreateStmt().GetRelation()) {
			return FeatureTempTable, true
		}
	case n.GetCreateTableAsStmt() != nil:
		if isTemp(n.GetCreateTableAsStmt().GetInto().GetRel()) {
			return FeatureTempTable, true
		}
	case n.GetSelectStmt() != nil:
		if isTemp(n.GetSelectStmt().GetIntoClause().GetRel()) {
			return FeatureTempTable, true
		}
	case n.GetDeclareCursorStmt() != nil:
		if n.GetDeclareCursorStmt().GetOptions()&cursorOptHold != 0 {
			return FeatureHoldCursor, true
		}
	case n.GetVariableSetStmt() != nil:
		// SET LOCAL is scoped to the current transaction and is safe; a plain
		// SET or RESET changes the connection's session state.
		if v := n.GetVariableSetStmt(); !v.IsLocal {
			return FeatureSessionGUC, true
		}
	}
	return "", false
}

func isTemp(rel *pg.RangeVar) bool {
	return rel != nil && rel.Relpersistence == "t"
}

// breakingCall finds a call anywhere in the statement to a built-in function
// that leaves session state behind: set_config with is_local not a literal
// true, or a session-level advisory lock. A user-defined function that does
// the same thing inside its body can't be seen from here.
func breakingCall(root *pg.Node) (Feature, bool) {
	var found Feature
	pgtree.Walk(root, func(n *pg.Node) {
		fc := n.GetFuncCall()
		if found != "" || fc == nil {
			return
		}
		switch pgtree.FuncName(fc) {
		case "set_config":
			if args := fc.GetArgs(); len(args) != 3 || !isTrueLiteral(args[2]) {
				found = FeatureSessionGUC
			}
		case "pg_advisory_lock", "pg_advisory_lock_shared",
			"pg_try_advisory_lock", "pg_try_advisory_lock_shared":
			found = FeatureAdvisoryLock
		}
	})
	return found, found != ""
}

// isTrueLiteral reports whether n is the constant true, written as true or as
// a string cast to boolean ('true'::bool, 't'::boolean, and so on).
func isTrueLiteral(n *pg.Node) bool {
	if c := n.GetAConst(); c != nil {
		return c.GetBoolval().GetBoolval()
	}
	tc := n.GetTypeCast()
	if tc == nil {
		return false
	}
	names := tc.GetTypeName().GetNames()
	if len(names) == 0 {
		return false
	}
	switch strings.ToLower(names[len(names)-1].GetString_().GetSval()) {
	case "bool", "boolean":
	default:
		return false
	}
	switch strings.ToLower(strings.TrimSpace(tc.GetArg().GetAConst().GetSval().GetSval())) {
	case "t", "true", "y", "yes", "on", "1":
		return true
	}
	return false
}
