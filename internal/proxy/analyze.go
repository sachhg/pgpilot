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
	// opaque is set when it runs code pgpilot can't see into: a DO block, a
	// procedure, or a function it doesn't know. Such code can PREPARE and
	// DEALLOCATE behind pgpilot's back.
	opaque bool
}

// or merges what two statements in one request do.
func (i sqlInfo) or(o sqlInfo) sqlInfo {
	if o.class == classify.Write {
		i.class = classify.Write
	}
	i.breaks = i.breaks || o.breaks
	i.setsCtx = i.setsCtx || o.setsCtx
	i.opaque = i.opaque || o.opaque
	return i
}

// analyzeSQL works out a statement's sqlInfo from one parse. A statement that
// leaves state behind routes as a write, since pinning only ever happens on
// the primary. An unparseable statement is assumed to do everything.
func analyzeSQL(sql string) sqlInfo {
	result, err := pg.Parse(sql)
	if err != nil {
		return sqlInfo{class: classify.Write, breaks: true, setsCtx: true, opaque: true}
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
			case n.GetDoStmt() != nil, n.GetCallStmt() != nil:
				info.opaque = true
			case n.GetFuncCall() != nil:
				fc := n.GetFuncCall()
				name := pgtree.FuncName(fc)
				if name == "set_config" {
					info.setsCtx = true
				}
				if !knownFunction(fc, name) {
					info.opaque = true
				}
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

// knownFunction reports whether fc is a built-in function that can't run SQL
// of its own. Anything else could be user code that does, so it counts as
// opaque. Being wrong here only costs a statement reset when the connection
// goes back to the pool.
func knownFunction(fc *pg.FuncCall, name string) bool {
	parts := fc.GetFuncname()
	if len(parts) > 1 {
		if s := parts[0].GetString_(); s == nil || s.GetSval() != "pg_catalog" {
			return false
		}
	}
	_, ok := builtinFuncs[name]
	return ok
}

// builtinFuncs are common built-in functions that don't run SQL.
var builtinFuncs = func() map[string]struct{} {
	m := map[string]struct{}{}
	for _, f := range []string{
		// aggregates and window functions
		"count", "sum", "avg", "min", "max", "bool_and", "bool_or", "every", "string_agg", "array_agg",
		"json_agg", "jsonb_agg", "json_object_agg", "jsonb_object_agg", "stddev", "stddev_pop", "stddev_samp",
		"variance", "var_pop", "var_samp", "percentile_cont", "percentile_disc", "mode", "bit_and", "bit_or",
		"row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile", "lag", "lead",
		"first_value", "last_value", "nth_value", "grouping",
		// conditionals and comparison
		"coalesce", "nullif", "greatest", "least", "num_nonnulls", "num_nulls",
		// strings
		"lower", "upper", "length", "char_length", "character_length", "octet_length", "bit_length",
		"substring", "substr", "trim", "btrim", "ltrim", "rtrim", "position", "strpos", "replace",
		"concat", "concat_ws", "format", "left", "right", "lpad", "rpad", "repeat", "reverse",
		"split_part", "string_to_array", "array_to_string", "initcap", "md5", "sha256", "encode",
		"decode", "regexp_replace", "regexp_match", "regexp_matches", "regexp_split_to_array",
		"regexp_split_to_table", "starts_with", "translate", "quote_ident", "quote_literal",
		"quote_nullable", "to_char", "to_number", "chr", "ascii", "overlay",
		// numbers
		"abs", "ceil", "ceiling", "floor", "round", "trunc", "mod", "power", "pow", "sqrt", "exp",
		"ln", "log", "sign", "div", "width_bucket",
		// dates and times
		"now", "current_timestamp", "current_date", "current_time", "localtimestamp", "localtime",
		"statement_timestamp", "transaction_timestamp", "date_trunc", "date_part", "extract",
		"age", "make_date", "make_time", "make_timestamp", "make_timestamptz", "make_interval",
		"to_timestamp", "to_date", "date_bin", "justify_days", "justify_hours", "justify_interval",
		"isfinite", "timezone",
		// json
		"to_json", "to_jsonb", "row_to_json", "json_build_object", "jsonb_build_object",
		"json_build_array", "jsonb_build_array", "json_object", "jsonb_object", "jsonb_set",
		"jsonb_insert", "jsonb_strip_nulls", "jsonb_pretty", "json_extract_path",
		"jsonb_extract_path", "json_extract_path_text", "jsonb_extract_path_text",
		"json_array_elements", "jsonb_array_elements", "json_array_elements_text",
		"jsonb_array_elements_text", "json_each", "jsonb_each", "json_each_text", "jsonb_each_text",
		"json_object_keys", "jsonb_object_keys", "json_array_length", "jsonb_array_length",
		"json_typeof", "jsonb_typeof", "jsonb_path_query", "jsonb_path_exists", "jsonb_path_match",
		"json_populate_record", "jsonb_populate_record", "json_to_record", "jsonb_to_record",
		// arrays and sets
		"array_length", "array_upper", "array_lower", "cardinality", "array_append", "array_prepend",
		"array_cat", "array_remove", "array_replace", "array_position", "array_positions",
		"unnest", "generate_series", "generate_subscripts", "array_dims", "array_ndims",
		// uuids and misc
		"gen_random_uuid", "uuid_generate_v4", "random", "nextval", "currval", "setval", "lastval",
		"clock_timestamp", "timeofday", "pg_sleep", "version", "current_database",
		"current_schema", "current_schemas", "current_user", "session_user", "current_setting",
		"set_config", "pg_backend_pid", "pg_current_wal_lsn", "pg_last_wal_replay_lsn",
		"pg_is_in_recovery", "pg_typeof", "txid_current", "pg_current_xact_id",
		"pg_advisory_xact_lock", "pg_try_advisory_xact_lock", "pg_advisory_lock",
		"pg_try_advisory_lock", "pg_advisory_unlock", "pg_advisory_unlock_all",
		"pg_notify", "to_tsvector", "to_tsquery", "plainto_tsquery", "websearch_to_tsquery",
		"ts_rank", "ts_headline", "setweight",
	} {
		m[f] = struct{}{}
	}
	return m
}()
