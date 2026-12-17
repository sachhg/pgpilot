// Package pgtree has small helpers for walking pg_query parse trees, shared by
// the packages that read them (classify and detect).
package pgtree

import (
	"strings"

	pg "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Walk visits every pg.Node in root's parse tree, depth-first.
func Walk(n *pg.Node, visit func(*pg.Node)) {
	if n == nil {
		return
	}
	visit(n)
	walkChildren(n.ProtoReflect(), visit)
}

func walkChildren(m protoreflect.Message, visit func(*pg.Node)) {
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Kind() != protoreflect.MessageKind && fd.Kind() != protoreflect.GroupKind {
			return true
		}
		if fd.IsMap() {
			return true // the AST has no map fields
		}
		if fd.IsList() {
			list := v.List()
			for i := 0; i < list.Len(); i++ {
				visitMessage(list.Get(i).Message(), visit)
			}
			return true
		}
		visitMessage(v.Message(), visit)
		return true
	})
}

func visitMessage(m protoreflect.Message, visit func(*pg.Node)) {
	if node, ok := m.Interface().(*pg.Node); ok {
		Walk(node, visit)
		return
	}
	walkChildren(m, visit)
}

// FuncName returns a function call's unqualified name in lower case, or "" if
// it has none.
func FuncName(fc *pg.FuncCall) string {
	parts := fc.GetFuncname()
	if len(parts) == 0 {
		return ""
	}
	last := parts[len(parts)-1].GetString_()
	if last == nil {
		return ""
	}
	return strings.ToLower(last.GetSval())
}
