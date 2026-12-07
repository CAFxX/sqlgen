package sqlgen

import "fmt"

// declaredType is a Go type written in the configuration, which the generated file copies verbatim. The types
// the generator writes itself (tuple slices, <Stmt>Order, <Stmt>Seek, runtime.Query) are not among them.
type declaredType struct {
	index  int    // the statement
	owner  string // the statement, with the condition when the type is declared in one
	role   string // what has the type: a column, a parameter or a tuple field
	goType string
	at     []any // where the type is declared
}

// declaredTypes lists the types written in the configuration, statement by statement.
func declaredTypes(stmts []*compiledStmt) []declaredType {
	var out []declaredType
	for i, s := range stmts {
		add := func(owner, role, goType string, at ...any) {
			out = append(out, declaredType{i, owner, role, goType, at})
		}
		param := func(owner string, p paramDef, at ...any) {
			if p.Kind == paramScalar || p.Kind == paramSlice {
				add(owner, fmt.Sprintf("parameter %q", p.RawName), p.GoType, at...)
			}
		}
		for _, p := range s.Params {
			param(s.Name, p, "sql")
			if p.Tuple == nil {
				continue
			}
			for _, f := range p.Tuple.Fields {
				add(s.Name, fmt.Sprintf("field %q of tuple struct %s", f.RawName, p.Tuple.Name), f.GoType, "sql")
			}
		}
		for _, c := range s.Cols {
			add(s.Name, fmt.Sprintf("column %q", c.RawName), c.GoType, "sql")
		}
		for j, cd := range s.Conds {
			for _, p := range cd.Params {
				param(fmt.Sprintf("%s: cond %q", s.Name, cd.Name), p, "conds", j, "sql")
			}
		}
	}
	return out
}
