package sqlgen

import (
	"fmt"
	"slices"
	"strings"
)

// checkPackageNames builds the package block of the generated file (every name the statements make it declare,
// and what declares it) and refuses a configuration for which the file would not compile: a name declared
// twice, or a type of the configuration spelled like one of the declarations. rowStructs and tupleStructs are
// the structs the file declares; rowOwner names the statement that first declared each row struct. It returns
// the option constructors of the optional blocks, which are part of that package block.
func checkPackageNames(stmts []*compiledStmt, rowStructs []string, rowOwner map[string]string, tupleStructs []string) ([]*blockOption, error) {
	generated := map[string]string{} // name -> the statement it is generated for
	for _, cs := range stmts {
		for _, n := range cs.generatedNames() {
			if owner, clash := generated[n]; clash && owner != cs.Name {
				return nil, inStatement(int(cs.ID-1), at(fmt.Errorf("sqlgen: statements %s and %s both generate the name %s; rename one of them", owner, cs.Name, n), "name"))
			}
			generated[n] = cs.Name
		}
	}
	taken := map[string]string{} // name -> what declares it
	for n := range reservedTypeNames {
		taken[n] = "a declaration of every generated file"
	}
	for n, owner := range generated {
		taken[n] = "a name generated for statement " + owner
	}
	for _, n := range rowStructs {
		if prev, clash := taken[n]; clash {
			i := slices.IndexFunc(stmts, func(cs *compiledStmt) bool { return cs.Name == rowOwner[n] })
			return nil, inStatement(i, at(fmt.Errorf("sqlgen: result_type %q collides with %s; rename the result_type", n, prev), "result_type"))
		}
		taken[n] = "the row struct of statement " + rowOwner[n]
	}
	for _, n := range tupleStructs {
		i := slices.IndexFunc(stmts, func(cs *compiledStmt) bool {
			return slices.ContainsFunc(cs.Params, func(p paramDef) bool { return p.Tuple != nil && p.Tuple.Name == n })
		})
		// The struct, and the pool of its chunk buffers: the one helper of a tuple struct that another
		// declaration can be spelled like.
		for _, d := range []string{n, lowerFirstIdent(n) + "ChunkPool"} {
			if prev, clash := taken[d]; clash {
				return nil, inStatement(i, at(fmt.Errorf("sqlgen: tuple struct %q collides with %s; rename the struct", n, prev), "sql"))
			}
		}
		taken[n] = "the tuple struct of statement " + stmts[i].Name
	}
	options, err := blockOptions(stmts, taken)
	if err != nil {
		return nil, err
	}
	// A package cannot hold two things of one name, so such a type can only resolve to the generated one: a
	// struct that contains itself, a function used as a type.
	for _, u := range declaredTypes(stmts) {
		name, _, _ := strings.Cut(strings.TrimLeft(u.goType, "[]*"), ".")
		if what, clash := taken[name]; clash {
			err := fmt.Errorf("sqlgen: statement %s: %s has type %q, and %s is also the name of %s; the generated file would resolve the type to its own declaration: rename one of the two", u.owner, u.role, u.goType, name, what)
			return nil, inStatement(u.index, at(err, u.at...))
		}
	}
	return options, nil
}

// renamePackageShadows renames (with the "Param" suffix of reservedParamNames' clashes) the parameters spelled
// like the package of a declared type, as `slog` is next to a slog.Level column: a function body that takes
// the parameter and names the type would find the parameter instead of the package.
func renamePackageShadows(stmts []*compiledStmt) {
	pkgs := map[string]bool{}
	for _, u := range declaredTypes(stmts) {
		for _, p := range qualifiedPackages(u.goType) {
			pkgs[p] = true
		}
	}
	// A condition's method takes its parameters but names no type in its body: only statements matter.
	for _, cs := range stmts {
		for i := range cs.Params {
			name := cs.Params[i].ParamName
			if !pkgs[name] {
				continue
			}
			for pkgs[name] || slices.ContainsFunc(cs.Params, func(o paramDef) bool { return o.ParamName == name }) {
				name += "Param"
			}
			cs.Params[i].ParamName = name
		}
	}
}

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
