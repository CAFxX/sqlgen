package sqlgen

// Optional blocks {?Name: ...} are functional options of the generated methods.
//
// Every statement with blocks has its own option interface, <Stmt>Option, implemented by the values of the
// package-level constructors named like its blocks (Name(params of the block)) and, on a positional statement
// with a row projection, by its column mask <Stmt>Cols. Statements of one package that declare a block of the
// same name with the same parameters share one constructor. An option is a plain value (no closure): the
// generated method reads it with a type switch, so neither the options nor the variadic slice escape.

import (
	"bytes"
	"fmt"
	"math/bits"
	"slices"
	"strconv"
	"strings"
)

func (cs *compiledStmt) hasBlocks() bool { return len(cs.Blocks) > 0 }

// assignBlockParams gives every parameter used only inside optional blocks to the one block that uses it:
// its option carries the value. A parameter of two blocks would be stated twice by a caller passing both.
func (cs *compiledStmt) assignBlockParams() error {
	for i := range cs.Params {
		p := &cs.Params[i]
		if !p.InOptBlock {
			p.Block = -1
			continue
		}
		if bits.OnesCount64(p.blockSet) > 1 {
			var names []string
			for _, bl := range cs.Blocks {
				if p.blockSet&(1<<bl.Bit) != 0 {
					names = append(names, "{?"+bl.Name+": ...}")
				}
			}
			return fmt.Errorf("statement %s: parameter %q is used by the optional blocks %s and nowhere outside them; each block's option carries its own values, so give each block its own parameter name, or use the parameter outside the blocks", cs.Name, p.RawName, strings.Join(names, " and "))
		}
		p.Block = bits.TrailingZeros64(p.blockSet)
	}
	return nil
}

// requiredParams are the parameters of the generated methods' signatures: those no block owns.
func (cs *compiledStmt) requiredParams() []paramDef {
	out := make([]paramDef, 0, len(cs.Params))
	for _, p := range cs.Params {
		if p.Block < 0 {
			out = append(out, p)
		}
	}
	return out
}

// blockParams are the parameters the option of the block with the given bit carries, in the order the SQL
// first names them.
func (cs *compiledStmt) blockParams(bit uint8) []paramDef {
	var out []paramDef
	for _, p := range cs.Params {
		if p.Block == int(bit) {
			out = append(out, p)
		}
	}
	return out
}

// hasRequiredArgs: some required parameter is declared Arg[T], so the Pipeline method's required arguments
// differ from the other methods'.
func (cs *compiledStmt) hasRequiredArgs() bool {
	return slices.ContainsFunc(cs.Params, func(p paramDef) bool { return p.IsArg && p.Block < 0 })
}

// hasBlockArgs: some parameter of an optional block is declared Arg[T], so the Pipeline method takes
// <Stmt>PipelineOption, which also admits the forwarding constructors <Block>Arg.
func (cs *compiledStmt) hasBlockArgs() bool {
	return slices.ContainsFunc(cs.Params, func(p paramDef) bool { return p.IsArg && p.Block >= 0 })
}

func (cs *compiledStmt) optionType() string { return cs.Name + "Option" }

func (cs *compiledStmt) pipeOptionType() string {
	if cs.hasBlockArgs() {
		return cs.Name + "PipelineOption"
	}
	return cs.Name + "Option"
}

// colsAreOption: the row projection of the statement is passed as an option (a positional statement with
// optional blocks, which cannot have two variadic parameters).
func (cs *compiledStmt) colsAreOption() bool {
	return cs.SelectCols && !cs.StructArgs && cs.hasBlocks()
}

// colsAreVariadic: the row projection is the trailing variadic selectCols of a positional statement.
func (cs *compiledStmt) colsAreVariadic() bool {
	return cs.SelectCols && !cs.StructArgs && !cs.hasBlocks()
}

// paramsType is the type of the value p every generated function of the statement works on: the exported
// <Stmt>Params of a struct statement without blocks, otherwise the unexported params<Stmt>.
func (cs *compiledStmt) paramsType() string {
	if cs.StructArgs && !cs.hasBlocks() {
		return cs.Name + "Params"
	}
	return "params" + cs.Name
}

// structVar is the name of the params struct argument of a struct statement: p, or args when the statement
// has blocks (p is then the value built from args and the options).
func (cs *compiledStmt) structVar() string {
	if cs.hasBlocks() {
		return "args"
	}
	return "p"
}

// paramExpr is the expression of a required parameter inside a method that has not built p (a Stream method,
// or the caller's arguments).
func (cs *compiledStmt) paramExpr(p paramDef) string {
	if cs.StructArgs {
		return cs.structVar() + "." + p.FieldName
	}
	return p.ParamName
}

func blockCond(pVar string, bit uint8) string {
	return pVar + ".blocks&(1<<" + strconv.Itoa(int(bit)) + ") != 0"
}

// signature returns the parameter list (after ctx) of a method of the statement, and the arguments that
// forward it. pipeline is the Pipeline method, where a required Arg[T] parameter takes a runtime.Arg[T].
func (cs *compiledStmt) signature(pipeline bool) (sig, call string) {
	var sigs, calls []string
	add := func(s, c string) { sigs, calls = append(sigs, s), append(calls, c) }
	if cs.StructArgs {
		switch {
		case pipeline && cs.hasRequiredArgs():
			add("pa "+cs.Name+"PipelineParams", "pa")
		case cs.hasBlocks():
			add("args "+cs.Name+"Params", "args")
		default:
			add("p "+cs.Name+"Params", "p")
		}
	} else {
		for _, p := range cs.requiredParams() {
			t := p.GoType
			if pipeline && p.IsArg {
				t = "runtime.Arg[" + t + "]"
			}
			add(p.ParamName+" "+t, p.ParamName)
		}
		if cs.colsAreVariadic() {
			add(selectColsSig(cs), selectColsCall)
		}
	}
	if cs.hasBlocks() {
		t := cs.optionType()
		if pipeline {
			t = cs.pipeOptionType()
		}
		add("opts ..."+t, "opts...")
	}
	return strings.Join(sigs, ", "), strings.Join(calls, ", ")
}

// paramsLiteral is the composite literal of the params value built from the arguments of a method: the
// required parameters. pipeline leaves out the Arg[T] ones, which only matter to the expansion.
func (cs *compiledStmt) paramsLiteral(pipeline bool) string {
	var fields []string
	if cs.StructArgs {
		src := cs.structVar()
		if pipeline && cs.hasRequiredArgs() {
			for _, p := range cs.requiredParams() {
				if !p.IsArg {
					fields = append(fields, p.FieldName+": pa."+p.FieldName)
				}
			}
			if cs.SelectCols {
				fields = append(fields, "SelectCols: pa.SelectCols")
			}
			if !cs.hasBlocks() {
				return cs.paramsType() + "{" + joinFields(fields) + "}"
			}
			return cs.paramsType() + "{" + cs.Name + "Params: " + cs.Name + "Params{" + joinFields(fields) + "}}"
		}
		return cs.paramsType() + "{" + cs.Name + "Params: " + src + "}"
	}
	for _, p := range cs.requiredParams() {
		if !pipeline || !p.IsArg {
			fields = append(fields, p.FieldName+": "+p.ParamName)
		}
	}
	if cs.colsAreVariadic() {
		fields = append(fields, "SelectCols: rt.OrCols(selectCols)")
	}
	return cs.paramsType() + "{" + joinFields(fields) + "}"
}

func joinFields(fields []string) string {
	if len(fields) == 0 {
		return ""
	}
	return "\n" + strings.Join(fields, ",\n") + ",\n"
}

// emitOptionsInit declares p (and, with pipeline options that can forward values, bfwd) and optErr from the
// arguments and the options of a method of a statement with blocks. onErr, when not empty, is the body that
// returns the error. It writes nothing for a statement without blocks.
func emitOptionsInit(b *bytes.Buffer, cs *compiledStmt, indent string, pipeline bool, onErr string) {
	if !cs.hasBlocks() {
		return
	}
	lhs, fn := "p, optErr", "newParams"+cs.Name
	if pipeline && cs.hasBlockArgs() {
		lhs, fn = "p, bfwd, optErr", "newPipelineParams"+cs.Name
	}
	fmt.Fprintf(b, "%s%s := %s(%s, opts)\n", indent, lhs, fn, cs.paramsLiteral(pipeline))
	if onErr != "" {
		fmt.Fprintf(b, "%sif optErr != nil {\n%s\t%s\n%s}\n", indent, indent, onErr, indent)
	}
}

// emitOptionTypes emits the option interfaces of a statement with blocks and the functions that apply the
// options of a call to its params value.
func emitOptionTypes(b *bytes.Buffer, cs *compiledStmt) {
	if !cs.hasBlocks() {
		return
	}
	names := make([]string, len(cs.Blocks))
	for i, bl := range cs.Blocks {
		names[i] = bl.Name
	}
	also := ""
	if cs.colsAreOption() {
		also = ", and " + cs.Name + "Cols, the columns to return (OR-ed when passed more than once; none returns all)"
	}
	opt := cs.optionType()
	fmt.Fprintf(b, "// %s is an option of %s: it switches on one optional block of its SQL, with the block's values.\n", opt, cs.Name)
	fmt.Fprintf(b, "// Its values are made by %s%s. A block without its option is\n// off. Passing a block twice, or a nil option, fails the call with runtime.ErrInvalidArgument.\n", strings.Join(names, ", "), also)
	fmt.Fprintf(b, "type %s interface {\n", opt)
	if cs.hasBlockArgs() {
		fmt.Fprintf(b, "\t%s\n", cs.pipeOptionType())
	}
	fmt.Fprintf(b, "\tis%s()\n}\n\n", opt)
	if cs.hasBlockArgs() {
		pt := cs.pipeOptionType()
		fmt.Fprintf(b, "// %s is an option of the Pipeline method of %s: every %s, and the <Block>Arg\n// constructors, which take values forwarded from earlier operations of the pipeline.\n", pt, cs.Name, opt)
		fmt.Fprintf(b, "type %s interface {\n\tis%s()\n}\n\n", pt, pt)
	}
	if cs.colsAreOption() {
		fmt.Fprintf(b, "func (%sCols) is%s() {}\n", cs.Name, opt)
		if cs.hasBlockArgs() {
			fmt.Fprintf(b, "func (%sCols) is%s() {}\n", cs.Name, cs.pipeOptionType())
		}
		b.WriteString("\n")
	}
	emitApplyOptions(b, cs, false)
	if cs.hasBlockArgs() {
		fmt.Fprintf(b, "// forwarded%s holds the Arg[T] values of the blocks of a pipeline operation of %s.\n", cs.Name, cs.Name)
		fmt.Fprintf(b, "type forwarded%s struct {\n", cs.Name)
		for _, p := range cs.Params {
			if p.IsArg && p.Block >= 0 {
				fmt.Fprintf(b, "\t%s runtime.Arg[%s]\n", p.FieldName, p.GoType)
			}
		}
		b.WriteString("}\n\n")
		emitApplyOptions(b, cs, true)
	}
}

// emitApplyOptions emits newParams<Stmt> (or, with pipeline, newPipelineParams<Stmt>): p with the options
// of a call applied.
func emitApplyOptions(b *bytes.Buffer, cs *compiledStmt, pipeline bool) {
	name, optType := "newParams"+cs.Name, cs.optionType()
	results, retOK, retErr := "("+cs.paramsType()+", error)", "p, nil", "p, "
	if pipeline {
		name, optType = "newPipelineParams"+cs.Name, cs.pipeOptionType()
		results, retOK, retErr = "("+cs.paramsType()+", forwarded"+cs.Name+", error)", "p, f_, nil", "p, f_, "
	}
	var cases bytes.Buffer
	usesValue := false
	for _, bl := range cs.Blocks {
		params := cs.blockParams(bl.Bit)
		hasArg := slices.ContainsFunc(params, func(p paramDef) bool { return p.IsArg })
		variants := []bool{false}
		if pipeline && hasArg {
			variants = append(variants, true)
		}
		for _, forwarding := range variants {
			typ := "block_" + bl.Name
			if forwarding {
				typ += "Arg"
			}
			fmt.Fprintf(&cases, "\t\tcase %s:\n", typ)
			fmt.Fprintf(&cases, "\t\t\tif %s {\n\t\t\t\treturn %srt.ArgumentError(%q, %q, \"option passed twice\")\n\t\t\t}\n", blockCond("p", bl.Bit), retErr, cs.qualName(), bl.Name)
			fmt.Fprintf(&cases, "\t\t\tp.blocks |= 1 << %d\n", bl.Bit)
			names := optionArgNames(params)
			for i, p := range params {
				usesValue = true
				field := optionField(names[i])
				switch {
				case forwarding && p.IsArg:
					fmt.Fprintf(&cases, "\t\t\tf_.%s = o_.%s\n", p.FieldName, field)
				case pipeline && p.IsArg:
					fmt.Fprintf(&cases, "\t\t\tp.%s = o_.%s\n\t\t\tf_.%s = runtime.Val(o_.%s)\n", p.FieldName, field, p.FieldName, field)
				default:
					fmt.Fprintf(&cases, "\t\t\tp.%s = o_.%s\n", p.FieldName, field)
				}
			}
		}
	}
	if cs.colsAreOption() {
		usesValue = true
		fmt.Fprintf(&cases, "\t\tcase %sCols:\n\t\t\tif err := rt.CheckCols(%q, uint64(o_), uint64(%sColsAll)); err != nil {\n\t\t\t\treturn %serr\n\t\t\t}\n\t\t\tp.SelectCols |= o_\n", cs.Name, cs.qualName(), cs.Name, retErr)
	}
	fmt.Fprintf(b, "// %s returns p with the options of a call of %s applied.\n", name, cs.Name)
	fmt.Fprintf(b, "func %s(p %s, opts []%s) %s {\n", name, cs.paramsType(), optType, results)
	if pipeline {
		fmt.Fprintf(b, "\tvar f_ forwarded%s\n", cs.Name)
	}
	b.WriteString("\tfor _, opt_ := range opts {\n")
	if usesValue {
		b.WriteString("\t\tswitch o_ := opt_.(type) {\n")
	} else {
		b.WriteString("\t\tswitch opt_.(type) {\n")
	}
	b.Write(cases.Bytes())
	fmt.Fprintf(b, "\t\tdefault:\n\t\t\treturn %srt.ArgumentError(%q, \"opts\", \"nil option, or a value no option constructor of this package made\")\n", retErr, cs.qualName())
	fmt.Fprintf(b, "\t\t}\n\t}\n\treturn %s\n}\n\n", retOK)
}

// optionArgNames are the Go names of the parameters of a block's option, in order and distinct. They depend on
// nothing of the statement, so statements that share a constructor agree on them.
func optionArgNames(params []paramDef) []string {
	names := make([]string, len(params))
	for i, p := range params {
		name := toGoParamName(p.RawName)
		for slices.Contains(names[:i], name) {
			name += "Param"
		}
		names[i] = name
	}
	return names
}

// optionField is the field of an option's value type that holds the parameter of that name. The underscore
// keeps it apart from the marker methods of the type, whatever the parameter is called.
func optionField(name string) string { return name + "_" }

// blockOption is the constructor of one block name of a package, shared by the statements that declare it.
type blockOption struct {
	name   string
	params []paramDef // of the first statement that declares the block
	stmts  []*compiledStmt
}

func (o *blockOption) hasArgs() bool {
	return slices.ContainsFunc(o.params, func(p paramDef) bool { return p.IsArg })
}

// optionSignature spells the parameters of a block's option, for comparing and for diagnostics.
func optionSignature(params []paramDef) string {
	names := optionArgNames(params)
	parts := make([]string, len(params))
	for i, p := range params {
		t := p.GoType
		if p.IsArg {
			t = "Arg[" + t + "]"
		}
		parts[i] = names[i] + " " + t
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// blockOptions collects the option constructors of a package and checks that each name means one signature
// and collides with no other package-level identifier of the generated file. rowStructs and tupleStructs are
// the names of the result types and tuple structs the file declares.
func blockOptions(stmts []*compiledStmt, rowStructs, tupleStructs []string) ([]*blockOption, error) {
	byName := map[string]*blockOption{}
	var out []*blockOption
	for i, cs := range stmts {
		for _, bl := range cs.Blocks {
			params := cs.blockParams(bl.Bit)
			o := byName[bl.Name]
			if o == nil {
				o = &blockOption{name: bl.Name, params: params}
				byName[bl.Name] = o
				out = append(out, o)
			} else if have, want := optionSignature(o.params), optionSignature(params); have != want {
				return nil, inStatement(i, at(fmt.Errorf("sqlgen: optional block {?%s: ...} has different parameters in two statements: %s in statement %s, %s in statement %s; statements of one package that declare the same block name share its option constructor, so the parameter names, types and Arg[...] must match: rename one of the blocks",
					bl.Name, have, o.stmts[0].Name, want, cs.Name), "sql"))
			}
			o.stmts = append(o.stmts, cs)
		}
	}

	taken := map[string]string{}
	for n := range reservedTypeNames {
		taken[n] = "a declaration of every generated file"
	}
	for _, n := range rowStructs {
		taken[n] = "a result_type or row struct"
	}
	for _, n := range tupleStructs {
		taken[n] = "a tuple struct"
	}
	for _, cs := range stmts {
		for _, n := range cs.generatedNames() {
			taken[n] = "a name generated for statement " + cs.Name
		}
	}
	for _, o := range out {
		names := []string{o.name}
		if o.hasArgs() {
			names = append(names, o.name+"Arg")
		}
		for _, n := range names {
			where := fmt.Sprintf("the option constructor %s of the optional block {?%s: ...} of statement %s", n, o.name, o.stmts[0].Name)
			if prev, clash := taken[n]; clash {
				err := fmt.Errorf("sqlgen: %s collides with %s; rename the block", where, prev)
				return nil, inStatement(int(o.stmts[0].ID-1), at(err, "sql"))
			}
			taken[n] = where
		}
	}
	return out, nil
}

// emitBlockOption emits the value type and the constructor(s) of a block name.
func emitBlockOption(b *bytes.Buffer, o *blockOption) {
	users := make([]string, len(o.stmts))
	for i, cs := range o.stmts {
		users[i] = cs.Name
	}
	variants := []bool{false}
	if o.hasArgs() {
		variants = append(variants, true)
	}
	for _, forwarding := range variants {
		name := o.name
		if forwarding {
			name += "Arg"
		}
		typ := "block_" + name
		var fields, sig, lit []string
		names := optionArgNames(o.params)
		for i, p := range o.params {
			n, t := names[i], p.GoType
			field := optionField(n)
			if forwarding && p.IsArg {
				t = "runtime.Arg[" + t + "]"
			}
			fields = append(fields, field+" "+t)
			sig = append(sig, n+" "+t)
			lit = append(lit, field+": "+n)
		}
		fmt.Fprintf(b, "type %s struct {\n", typ)
		for _, f := range fields {
			fmt.Fprintf(b, "\t%s\n", f)
		}
		b.WriteString("}\n\n")

		var ifaces []string
		for _, cs := range o.stmts {
			if forwarding {
				ifaces = append(ifaces, cs.pipeOptionType())
			} else {
				ifaces = append(ifaces, cs.optionType())
			}
		}
		ret := ifaces[0]
		if len(ifaces) > 1 {
			ret = "interface {\n" + strings.Join(ifaces, "\n") + "\n}"
		}
		if forwarding {
			fmt.Fprintf(b, "// %s is %s for the Pipeline method: an Arg[T] parameter takes a runtime.Arg[T], a value\n// (runtime.Val, or runtime.Null for SQL NULL) or one forwarded from an earlier operation of the pipeline. An\n// unset Arg fails the pipeline.\n", name, o.name)
		} else {
			fmt.Fprintf(b, "// %s switches on the optional block {?%s: ...} of %s.\n", name, o.name, strings.Join(users, ", "))
		}
		fmt.Fprintf(b, "func %s(%s) %s {\n\treturn %s{%s}\n}\n\n", name, strings.Join(sig, ", "), ret, typ, strings.Join(lit, ", "))
		for _, cs := range o.stmts {
			if !forwarding {
				fmt.Fprintf(b, "func (%s) is%s() {}\n", typ, cs.optionType())
			}
			if cs.hasBlockArgs() {
				fmt.Fprintf(b, "func (%s) is%s() {}\n", typ, cs.pipeOptionType())
			}
		}
		b.WriteString("\n")
	}
}
