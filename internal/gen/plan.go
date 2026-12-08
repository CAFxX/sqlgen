package gen

import (
	"strings"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
	"github.com/CAFxX/sqlgen/internal/plan"
	"go.yaml.in/yaml/v3"
)

// The verification plan (internal/plan, checked by sqlgen-verify) renders every statement in the variants
// listed here. Its size is bounded per statement: the dimensions are varied one at a time from the base
// variant (every block off, all columns, the default sort, no cursor, every collection of planSliceLen
// items), except the optional blocks, whose combinations are all rendered up to planAllBlockCombos blocks.
const (
	// planSliceLen is the representative size of every 1D slice and tuple slice: two items, so the
	// separators between items are rendered too.
	planSliceLen = 2
	// planAllBlockCombos: a statement with at most this many {?Name: ...} blocks is rendered with every
	// combination of them (2^n - 1 variants besides the base); one with more is rendered with each block
	// alone, all of them, and all of them but one (2n + 1).
	planAllBlockCombos = 4
	// planMaxCandidates bounds the statements tried in a sqlgen.Query slot.
	planMaxCandidates = 8
)

func init() { plan.FromYAML = planFromYAML }

// planSpec is one combination of a statement's dynamic dimensions.
type planSpec struct {
	blocks  uint64
	colMask uint64 // the requested projection (0: every column), before the sort columns are added
	order   genrt.Order
	terms   []string // the order terms, for the label
	seek    bool
}

// planFromYAML builds the verification plan of a configuration file (see internal/plan).
func planFromYAML(file string, data []byte) (*plan.Plan, error) {
	cfg, err := parseConfig(file, data)
	if err != nil {
		return nil, err
	}
	if _, err := Generate(cfg); err != nil {
		return nil, err
	}
	dialect, _ := parseDialect(cfg.Dialect) // Generate validated it
	lines := statementLines(data)
	compiled := make([]*compiledStmt, len(cfg.Statements))
	for i, spec := range cfg.Statements {
		cs, _ := compileStatement(uint32(i+1), spec, stmtDialect{known: true, style: dialect, family: cfg.Dialect}) // Generate compiled it
		cs.Dollar = dialect == genrt.DialectDollar
		compiled[i] = cs
	}
	p := &plan.Plan{Dialect: cfg.Dialect}
	for i, cs := range compiled {
		p.Statements = append(p.Statements, planStatement(cs, cfg.Statements[i].SQL, lines[cs.Name], compiled, dialect))
	}
	return p, nil
}

// stmtLines is where a statement sits in its configuration file.
type stmtLines struct {
	name int // the line of its name: key
	sql  int // the line of the first character of its SQL
}

// statementLines maps each statement name to its lines in the configuration file (missing on a layout it
// does not recognise; ParseYAML has already accepted the file).
func statementLines(data []byte) map[string]stmtLines {
	out := map[string]stmtLines{}
	var doc yaml.Node
	if yaml.Unmarshal(data, &doc) != nil || len(doc.Content) == 0 {
		return out
	}
	root := doc.Content[0]
	for i := 0; i+1 < len(root.Content); i += 2 {
		if root.Content[i].Value != "statements" {
			continue
		}
		for _, item := range root.Content[i+1].Content {
			var name string
			var l stmtLines
			for j := 0; j+1 < len(item.Content); j += 2 {
				k, v := item.Content[j], item.Content[j+1]
				switch k.Value {
				case "name":
					name, l.name = v.Value, k.Line
				case "sql":
					l.sql = v.Line
					if v.Style&(yaml.LiteralStyle|yaml.FoldedStyle) != 0 {
						l.sql++ // a block scalar starts on the line after its indicator
					}
				}
			}
			out[name] = l
		}
	}
	return out
}

var verbNames = map[genrt.StmtVerb]string{
	genrt.VerbSelect: "select",
	genrt.VerbInsert: "insert",
	genrt.VerbUpdate: "update",
	genrt.VerbDelete: "delete",
}

func planStatement(cs *compiledStmt, rawSQL string, ln stmtLines, all []*compiledStmt, dialect genrt.Dialect) plan.Statement {
	st := plan.Statement{
		Name:      cs.Name,
		Kind:      string(cs.Kind),
		Verb:      verbNames[cs.StmtVerb],
		Returning: cs.HasReturning,
		Line:      ln.name,
		Seek:      cs.HasSeek,
		Calls:     cs.ChunkCalls,
	}
	for _, c := range cs.Cols {
		expr := ""
		if c.CondBlock == "" {
			expr = resultExpr(c)
		}
		st.Columns = append(st.Columns, plan.Column{Name: c.RawName, Expr: expr, GoType: c.GoType, Block: c.CondBlock})
	}
	for _, oc := range cs.OrderCols {
		st.Order = append(st.Order, oc.ColIdx)
	}
	desc := blockDescriptor(cs, &cs.Root, true)
	var subs []composedQuery
	for _, c := range candidates(cs, all) {
		if q, ok := composeBase(c, all, dialect, true); ok {
			subs = append(subs, q)
		}
	}
	seen := map[string]bool{}
	for _, sp := range planSpecs(cs) {
		v := plan.Variant{Label: planLabel(cs, sp), Line: variantLine(cs, sp.blocks, rawSQL, ln.sql), Columns: variantColumns(cs, sp)}
		in := genrt.RenderInput{ColMask: effectiveColMask(cs, sp.colMask), FlagMask: sp.blocks, OrderSpec: sp.order, HasSeek: sp.seek}
		in.SliceLens = repeatInt(planSliceLen, cs.TotalSlices)
		in.TupleLens = repeatInt(planSliceLen, cs.TotalTuples)
		if cs.TotalSubs == 0 {
			v.Renders = []plan.Render{renderPlan(cs, desc, in, nil, dialect, nil)}
		} else {
			for _, q := range subs {
				v.Renders = append(v.Renders, renderPlan(cs, desc, in, &q, dialect, nil))
			}
		}
		key := v.Label
		if len(v.Renders) > 0 {
			key = v.Renders[0].SQL
		}
		if seen[key] { // a combination that renders like an earlier one adds nothing
			continue
		}
		seen[key] = true
		st.Variants = append(st.Variants, v)
	}
	// Each condition of the statement: its base variant with the condition's computed column, rendered as the
	// statement sends it when a pipeline uses the condition, so that the server prepares (and type-checks)
	// the condition's SQL against the statement's tables.
	for i := range cs.Conds {
		cc := &cs.Conds[i]
		sp := planSpec{}
		v := plan.Variant{Label: "cond " + cc.Name, Line: ln.name, Columns: variantColumns(cs, sp), Hidden: 1}
		in := genrt.RenderInput{ColMask: effectiveColMask(cs, sp.colMask)}
		in.SliceLens = repeatInt(planSliceLen, cs.TotalSlices)
		in.TupleLens = repeatInt(planSliceLen, cs.TotalTuples)
		if cs.TotalSubs == 0 {
			v.Renders = []plan.Render{renderPlan(cs, desc, in, nil, dialect, cc)}
		} else {
			for _, q := range subs {
				v.Renders = append(v.Renders, renderPlan(cs, desc, in, &q, dialect, cc))
			}
		}
		st.Variants = append(st.Variants, v)
	}
	return st
}

func repeatInt(v, n int) []int {
	if n == 0 {
		return nil
	}
	out := make([]int, n)
	for i := range out {
		out[i] = v
	}
	return out
}

// planSpecs lists the combinations a statement is rendered in, the base one first (see the constants).
func planSpecs(cs *compiledStmt) []planSpec {
	specs := []planSpec{{}}
	n := len(cs.Blocks)
	all := uint64(1)<<uint(n) - 1
	if n <= planAllBlockCombos {
		for m := uint64(1); m <= all; m++ {
			specs = append(specs, planSpec{blocks: m})
		}
	} else {
		for i := range n {
			specs = append(specs, planSpec{blocks: 1 << uint(i)})
		}
		specs = append(specs, planSpec{blocks: all})
		for i := range n {
			specs = append(specs, planSpec{blocks: all &^ (1 << uint(i))})
		}
	}
	if cs.SelectCols {
		for i := range cs.UncondCols {
			specs = append(specs, planSpec{colMask: 1 << uint(i)})
		}
	}
	var asc, desc, mixed []uint8
	var ascT, descT, mixedT []string
	if cs.HasOrder {
		for i, oc := range cs.OrderCols {
			specs = append(specs, planSpec{order: genrt.PackOrder(len(cs.OrderCols), genrt.Asc(uint8(i))), terms: []string{oc.RawRef + " ASC"}})
			asc = append(asc, genrt.Asc(uint8(i)))
			ascT = append(ascT, oc.RawRef+" ASC")
			desc = append(desc, genrt.Desc(uint8(i)))
			descT = append(descT, oc.RawRef+" DESC")
			if i%2 == 0 {
				mixed, mixedT = append(mixed, genrt.Asc(uint8(i))), append(mixedT, oc.RawRef+" ASC")
			} else {
				mixed, mixedT = append(mixed, genrt.Desc(uint8(i))), append(mixedT, oc.RawRef+" DESC")
			}
		}
		specs = append(specs,
			planSpec{order: genrt.PackOrder(len(cs.OrderCols), asc...), terms: ascT},
			planSpec{order: genrt.PackOrder(len(cs.OrderCols), desc...), terms: descT},
			planSpec{order: genrt.PackOrder(len(cs.OrderCols), mixed...), terms: mixedT})
	}
	if cs.HasSeek {
		if n := len(cs.OrderCols); n > 1 { // the tie-breaker alone: the one-column cursor
			specs = append(specs, planSpec{seek: true, order: genrt.PackOrder(n, genrt.Asc(uint8(n-1))), terms: []string{cs.OrderCols[n-1].RawRef + " ASC"}})
		}
		specs = append(specs,
			planSpec{seek: true},
			planSpec{seek: true, order: genrt.PackOrder(len(cs.OrderCols), asc...), terms: ascT},
			planSpec{seek: true, order: genrt.PackOrder(len(cs.OrderCols), desc...), terms: descT},
			planSpec{seek: true, order: genrt.PackOrder(len(cs.OrderCols), mixed...), terms: mixedT})
	}
	if n > 0 && (cs.SelectCols || cs.HasOrder) {
		// every dimension at once: all blocks, the narrowest projection, a mixed sort, a cursor
		sp := planSpec{blocks: all, seek: cs.HasSeek}
		if cs.SelectCols {
			sp.colMask = 1
		}
		if cs.HasOrder {
			sp.order, sp.terms = genrt.PackOrder(len(cs.OrderCols), mixed...), mixedT
		}
		specs = append(specs, sp)
	}
	return specs
}

// effectiveColMask is the projection mask the generated code renders for a requested one: the forced
// columns (cs.ForcedCols) join any non-zero mask, and a mask of every column is the canonical 0.
func effectiveColMask(cs *compiledStmt, requested uint64) uint64 {
	if !cs.SelectCols || requested == 0 {
		return 0
	}
	all := ^uint64(0) >> uint(64-len(cs.UncondCols)) // a projection has 2 to 64 columns
	m := (requested | cs.ForcedCols) & all
	if m == all {
		return 0
	}
	return m
}

// variantColumns lists the cs.Cols indexes a variant returns, as the generated code scans them.
func variantColumns(cs *compiledStmt, sp planSpec) []int {
	mask := effectiveColMask(cs, sp.colMask)
	var out []int
	for i, c := range cs.Cols {
		if c.CondBlock == "" {
			if mask == 0 || mask&(1<<uint(c.UncondIdx)) != 0 {
				out = append(out, i)
			}
			continue
		}
		for _, f := range cs.Blocks {
			if f.Name == c.CondBlock && sp.blocks&(1<<f.Bit) != 0 {
				out = append(out, i)
			}
		}
	}
	return out
}

func planLabel(cs *compiledStmt, sp planSpec) string {
	var parts []string
	if sp.blocks != 0 {
		var names []string
		for _, f := range cs.Blocks {
			if sp.blocks&(1<<f.Bit) != 0 {
				names = append(names, f.Name)
			}
		}
		parts = append(parts, "blocks "+strings.Join(names, "+"))
	}
	if sp.colMask != 0 {
		var names []string
		for _, c := range cs.UncondCols {
			if sp.colMask&(1<<uint(c.UncondIdx)) != 0 {
				names = append(names, c.RawName)
			}
		}
		parts = append(parts, "columns "+strings.Join(names, ","))
	}
	if len(sp.terms) > 0 {
		parts = append(parts, "order "+strings.Join(sp.terms, ", "))
	}
	if sp.seek {
		parts = append(parts, "seek")
	}
	if len(parts) == 0 {
		return "base"
	}
	return strings.Join(parts, "; ")
}

// variantLine is the line of the first enabled block of a variant, else the first line of the SQL.
func variantLine(cs *compiledStmt, blocks uint64, rawSQL string, sqlLine int) int {
	if sqlLine == 0 {
		return 0
	}
	for _, f := range cs.Blocks {
		if blocks&(1<<f.Bit) == 0 {
			continue
		}
		if i := strings.Index(rawSQL, "{?"+f.Name+":"); i >= 0 {
			return sqlLine + strings.Count(rawSQL[:i], "\n")
		}
	}
	return sqlLine
}

// candidates lists the statements whose queries are tried in the sqlgen.Query slots of cs: every other
// statement with a Query constructor, subquery statements first.
func candidates(cs *compiledStmt, all []*compiledStmt) []*compiledStmt {
	if cs.TotalSubs == 0 {
		return nil
	}
	var subs, sels []*compiledStmt
	for _, c := range all {
		switch {
		case c == cs:
		case c.Kind == KindSubquery:
			subs = append(subs, c)
		case c.Kind != KindExec && c.StmtVerb == genrt.VerbSelect:
			sels = append(sels, c)
		}
	}
	out := append(subs, sels...)
	if len(out) > planMaxCandidates {
		out = out[:planMaxCandidates]
	}
	return out
}

// composedQuery is the base query of a statement, ready to fill a sqlgen.Query slot.
type composedQuery struct {
	q    sqlgen.Query
	args []plan.Arg
	name string // the statement, with what fills its own slots: "Outer(Inner)"
}

// composeBase makes the base query of c (every block off, collections of planSliceLen items). When nest is
// set, c's own sqlgen.Query slots get the first candidate of c that has none; one without such a candidate
// cannot be composed (ok false), and neither can a statement with slots when nest is not set.
func composeBase(c *compiledStmt, all []*compiledStmt, dialect genrt.Dialect, nest bool) (composedQuery, bool) {
	in := genrt.RenderInput{SliceLens: repeatInt(planSliceLen, c.TotalSlices), TupleLens: repeatInt(planSliceLen, c.TotalTuples)}
	cq := composedQuery{name: c.Name}
	var innerArgs []plan.Arg
	if c.TotalSubs > 0 {
		if !nest {
			return cq, false
		}
		found := false
		for _, inner := range candidates(c, all) {
			if iq, ok := composeBase(inner, all, dialect, false); ok {
				for range c.TotalSubs {
					in.Subs = append(in.Subs, iq.q)
				}
				innerArgs, cq.name, found = iq.args, c.Name+"("+iq.name+")", true
				break
			}
		}
		if !found {
			return cq, false
		}
	}
	cq.q = genrt.NewQuery(blockDescriptor(c, &c.Root, true), in, nil, nil)
	cq.args = planArgs(c, &c.Root, in, innerArgs, dialect)
	return cq, true
}

// renderPlan renders cs (descriptor desc) with in, composing sub (if not nil) into every sqlgen.Query slot,
// and lists the Go type bound to each placeholder in the order the generated code binds them.
func renderPlan(cs *compiledStmt, desc *genrt.QueryDescriptor, in genrt.RenderInput, sub *composedQuery, dialect genrt.Dialect, cond *compiledCond) plan.Render {
	var r plan.Render
	var subArgs []plan.Arg
	if sub != nil {
		subArgs = sub.args
		for range cs.TotalSubs {
			in.Subs = append(in.Subs, sub.q)
			r.Composed = append(r.Composed, sub.name)
		}
	}
	r.Args = planArgs(cs, &cs.Root, in, subArgs, dialect)
	if cond == nil {
		r.SQL = genrt.BuildComposedSQL(desc, &in, dialect)
		return r
	}
	// The condition's column and its arguments, where the sequential path puts them.
	pred := genrt.ColPred{SQL: cond.Marked}
	for _, a := range cond.Args {
		p := cond.Params[a]
		pred.Args = append(pred.Args, plan.Arg{Name: ":" + p.RawName, GoType: p.GoType})
	}
	in.ColPreds = []genrt.ColPred{pred}
	own := make([]any, len(r.Args))
	for i, a := range r.Args {
		own[i] = a
	}
	var args []any
	r.SQL, args = genrt.RenderWithCondColumns(desc, &in, dialect, own)
	r.Args = make([]plan.Arg, len(args))
	for i, a := range args {
		r.Args[i] = a.(plan.Arg)
	}
	return r
}

// planArgs mirrors emitSlotArgExpansion: the Go type of every bound value of blk, in binding order.
func planArgs(cs *compiledStmt, blk *parsedBlock, in genrt.RenderInput, subArgs []plan.Arg, dialect genrt.Dialect) []plan.Arg {
	var out []plan.Arg
	for _, sl := range blk.Slots {
		switch sl.Kind {
		case genrt.SlotScalar:
			p := cs.Params[sl.ParamIdx]
			out = append(out, plan.Arg{Name: ":" + p.RawName, GoType: p.GoType})
		case genrt.SlotSlice:
			p := cs.Params[sl.ParamIdx]
			for range planSliceLen {
				out = append(out, plan.Arg{Name: ":" + p.RawName, GoType: p.ElemGoType})
			}
		case genrt.SlotTupleSlice:
			p := cs.Params[sl.ParamIdx]
			for range planSliceLen {
				for _, f := range sl.Tuple.Fields {
					out = append(out, plan.Arg{Name: ":" + p.RawName + "." + f.FieldName, GoType: f.GoType})
				}
			}
		case genrt.SlotQuery:
			out = append(out, subArgs...)
		case genrt.SlotSeek:
			if in.HasSeek {
				vals := make([]any, len(cs.OrderCols))
				for i, oc := range cs.OrderCols {
					vals[i] = plan.Arg{Name: "seek " + oc.RawRef, GoType: oc.GoType}
				}
				names := make([]string, len(cs.OrderCols))
				for i, oc := range cs.OrderCols {
					names[i] = oc.RawRef
				}
				var dst []any
				// The cursor is built under the order it is used with, so this cannot fail.
				if err := genrt.AppendSeekArgs(&dst, dialect, cs.Name, "seek", "order", names, in.OrderSpec, genrt.NewSeek(in.OrderSpec, vals)); err != nil {
					panic("sqlgen: internal error: " + err.Error())
				}
				for _, v := range dst {
					out = append(out, v.(plan.Arg))
				}
			}
		case genrt.SlotOptBlock:
			if in.FlagMask&(1<<sl.FlagBit) != 0 {
				out = append(out, planArgs(cs, sl.Inner, in, subArgs, dialect)...)
			}
		}
	}
	return out
}
