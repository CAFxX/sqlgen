package verify

import (
	"context"
	"fmt"
	"strings"

	"github.com/CAFxX/sqlgen/internal/plan"
)

// nullability of a result column.
type nullability uint8

const (
	nullUnknown nullability = iota // an expression the engine does not judge
	nullable
	notNull
)

// origin is the table column a result column reads, when the engine can tell.
type origin struct {
	table, column string // for messages and catalog lookups
	tableKey      any    // engine-specific identity (the PostgreSQL table OID)
	columnKey     any    // engine-specific identity (the PostgreSQL attnum)
}

func (o origin) known() bool { return o.table != "" }

func (o origin) String() string { return o.table + "." + o.column }

// column is a described result column.
type column struct {
	name   string
	typ    sqlType
	null   nullability
	origin origin
}

// description is what the engine reports for a prepared statement.
type description struct {
	cols []column
	// colsKnown: cols describes the result (false when the engine could not tell, see note).
	colsKnown bool
	params    []sqlType
	// paramIDs identify the parameters' types exactly (PostgreSQL type OIDs: a domain is not its base type).
	paramIDs []uint32
	// paramsKnown: the engine typed the parameters (PostgreSQL only).
	paramsKnown bool
	// note explains why the result was not described; it becomes a warning.
	note string
}

// engine is one database connection that can describe statements.
type engine interface {
	family() family
	// describe prepares r, a render of variant v of statement st (without changing any data), and describes
	// it. A statement the database rejects is an *errSQL; any other error aborts the check.
	describe(ctx context.Context, st *plan.Statement, v *plan.Variant, r *plan.Render) (*description, error)
	// uniqueKeys lists the key columns of the primary key and of every unique index of col's table that
	// has no predicate (an expression key part is "").
	uniqueKeys(ctx context.Context, col origin) ([][]string, error)
	// aggregate returns the name of an aggregate function of the database that call may resolve to ("" for
	// none), or a note saying why that could not be told.
	aggregate(ctx context.Context, call plan.Call) (found, note string, err error)
	close()
}

// checker accumulates the findings of one configuration.
type checker struct {
	eng      engine
	file     string
	findings []Finding
	sum      Summary
	seen     map[string]int // statement + message -> index in findings, to report a problem once
	shares   map[shareKey]*shareCheck
}

func run(ctx context.Context, eng engine, p *plan.Plan, file string) ([]Finding, Summary, error) {
	return check(ctx, eng, p, file, false)
}

// check checks p; with prove, it also writes p's share proof (share.go).
func check(ctx context.Context, eng engine, p *plan.Plan, file string, prove bool) ([]Finding, Summary, error) {
	c := &checker{eng: eng, file: file, seen: map[string]int{}, shares: map[shareKey]*shareCheck{}}
	for i := range p.Statements {
		if err := c.statement(ctx, &p.Statements[i]); err != nil {
			return nil, Summary{}, err
		}
	}
	if prove {
		if err := c.writeShareProof(p); err != nil {
			return nil, Summary{}, err
		}
	}
	c.shareFindings(p, prove)
	for _, f := range c.findings {
		if f.Severity == Error {
			c.sum.Errors++
		} else {
			c.sum.Warnings++
		}
	}
	return c.findings, c.sum, nil
}

// add records a finding, or counts it on the first identical one of the statement.
func (c *checker) add(sev Severity, st *plan.Statement, v *plan.Variant, msg string) {
	key := st.Name + "\x00" + msg
	if i, ok := c.seen[key]; ok {
		f := &c.findings[i]
		if sev > f.Severity {
			f.Severity = sev
		}
		f.Variant = addVariantCount(f.Variant)
		return
	}
	f := Finding{Severity: sev, File: c.file, Line: st.Line, Statement: st.Name, Message: msg}
	if v != nil {
		f.Variant = v.Label
		if v.Line > 0 {
			f.Line = v.Line
		}
	}
	c.seen[key] = len(c.findings)
	c.findings = append(c.findings, f)
}

// addVariantCount turns "label" into "label +1 more", "label +1 more" into "label +2 more", ...
func addVariantCount(label string) string {
	if label == "" {
		return label
	}
	base, n := label, 0
	if i := strings.LastIndex(label, " +"); i >= 0 && strings.HasSuffix(label, " more") {
		if _, err := fmt.Sscanf(label[i+2:], "%d more", &n); err == nil {
			base = label[:i]
		}
	}
	return fmt.Sprintf("%s +%d more", base, n+1)
}

func (c *checker) statement(ctx context.Context, st *plan.Statement) error {
	c.sum.Statements++
	if err := c.calls(ctx, st); err != nil {
		return err
	}
	var base *description
	var baseRender *plan.Render
	for vi := range st.Variants {
		v := &st.Variants[vi]
		c.sum.Variants++
		if len(v.Renders) == 0 {
			c.add(Warning, st, nil, "not verified: no other statement of this configuration has a query that can fill its sqlgen.Query slots")
			c.unverified(st, "it is not verified")
			return nil
		}
		var d *description
		var used *plan.Render
		var firstErr error
		for ri := range v.Renders {
			r := &v.Renders[ri]
			c.sum.Prepared++
			got, err := c.eng.describe(ctx, st, v, r)
			if err != nil {
				if !isSQLError(err) {
					return fmt.Errorf("%s: statement %s: %w", c.file, st.Name, err)
				}
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
			d, used = got, r
			break
		}
		if d == nil {
			if len(v.Renders[0].Composed) == 0 {
				c.add(Error, st, v, "does not prepare: "+oneLine(firstErr.Error()))
			} else {
				var tried []string
				for _, r := range v.Renders {
					tried = append(tried, r.Composed[0])
				}
				c.add(Warning, st, v, fmt.Sprintf("does not prepare with any query of this configuration in its sqlgen.Query slots (tried %s): %s",
					strings.Join(tried, ", "), oneLine(firstErr.Error())))
			}
			c.unverified(st, "its variant "+v.Label+" does not prepare")
			continue
		}
		if vi == 0 {
			base, baseRender = d, used
		}
		c.columns(st, v, d)
		c.params(st, v, used, d)
		if err := c.mentions(ctx, st, v, used, d); err != nil {
			return err
		}
	}
	if len(st.Order) > 0 && base != nil && base.colsKnown && len(base.cols) == len(st.Variants[0].Columns) {
		return c.keyset(ctx, st, &st.Variants[0], baseRender, base)
	}
	return nil
}

// columns compares the described result of variant v with its declared columns.
func (c *checker) columns(st *plan.Statement, v *plan.Variant, d *description) {
	if len(st.Columns) == 0 {
		return
	}
	if !d.colsKnown {
		if d.note != "" {
			c.add(Warning, st, v, d.note)
		}
		return
	}
	if len(d.cols) != len(v.Columns)+v.Hidden {
		var got, want []string
		for _, col := range d.cols {
			got = append(got, col.name)
		}
		for _, i := range v.Columns {
			want = append(want, st.Columns[i].Name)
		}
		if v.Hidden > 0 {
			want = append(want, "and the column of the condition")
		}
		c.add(Error, st, v, fmt.Sprintf("returns %d columns (%s) but declares %d (%s)",
			len(d.cols), strings.Join(got, ", "), len(v.Columns)+v.Hidden, strings.Join(want, ", ")))
		return
	}
	fam := c.eng.family()
	for k, ci := range v.Columns {
		decl, col := st.Columns[ci], d.cols[k]
		if !strings.EqualFold(col.name, decl.Name) {
			c.add(Warning, st, v, fmt.Sprintf("column %d is %q in the result but declared as %q: check the column order", k+1, col.name, decl.Name))
		}
		g := parseGoType(decl.GoType)
		if sev, why := resultVerdict(fam, col.typ, g); sev != sevOK {
			msg := fmt.Sprintf("column %s is %s (%s) but declared %s", decl.Name, col.typ.name, col.typ.class, decl.GoType)
			if why != "" {
				msg += ": " + why
			}
			c.add(severityOf(sev), st, v, msg)
		}
		if col.null == nullable && g.known && !g.nullOK {
			where := ""
			if col.origin.known() {
				where = " (" + col.origin.String() + ")"
			}
			c.add(Error, st, v, fmt.Sprintf("column %s can be NULL%s but declared %s, which cannot hold NULL: declare *%s", decl.Name, where, decl.GoType, decl.GoType))
		}
	}
}

// params compares the parameter types the engine inferred with the Go types bound to them.
func (c *checker) params(st *plan.Statement, v *plan.Variant, r *plan.Render, d *description) {
	if !d.paramsKnown {
		return
	}
	if len(d.params) != len(r.Args) {
		c.add(Error, st, v, fmt.Sprintf("has %d placeholders but binds %d values", len(d.params), len(r.Args)))
		return
	}
	for i, a := range r.Args {
		if sev, why := paramVerdict(d.params[i], parseGoType(a.GoType)); sev != sevOK {
			msg := fmt.Sprintf("parameter %s ($%d) is %s on the server but bound from %s", a.Name, i+1, d.params[i].name, a.GoType)
			if why != "" {
				msg += ": " + why
			}
			c.add(severityOf(sev), st, v, msg)
		}
	}
}

// keyset checks the requirements of sqlgen.Order / sqlgen.Seek (DOCS section 2.6) on the base variant: every
// sort column NOT NULL, and the last one unique.
func (c *checker) keyset(ctx context.Context, st *plan.Statement, v *plan.Variant, r *plan.Render, d *description) error {
	pos := map[int]int{} // Columns index -> result position
	for k, ci := range v.Columns {
		pos[ci] = k
	}
	var idx []int
	for _, ci := range st.Order {
		if k, ok := pos[ci]; ok && k < len(d.cols) {
			idx = append(idx, k)
		}
	}
	if len(idx) != len(st.Order) {
		return nil // the column count did not match: reported already
	}
	for j, k := range idx {
		if d.cols[k].null == nullable {
			where := ""
			if o := d.cols[k].origin; o.known() {
				where = " (" + o.String() + ")"
			}
			c.add(Error, st, nil, fmt.Sprintf("sort column %s%s can be NULL: keyset pages skip the rows where it is NULL (DOCS section 2.6); sort on a NOT NULL column or on COALESCE(...)", st.Columns[st.Order[j]].Name, where))
		}
	}
	last := d.cols[idx[len(idx)-1]]
	lastName := st.Columns[st.Order[len(st.Order)-1]].Name
	if !last.origin.known() {
		c.add(Warning, st, nil, fmt.Sprintf("cannot check that the last sort column %s is unique: it is not a column of a table", lastName))
		return nil
	}
	var sort []string
	for _, k := range idx {
		if o := d.cols[k].origin; o.known() && o.table == last.origin.table {
			sort = append(sort, o.column)
		}
	}
	keys, err := c.eng.uniqueKeys(ctx, last.origin)
	if err != nil {
		return fmt.Errorf("%s: statement %s: %w", c.file, st.Name, err)
	}
	switch alone, others := keyCovers(keys, last.origin.column, sort); {
	case alone:
	case others != nil:
		c.add(Warning, st, nil, fmt.Sprintf("the last sort column %s (%s) is unique only together with %s: a sort that leaves those out (the default sort uses %s alone) can skip or repeat rows that tie (DOCS section 2.6)",
			lastName, last.origin, strings.Join(others, ", "), lastName))
	default:
		c.add(Error, st, nil, fmt.Sprintf("the last sort column %s (%s) is not unique: no primary key or unique index of %s is on it, so keyset pages can skip or repeat rows that tie (DOCS section 2.6)",
			lastName, last.origin, last.origin.table))
	}
	return nil
}

// keyCovers judges the unique keys (column names) of the last sort column's table: alone when one key is
// the column itself; otherwise others names the other columns of the smallest key made of sort columns
// that includes it (nil when there is none). Names compare case-insensitively.
func keyCovers(keys [][]string, last string, sort []string) (alone bool, others []string) {
	in := map[string]bool{}
	for _, s := range sort {
		in[strings.ToLower(s)] = true
	}
	for _, key := range keys {
		if len(key) == 1 && strings.EqualFold(key[0], last) {
			return true, nil
		}
		ok, hasLast := len(key) > 0, false
		var rest []string
		for _, c := range key {
			switch {
			case strings.EqualFold(c, last):
				hasLast = true
			case in[strings.ToLower(c)]:
				rest = append(rest, c)
			default:
				ok = false
			}
		}
		if ok && hasLast && (others == nil || len(rest) < len(others)) {
			others = rest
		}
	}
	return false, others
}

func severityOf(s severity) Severity {
	if s == sevError {
		return Error
	}
	return Warning
}

// oneLine keeps the first line of a (driver) error message.
func oneLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}
