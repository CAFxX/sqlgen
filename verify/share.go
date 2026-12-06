package verify

// Repeated parameters (DOCS.md, section 2.2): a parameter that a statement of the $N dialects mentions more
// than once can be sent once, every mention reading the same $N, only when the database types every mention
// alike. The plan renders each such render once more with one placeholder per mention; the check describes
// it and compares the type of every mention. A parameter is proven when it was compared in some render and
// differed in none. Prove writes the proven parameters to the configuration's share proof, which the
// generator reads; Check reports a shared parameter that is not proven, a stale proof, and (when the
// configuration names a share proof) a parameter that could be shared but is not.

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/internal/plan"
)

// shareKey is a repeated parameter: the statement that declares it and its ":name".
type shareKey struct{ statement, param string }

// shareCheck is what the check found about a repeated parameter: compared in a render at least once, and why
// its mentions cannot share one $N ("" when nothing showed that).
type shareCheck struct {
	compared bool
	disproof string
}

// proven: the mentions were compared, and never typed apart.
func (s *shareCheck) proven() bool { return s.compared && s.disproof == "" }

func (c *checker) share(k shareKey) *shareCheck {
	s := c.shares[k]
	if s == nil {
		s = &shareCheck{}
		c.shares[k] = s
	}
	return s
}

// disprove records the first reason k cannot share.
func (c *checker) disprove(k shareKey, why string) {
	if s := c.share(k); s.disproof == "" {
		s.disproof = why
	}
}

// unverified records that a variant of st could not be described: no mention of its repeated parameters
// is proven by the others, since only all of a statement's variants (its blocks all enabled among them) put
// every mention in a described context.
func (c *checker) unverified(st *plan.Statement, why string) {
	for _, p := range st.Repeated {
		c.disprove(shareKey{st.Name, p}, why)
	}
}

// mentions compares the types the database gives the mentions of every repeated parameter of render r of
// variant v of st, whose description is d: r itself when it shares nothing, else its rendering with one
// placeholder per mention, described here.
func (c *checker) mentions(ctx context.Context, st *plan.Statement, v *plan.Variant, r *plan.Render, d *description) error {
	if len(r.Mentions) == 0 {
		return nil
	}
	where := ""
	if v.Label != "" {
		where = " [" + v.Label + "]"
	}
	if r.Unshared != r.SQL {
		c.sum.Prepared++
		got, err := c.eng.describe(ctx, st, v, &plan.Render{SQL: r.Unshared})
		if err != nil {
			if !isSQLError(err) {
				return fmt.Errorf("%s: statement %s: %w", c.file, st.Name, err)
			}
			for _, m := range r.Mentions {
				c.disprove(shareKey{m.Statement, m.Param}, fmt.Sprintf("%s%s with one placeholder per mention does not prepare: %s", st.Name, where, oneLine(err.Error())))
			}
			return nil
		}
		d = got
	}
	for _, m := range r.Mentions {
		k := shareKey{m.Statement, m.Param}
		if !d.paramsKnown || len(d.paramIDs) != len(d.params) {
			c.disprove(k, "the database does not type the parameters of "+st.Name)
			continue
		}
		c.share(k).compared = true
		var names []string
		same := true
		for _, n := range m.At {
			if n < 1 || n > len(d.params) {
				return fmt.Errorf("%s: statement %s: internal error: mention $%d of %s beyond the %d parameters described", c.file, st.Name, n, m.Param, len(d.params))
			}
			names = append(names, fmt.Sprintf("$%d %s (oid %d)", n, d.params[n-1].name, d.paramIDs[n-1]))
			same = same && d.paramIDs[n-1] == d.paramIDs[m.At[0]-1]
		}
		if !same {
			c.disprove(k, fmt.Sprintf("the database types its mentions in %s%s differently: %s", st.Name, where, strings.Join(names, ", ")))
		}
	}
	return nil
}

// proven lists the repeated parameters of st that can share one $N: compared, and never typed apart.
func (c *checker) proven(st *plan.Statement) []string {
	var out []string
	for _, p := range st.Repeated {
		if c.share(shareKey{st.Name, p}).proven() {
			out = append(out, p)
		}
	}
	return out
}

// shareFindings reports, after every statement of p was checked, a shared parameter that is not proven (an
// error); and, unless proved (the share proof was just
// rewritten from this check), a stale or unknown entry of the share proof and a proven parameter that is not
// shared.
func (c *checker) shareFindings(p *plan.Plan, proved bool) {
	for i := range p.Statements {
		st := &p.Statements[i]
		for _, prm := range st.Shared {
			if s := c.share(shareKey{st.Name, prm}); !s.proven() {
				// a statement whose every variant was described compared every repeated parameter
				why := cmp.Or(s.disproof, "no variant compared its mentions")
				c.add(Error, st, nil, fmt.Sprintf("parameter %s is sent once for all its mentions, but %s: run sqlgen-verify -write-share-proof and regenerate, to send it once per mention", prm, why))
			}
		}
		if proved || p.ShareProof == "" {
			continue
		}
		if st.StaleProof {
			c.add(Warning, st, nil, "the share proof was made from other SQL, so the statement sends its repeated parameters once per mention: run sqlgen-verify -write-share-proof and regenerate")
			continue
		}
		if missed := c.unshared(st); len(missed) > 0 {
			c.add(Warning, st, nil, fmt.Sprintf("the database types every mention of %s alike, but the share proof does not list it, so it is sent once per mention: run sqlgen-verify -write-share-proof and regenerate", strings.Join(missed, ", ")))
		}
	}
	if proved {
		return
	}
	for _, name := range p.Unproven {
		c.add(Warning, &plan.Statement{Name: name}, nil, "the share proof lists a statement the configuration does not have: run sqlgen-verify -write-share-proof")
	}
}

// unshared lists the proven parameters of st that it does not share.
func (c *checker) unshared(st *plan.Statement) []string {
	var out []string
	for _, prm := range c.proven(st) {
		if !slices.Contains(st.Shared, prm) {
			out = append(out, prm)
		}
	}
	return out
}

// writeShareProof writes p's share proof from the check: the proven parameters of every statement.
func (c *checker) writeShareProof(p *plan.Plan) error {
	var entries []plan.ShareEntry
	for i := range p.Statements {
		st := &p.Statements[i]
		e := plan.ShareEntry{Statement: st.Name, Fingerprint: st.Fingerprint}
		for _, prm := range c.proven(st) {
			e.Params = append(e.Params, strings.TrimPrefix(prm, ":"))
		}
		entries = append(entries, e)
	}
	return sqlgen.WriteFileAtomic(p.ShareProof, plan.FormatShareProof(entries))
}
