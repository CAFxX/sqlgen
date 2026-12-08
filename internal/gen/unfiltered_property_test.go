package gen_test

import (
	"fmt"
	"math/rand/v2"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// writeStmts builds statements of several queries in which it knows, for every UPDATE and DELETE, whether a
// filter stays however the options fall. Aliases come from one small pool, so that the queries of a statement
// reuse each other's names; some are keywords that the dialect takes as an alias.
type writeStmts struct {
	r        *rand.Rand
	keywords []string
	params   int
	sources  []string // WITH queries that hold a composed query or a block
	unlosing bool     // every write so far keeps a filter
}

func (g *writeStmts) pick(s ...string) string { return s[g.r.IntN(len(s))] }

func (g *writeStmts) next() int { g.params++; return g.params }

func (g *writeStmts) query() string { return fmt.Sprintf(":q%d:sqlgen.Query", g.next()) }

func (g *writeStmts) param() string { return fmt.Sprintf(":p%d:int64", g.next()) }

// pool holds the names that aliases come from.
func (g *writeStmts) pool() []string {
	return append([]string{"c", "o", "l", "s", "cart", "orders", "x"}, g.keywords...)
}

// aliases returns n distinct names.
func (g *writeStmts) aliases(n int) []string {
	pool := g.pool()
	g.r.Shuffle(len(pool), func(i, j int) { pool[i], pool[j] = pool[j], pool[i] })
	return pool[:n]
}

// sqlPieces matches the comments, strings, quoted names and parameters of a statement, which quote leaves
// alone, and its words.
var sqlPieces = regexp.MustCompile(`/\*.*?\*/|--[^\n]*|'[^']*'|"[^"]*"|:\w+|\w+`)

// quote puts some of the occurrences of the names of a statement in double quotes, each on its own: PostgreSQL,
// SQLite and MySQL with ANSI_QUOTES read "c" as c.
func (g *writeStmts) quote(sql string) string {
	names := append(g.pool(), "w", "w0", "w1", "w2", "w3", "ref_data", "v")
	return sqlPieces.ReplaceAllStringFunc(sql, func(s string) string {
		if slices.Contains(names, s) && g.r.IntN(5) == 0 {
			return `"` + s + `"`
		}
		return s
	})
}

// noise is text that says nothing to the database.
func (g *writeStmts) noise() string {
	return g.pick("", "", "",
		"/* WHERE c.org = 1 */ ", "/* ) UPDATE o SET (:q) AS c */ ", "-- DELETE FROM t AS cart (\n")
}

// source is a WITH query that loses rows or columns with the options; its aliases are its own.
func (g *writeStmts) source(name string) string {
	a := g.aliases(1)[0]
	body := g.pick(
		fmt.Sprintf("SELECT %[1]s.id, %[1]s.k FROM (%[2]s) AS %[1]s", a, g.query()),
		fmt.Sprintf("SELECT (SELECT %[1]s.id FROM (%[2]s) %[1]s) AS got, 1 AS k", a, g.query()),
		fmt.Sprintf("SELECT %[1]s.id, %[1]s.k FROM v AS %[1]s WHERE TRUE {?B%[2]d: AND %[1]s.k = %[3]s}",
			a, g.next(), g.param()),
		fmt.Sprintf("INSERT INTO u (id) SELECT %[1]s.id FROM (%[2]s) AS %[1]s RETURNING id, 1 AS k", a, g.query()),
		fmt.Sprintf("SELECT %[1]s.id, %[1]s.k FROM ((SELECT 1 AS one) d JOIN (%[2]s) AS %[1]s ON TRUE)", a, g.query()),
	)
	g.sources = append(g.sources, name)
	return name + " AS (" + g.noise() + body + ")"
}

// write is an UPDATE or DELETE of one table, alone or reading others.
func (g *writeStmts) write() string {
	table := g.pick("carts", "s.carts", "orders.orders", `"s"."carts"`, "orders.carts")
	ref := strings.Trim(table[strings.LastIndex(table, ".")+1:], `"`)
	// A query cannot give two of its tables one name, so no other table of the write takes the target's.
	names := slices.DeleteFunc(g.aliases(4), func(a string) bool { return a == ref })
	alias, other, inner := names[0], names[1], names[2]
	target := table
	if g.r.IntN(3) > 0 {
		ref, target = alias, table+g.pick(" ", " AS ")+g.pick(alias, `"`+alias+`"`)
	}
	src := g.sources[g.r.IntN(len(g.sources))]
	// The tables read besides the changed one: w is static, other (if any) can lose rows.
	var from string
	joined, tainted := g.r.IntN(2) == 0, ""
	if joined {
		from = "ref_data w"
		if g.r.IntN(2) == 0 {
			tainted = other
			from = g.pick(
				fmt.Sprintf("(%s) AS %s, %s", g.query(), other, from),
				fmt.Sprintf("%s %s, %s", src, other, from),
				fmt.Sprintf("((SELECT 1 AS one) d JOIN (%s) AS %s ON TRUE), %s", g.query(), other, from),
				fmt.Sprintf("(v JOIN %s AS %s ON TRUE), %s", src, other, from),
			)
		}
	}

	var conds []string
	restricts, ties := false, !joined
	for range g.r.IntN(4) {
		cond, r, t := g.condition(ref, tainted, src, inner, joined)
		if g.r.IntN(8) == 0 { // an alternative that is always true takes the whole condition with it
			cond, r, t = "("+cond+" OR TRUE)", false, false
		}
		conds = append(conds, g.noise()+cond)
		restricts, ties = restricts || r, ties || t
	}
	where := "WHERE " + strings.Join(conds, " AND ")
	if len(conds) == 0 {
		where = g.pick("", "WHERE TRUE", fmt.Sprintf("{?B%d: WHERE %s.org = %s}", g.next(), ref, g.param()))
	}
	if !restricts || !ties {
		g.unlosing = false
	}
	if strings.HasPrefix(where, "WHERE") && g.r.IntN(4) == 0 {
		where += fmt.Sprintf(" {?B%d: AND %s.n = %s}", g.next(), ref, g.param())
	}

	verb, clause := "DELETE FROM "+target, " USING "
	if g.r.IntN(2) == 0 {
		verb, clause = "UPDATE "+target+" SET n = 0", " FROM "
	}
	if !joined {
		clause = ""
	}
	return verb + clause + from + " " + g.noise() + where
}

// condition is one AND operand of the WHERE of a write of ref: restricts says that it stays and restricts rows,
// ties that it stays and speaks of the changed table's rows.
func (g *writeStmts) condition(ref, tainted, src, inner string, joined bool) (cond string, restricts, ties bool) {
	kinds := 10
	if joined {
		kinds = 13
	}
	switch g.r.IntN(kinds) {
	case 0:
		return ref + ".org = " + g.param(), true, true
	case 1:
		return ref + ".name <> 'x) WHERE (:q) /*'", true, true
	case 2:
		return fmt.Sprintf("%[1]s.id IN (SELECT %[2]s.id FROM v AS %[2]s WHERE %[2]s.k = 1)", ref, inner), true, true
	case 3: // says nothing outside a subquery, a string or a comment
		return g.pick("1 = 1", "'"+ref+".org = 1' <> ''", "EXISTS (SELECT 1 FROM v WHERE v.k = 1)",
			ref+".id = "+ref+".id", "TRUE /* AND "+ref+".org = 1 */"), false, false
	case 4:
		return fmt.Sprintf("%s.id IN (%s)", ref, g.query()), false, false
	case 5:
		return fmt.Sprintf("%[1]s.id IN (SELECT %[2]s.id FROM %[3]s AS %[2]s)", ref, inner, src), false, false
	case 6:
		return fmt.Sprintf("%s.id IN (SELECT id FROM %s)", ref, src), false, false
	case 7:
		return fmt.Sprintf("%[1]s.id IN (SELECT %[2]s.id FROM (%[3]s) %[2]s)", ref, inner, g.query()), false, false
	case 8: // a name of a subquery, used by one nested in it
		return fmt.Sprintf("%[1]s.id IN (SELECT (SELECT %[2]s.id) FROM %[3]s %[2]s)", ref, inner, src), false, false
	case 9:
		if tainted == "" {
			return "TRUE", false, false
		}
		return g.pick(ref+".t_id = "+tainted+".id", tainted+".k = 1", "w.k = "+tainted+".k",
			ref+".org IN (SELECT "+tainted+".id)", ref+".org IN (SELECT (SELECT "+tainted+".id) FROM v)"), false, false
	case 10:
		return "w.k = 1", true, false
	case 11:
		return ref + ".w_id = w.id", false, true
	default:
		return ref + ".n = 7", true, true // the column that the UPDATE sets
	}
}

// statement returns a statement, its kind, and whether all its writes keep a filter.
func (g *writeStmts) statement() (sql, kind string, filtered bool) {
	g.sources, g.params, g.unlosing = nil, 0, true
	with := []string{g.source("w0")}
	writes := 0
	for i := range g.r.IntN(4) {
		name := fmt.Sprintf("w%d", i+1)
		if g.r.IntN(2) == 0 {
			with = append(with, g.source(name))
			continue
		}
		writes++
		with = append(with, name+g.pick(" AS (", " AS NOT MATERIALIZED (")+g.write()+" RETURNING 1 AS id, 1 AS k)")
	}
	kind, main := "exec", ""
	switch n := g.r.IntN(4); {
	case n == 0 && writes > 0:
		kind, main = "many", "SELECT 'update t' AS u:string"
	case n == 1:
		main = fmt.Sprintf("INSERT INTO orders.events (id) SELECT x.id FROM %s x", g.sources[0])
	default:
		main = g.write()
	}
	return g.quote("WITH " + strings.Join(with, ",\n") + "\n" + g.noise() + main), kind, g.unlosing
}

// No statement with a write that can lose its filter is generated, and every other one is.
func TestUnfilteredWriteGuardProperty(t *testing.T) {
	t.Parallel()
	const shards, perShard = 9, 500
	dialects := []struct {
		name     string
		keywords []string // each is an alias, without AS too, to an engine of the dialect
	}{
		{"postgres", []string{"of", "zone", "between", "match", "values"}},
		{"mysql", []string{"user", "offset", "only", "zone", "end"}},
		{"sqlite", []string{"user", "offset", "like", "for", "true"}},
	}
	for shard := range uint64(shards) {
		d := dialects[shard%uint64(len(dialects))]
		t.Run(fmt.Sprint(d.name, shard), func(t *testing.T) {
			t.Parallel()
			g := &writeStmts{r: rand.New(rand.NewPCG(shard, 19)), keywords: d.keywords}
			var seen [2]int
			for i := range perShard {
				sql, kind, filtered := g.statement()
				_, err := genYAML(d.name, guardStmt(kind, "", sql))
				switch {
				case filtered:
					seen[0]++
					if err != nil {
						t.Fatalf("statement %d keeps a filter on every write, but: %v\n%s", i, err, sql)
					}
				default:
					seen[1]++
					if err == nil || !strings.Contains(err.Error(), lostFilter) {
						t.Fatalf("statement %d has a write that can lose its filter: err = %v\n%s", i, err, sql)
					}
				}
			}
			if seen[0] < perShard/10 || seen[1] < perShard/10 {
				t.Fatalf("lopsided: %d filtered, %d not", seen[0], seen[1])
			}
		})
	}
}
