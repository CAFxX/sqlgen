package gen_test

import (
	"database/sql"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/CAFxX/sqlgen/internal/plan"
)

// writeGen builds writes over three seeded tables (t, the one written; u, which a write may read; src, which a
// WITH query and a composed query read): UPDATE, DELETE, and upserts and REPLACE that take their rows from a
// query or list them, alone or two to a statement, with conditions made out of
//
//   - filters, which compare a column with values no seeded row holds (the parameters are bound to NULL), and
//   - traps, which every seeded row satisfies, or which the database reads otherwise than a filter: a column
//     compared with itself or with another table's, a negation, a subquery, a SQLite "name",
//
// arranged with AND, OR, NOT, parentheses and optional blocks, qualified by the written table's alias, its
// quoted alias, another table's alias, or nothing.
type writeGen struct {
	r            *rand.Rand
	n            int    // parameters and blocks so far
	qual, quoted string // the qualifier of the written table's columns, and the same name quoted
	other        string // the qualifier of the other table the write reads, "" when it reads none
}

func (g *writeGen) pick(s ...string) string { return s[g.r.IntN(len(s))] }

func (g *writeGen) next() int { g.n++; return g.n }

func (g *writeGen) param() string { return fmt.Sprintf(":p%d:int64", g.next()) }

func (g *writeGen) block(body string) string { return fmt.Sprintf("{?B%d: %s}", g.next(), body) }

// qualifier returns what qualifies a column, and whether the guard counts the column as the written table's.
func (g *writeGen) qualifier() (string, bool) {
	switch g.r.IntN(5) {
	case 0:
		return "", g.other == ""
	case 1:
		if g.other != "" {
			return g.other + ".", false
		}
		fallthrough
	case 2:
		return g.quoted + ".", !strings.HasPrefix(g.quoted, `"`) // SQLite reads "x" as a string where it can
	}
	return g.qual + ".", true
}

// value returns a value that names no seeded row's.
func (g *writeGen) value() string {
	return g.pick(g.param(), g.param(), "100", "abs("+g.param()+")", g.param()+" + 1", "CAST("+g.param()+" AS INTEGER)")
}

// atom returns a filter or a trap, and whether the guard proves it a filter of the written table (between:
// one that holds BETWEEN, which no block may hold or follow).
func (g *writeGen) atom(depth int) (sql string, filter, between bool) {
	q, own := g.qualifier()
	c := q + "org"
	switch g.r.IntN(9) {
	case 0:
		return c + " = " + g.value(), own, false
	case 1:
		return c + " IN (" + g.value() + ", " + g.value() + ")", own, false
	case 2:
		return c + " IN (:ids" + fmt.Sprint(g.next()) + ":[]int64)", own, false
	case 3:
		return c + " BETWEEN " + g.value() + " AND " + g.value(), own, true
	case 4:
		return g.pick(c+" > 100", c+" < -100", c+" >= "+g.param(), q+"name = 'zz'"), own, false
	case 5:
		if depth < 2 {
			s, _ := g.cond(depth + 1)
			return g.pick("(", "NOT (") + s + ")", false, false
		}
	case 6:
		if g.other != "" {
			return g.pick(c+" = "+g.other+".org", g.other+".k <> 100"), false, false
		}
	}
	return g.pick("TRUE", "1 = 1", "NOT FALSE", c+" = "+c, c+" <> 100", c+" IS NOT NULL", c+" NOT IN (100)",
		"NOT "+c+" = 100", c+" IN (SELECT org FROM src)", c+" IN (:q"+fmt.Sprint(g.next())+":sqlgen.Query)",
		c+" = coalesce("+g.param()+", "+c+")", c+" = abs("+c+")", c+" IN (100, "+c+")", c+" = (SELECT "+c+")",
		c+` = "org"`, c+" = CASE WHEN TRUE THEN "+c+" END", c+" >= "+c), false, false
}

// cond returns a condition and whether the guard proves it filters the written table: an AND operand at its
// top level, outside every block, is a filter, and no OR stands at that level (in a block or not).
func (g *writeGen) cond(depth int) (string, bool) {
	var b strings.Builder
	filtered, alternative, blockedBetween := false, false, false
	blocks := depth == 0 // sqlgen does not nest blocks
	if blocks && g.r.IntN(6) == 0 {
		s, _, between := g.atom(2)
		b.WriteString(g.block(s+" AND") + " ")
		blockedBetween = blockedBetween || between
	}
	for i := range 1 + g.r.IntN(3) {
		inBlock := blocks && i > 0 && g.r.IntN(3) == 0
		s, filter, between := g.atom(map[bool]int{true: 2, false: depth}[inBlock])
		join := ""
		if i > 0 {
			join = g.pick("AND ", "AND ", "OR ")
			alternative = alternative || join == "OR "
		}
		if inBlock {
			b.WriteString(" " + g.block(join+s))
			blockedBetween = blockedBetween || between
			continue
		}
		b.WriteString(" " + join + s)
		filtered = filtered || filter
	}
	return strings.TrimSpace(b.String()), filtered && !alternative && !blockedBetween && depth == 0
}

// statement returns a write of t and whether the guard must accept it.
func (g *writeGen) statement() (string, bool) {
	g.n = 0
	return g.write()
}

// write returns a write of t and whether the guard must accept it.
func (g *writeGen) write() (string, bool) {
	g.other = ""
	var b strings.Builder
	froms := []string{"u AS o", "u", "(SELECT id, org, k FROM u) AS o"}
	if g.r.IntN(3) == 0 {
		froms = append(froms, "c AS o")
		b.WriteString("WITH c AS (SELECT id, org, k FROM src WHERE k > " + g.param() + " " +
			g.block("AND k < 100") + ")\n")
	}
	ref := [][3]string{{"t", "t", "[t]"}, {"t AS a", "a", "`a`"}, {"t AS b", "b", `"b"`}, {`t AS "of"`, "of", `"of"`},
		{"main.t", "t", `"t"`}, {"t AS c", "c", "[c]"}}[g.r.IntN(6)]
	g.qual, g.quoted = ref[1], ref[2]
	if g.r.IntN(3) == 0 {
		return g.insert(ref[0])
	}
	if g.r.IntN(2) == 0 {
		b.WriteString("DELETE FROM " + ref[0])
	} else {
		b.WriteString("UPDATE " + ref[0] + " SET n = 7 " + g.block(", k = 9"))
		if g.r.IntN(3) == 0 {
			from := g.pick(froms...)
			b.WriteString(" FROM " + from)
			g.other = from[strings.LastIndexByte(from, ' ')+1:]
		}
	}
	switch g.r.IntN(15) {
	case 0:
		cond, _ := g.cond(1)
		return b.String() + " " + g.block("WHERE "+cond), false
	case 1: // no WHERE outside the block
		return b.String() + " " + g.block("WHERE k < 100"), false
	}
	cond, filtered := g.cond(0)
	// The guard reads the statements with optional blocks or composed queries: give each one.
	return b.String() + " WHERE " + cond + " " + g.block("AND k < 100"), filtered
}

// insert returns an upsert or a REPLACE of t whose rows a query reads from source (t itself, whose every row
// they conflict with on id, and on name, a unique key that only REPLACE takes as its own), or a list gives, and
// whether the guard must accept it. New rows have n = 7.
func (g *writeGen) insert(source string) (string, bool) {
	verb := g.pick("INSERT ", "INSERT OR REPLACE ", "REPLACE ")
	head, upsert := verb+"INTO t (id, org, k, n, name) ", ""
	if verb == "INSERT " || verb == "INSERT OR REPLACE " && g.r.IntN(2) == 0 {
		upsert = " ON CONFLICT (id) DO UPDATE SET n = excluded.n WHERE TRUE"
	}
	switch g.r.IntN(5) {
	case 0: // rows the text lists, and maybe a query's, which no condition proves filtered then
		rows := "VALUES (" + g.param() + ", 1, 1, 7, 'v') " + g.block(", ("+g.param()+", 2, 2, 7, 'w')")
		if g.r.IntN(2) == 0 {
			cond, _ := g.cond(0)
			return head + rows + " UNION ALL SELECT id, org, k, 7, name FROM " + source + " WHERE " + cond +
				upsert, false
		}
		return head + rows + upsert, true
	case 1: // a query that gives the upsert's conflict key a value, which proves nothing to REPLACE
		return head + "SELECT " + g.value() + ", org, k, 7, name FROM " + source + " WHERE TRUE " +
			g.block("AND k < 100") + upsert, verb == "INSERT "
	}
	cond, filtered := g.cond(0)
	return head + "SELECT id, org, k, 7, name FROM " + source + " WHERE " + cond + " " + g.block("AND k < 100") +
		upsert, filtered
}

// The guard's invariant: a write it accepts, sent with every optional block off and parameters that name no
// row, changes no row (it may add some). Every statement writeGen builds is generated and, when it generates,
// run on SQLite against seeded tables; the statements whose filter the guard's rule proves must generate.
func TestUnfilteredWriteGuardProperty(t *testing.T) {
	t.Parallel()
	shards, perShard := uint64(8), 250
	if raceReduced {
		shards = 2 // one goroutine per shard: nothing more for the race detector
	}
	// The guard proves more than the model knows (a filter in parentheses, for one): some statement it accepts
	// must be one the model does not prove, in some shard (cleanups run once every shard has).
	var unproven atomic.Int64
	t.Cleanup(func() {
		if unproven.Load() == 0 {
			t.Errorf("lopsided: the guard accepted only the statements the model proves")
		}
	})
	for shard := range shards {
		t.Run(fmt.Sprint(shard), func(t *testing.T) {
			t.Parallel()
			db, err := sql.Open("sqlite", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1) // one in-memory database
			for _, table := range []string{"t", "u", "src"} {
				if _, err := db.Exec("CREATE TABLE " + table + " (id INTEGER, org INTEGER, k INTEGER, n INTEGER, " +
					"name TEXT); INSERT INTO " + table + " VALUES (1, 1, 1, 0, 'r1'), (2, 2, 2, 0, 'r2'), " +
					"(3, 3, 3, 0, 'r3')"); err != nil {
					t.Fatal(err)
				}
			}
			const keys = "CREATE UNIQUE INDEX t_id ON t (id); CREATE UNIQUE INDEX t_name ON t (name)"
			if _, err := db.Exec(keys); err != nil {
				t.Fatal(err)
			}
			g := &writeGen{r: rand.New(rand.NewPCG(shard, 23))}
			var accepted, ran, proven int
			for i := range perShard {
				stmt, filtered := g.statement()
				render, err := renderBase("sqlite", stmt)
				if filtered {
					proven++
					if err != nil {
						t.Fatalf("statement %d has a filter of the guard's shape, but: %v\n%s", i, err, stmt)
					}
				}
				if err != nil {
					continue
				}
				accepted++
				tx, err := db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				// SQLite rejects some arrangements (an ambiguous column, a table c and an alias c).
				if _, err := tx.Exec(render.SQL, make([]any, len(render.Args))...); err == nil {
					ran++
					var kept int
					const seeded = "SELECT count(*) FROM t WHERE (id, org, k, n, name) IN " +
						"(VALUES (1, 1, 1, 0, 'r1'), (2, 2, 2, 0, 'r2'), (3, 3, 3, 0, 'r3'))"
					if err := tx.QueryRow(seeded).Scan(&kept); err != nil || kept != 3 {
						t.Errorf("statement %d generates, and with every option off changes %d rows (%v):\n%s\n"+
							"sent as:\n%s", i, 3-kept, err, stmt, render.SQL)
					}
				}
				if err := tx.Rollback(); err != nil {
					t.Fatal(err)
				}
			}
			unproven.Add(int64(accepted - proven))
			if proven < perShard/10 || ran < accepted*3/4 || perShard-accepted < perShard/3 {
				t.Fatalf("lopsided: %d proven, %d accepted, %d ran, of %d", proven, accepted, ran, perShard)
			}
		})
	}
}

// renderBase generates the statement stmt (kind exec, with a subquery statement whose query fills its
// sqlgen.Query slots) and returns its SQL with every optional block off, as the generated code sends it.
func renderBase(dialect, stmt string) (plan.Render, error) {
	cfg := "package: p\nout: p_gen.go\ndialect: " + dialect + "\nstatements:\n" + guardStmt("exec", "", stmt) +
		"  - name: S\n    kind: subquery\n    sql: SELECT org FROM src\n"
	p, err := plan.FromYAML("sqlgen.yaml", []byte(cfg))
	if err != nil {
		return plan.Render{}, err
	}
	if v := p.Statements[0].Variants[0]; v.Label == "base" {
		return v.Renders[0], nil
	}
	return plan.Render{}, fmt.Errorf("statement Q has no base variant first")
}
