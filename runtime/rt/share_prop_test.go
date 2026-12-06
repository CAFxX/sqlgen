package rt

import (
	"fmt"
	"math/rand/v2"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// A random statement for the share property: scalar mentions of a few parameters (some forwarded), slices,
// optional blocks (nested), composed queries with parameters of their own, and a keyset predicate. Every
// parameter mentioned twice or more that is not forwarded shares its $N (Slot.Param) in desc and in the
// queries composed into in; plain and plainIn are the same statement with one placeholder per mention.
type propStmt struct {
	id          string
	desc, plain *QueryDescriptor
	in, plainIn RenderInput
	root        []propItem
	refs        map[int]*argRef // forwarded parameters
	subs        []*propStmt
	params      int
}

type propItem struct {
	kind  SlotKind
	param int // SlotScalar: the parameter
	slice int // SlotSlice: its index in SliceLens
	sub   int // SlotQuery: its index in Subs
	flag  uint8
	inner []propItem
}

type propGen struct {
	rng    *rand.Rand
	refSeq int
}

var propSegments = []string{"a", " AND ", "(", ") ", "x = ", " OR y IN (", ", "}

func (g *propGen) stmt(id string, depth int) *propStmt {
	s := &propStmt{id: id, params: 1 + g.rng.IntN(4), refs: map[int]*argRef{}}
	for p := range s.params {
		if g.rng.IntN(6) == 0 {
			g.refSeq++
			s.refs[p] = &argRef{id: g.refSeq}
		}
	}
	var flags uint8
	var slices, subs int
	var block func(d int, seek bool) []propItem
	block = func(d int, seek bool) []propItem {
		var items []propItem
		for range 1 + g.rng.IntN(6) {
			switch r := g.rng.IntN(10); {
			case r < 5:
				items = append(items, propItem{kind: SlotScalar, param: g.rng.IntN(s.params)})
			case r < 6:
				items = append(items, propItem{kind: SlotSlice, slice: slices})
				slices++
			case r < 8 && d < 2 && flags < 8:
				flags++
				items = append(items, propItem{kind: SlotOptBlock, flag: flags - 1, inner: block(d+1, false)})
			case r < 9 && depth < 2:
				items = append(items, propItem{kind: SlotQuery, sub: subs})
				subs++
			case seek:
				seek = false
				items = append(items, propItem{kind: SlotSeek})
			}
		}
		return items
	}
	s.root = block(0, true)
	s.desc = s.build(s.root, s.groups(), true)
	s.plain = s.build(s.root, nil, true)
	s.in.FlagMask = g.rng.Uint64() & (1<<flags - 1)
	for range slices {
		s.in.SliceLens = append(s.in.SliceLens, 1+g.rng.IntN(3))
	}
	for k := range subs {
		sub := g.stmt(id+"q"+strconv.Itoa(k), depth+1)
		s.subs = append(s.subs, sub)
		s.in.Subs = append(s.in.Subs, Query{desc: sub.desc, in: sub.in})
		s.plainIn.Subs = append(s.plainIn.Subs, Query{desc: sub.plain, in: sub.plainIn})
	}
	if numCols := 1 + g.rng.IntN(3); true {
		for c := range numCols {
			s.desc.OrderCols = append(s.desc.OrderCols, "c"+strconv.Itoa(c))
		}
		s.plain.OrderCols = s.desc.OrderCols
		terms := make([]uint8, 0, numCols)
		for _, c := range g.rng.Perm(numCols) {
			if g.rng.IntN(2) == 0 {
				terms = append(terms, Asc(uint8(c)))
			} else {
				terms = append(terms, Desc(uint8(c)))
			}
		}
		s.in.OrderSpec = PackOrder(numCols, terms...)
		s.in.HasSeek = g.rng.IntN(2) == 0
	}
	subs2 := s.plainIn.Subs
	s.plainIn = s.in
	s.plainIn.Subs = subs2
	return s
}

// groups numbers the parameters mentioned more than once that are not forwarded, in the order of their
// first mention (the generator's applyShareProof, every repeated parameter proven).
func (s *propStmt) groups() map[int]uint8 {
	var order []int
	count := map[int]int{}
	var walk func([]propItem)
	walk = func(items []propItem) {
		for _, it := range items {
			switch it.kind {
			case SlotScalar:
				if count[it.param] == 0 {
					order = append(order, it.param)
				}
				count[it.param]++
			case SlotOptBlock:
				walk(it.inner)
			}
		}
	}
	walk(s.root)
	groups := map[int]uint8{}
	for _, p := range order {
		if count[p] > 1 && s.refs[p] == nil {
			groups[p] = uint8(len(groups) + 1)
		}
	}
	return groups
}

func (s *propStmt) build(items []propItem, groups map[int]uint8, root bool) *QueryDescriptor {
	d := &QueryDescriptor{Segments: []string{propSegments[len(items)%len(propSegments)]}}
	if root {
		d.Name = s.id
	}
	for i, it := range items {
		sl := Slot{Kind: it.kind}
		switch it.kind {
		case SlotScalar:
			sl.Param = groups[it.param]
		case SlotSlice:
			d.NumSlices++
		case SlotQuery:
			d.NumSubs++
		case SlotOptBlock:
			sl.FlagBit = it.flag
			sl.Inner = s.build(it.inner, groups, false)
			d.NumSlices += sl.Inner.NumSlices
			d.NumSubs += sl.Inner.NumSubs
		}
		d.Slots = append(d.Slots, sl)
		d.Segments = append(d.Segments, propSegments[(i*3+len(items))%len(propSegments)])
	}
	return d
}

// expand appends the statement's arguments as the generated code does, in slot order and the active blocks
// only: with shared, the argument of a parameter that shares its $N once, at its first rendered mention (each
// composed query its own); without, one per mention. A value is the string token of its parameter (the same
// for every mention), slice element or cursor value; a forwarded one is its *argRef.
func (s *propStmt) expand(dst *[]any, shared bool) {
	groups := s.groups()
	sent := map[int]bool{}
	var walk func([]propItem)
	walk = func(items []propItem) {
		for _, it := range items {
			switch it.kind {
			case SlotScalar:
				if shared && groups[it.param] != 0 {
					if sent[it.param] {
						continue
					}
					sent[it.param] = true
				}
				if r := s.refs[it.param]; r != nil {
					*dst = append(*dst, r)
				} else {
					*dst = append(*dst, s.id+"p"+strconv.Itoa(it.param))
				}
			case SlotSlice:
				for e := range s.in.SliceLens[it.slice] {
					*dst = append(*dst, fmt.Sprintf("%ss%d.%d", s.id, it.slice, e))
				}
			case SlotSeek:
				for k := range seekArgCount(DialectDollar, s.in.OrderSpec, len(s.desc.OrderCols), s.in.HasSeek) {
					*dst = append(*dst, s.id+"k"+strconv.Itoa(k))
				}
			case SlotQuery:
				s.subs[it.sub].expand(dst, shared)
			case SlotOptBlock:
				if s.in.FlagMask&(1<<it.flag) != 0 {
					walk(it.inner)
				}
			}
		}
	}
	walk(s.root)
}

// placeholders returns the $N numbers of sql in the order they are written.
func placeholders(t *testing.T, sql string) []int {
	t.Helper()
	var ns []int
	for _, m := range dollarRe.FindAllStringSubmatch(sql, -1) {
		n, err := strconv.Atoi(m[1])
		if err != nil {
			t.Fatal(err)
		}
		ns = append(ns, n)
	}
	return ns
}

// renderProp renders desc with in as the wire path does (forwarded values read their records) and returns
// the SQL with the arguments the driver is sent (args without the forwarded values).
func renderProp(t *testing.T, desc *QueryDescriptor, in *RenderInput, args []any) (string, []any) {
	t.Helper()
	types := make([]string, len(args))
	for k := range types {
		types[k] = "int8"
	}
	var b strings.Builder
	if _, err := streamOpSQL(&b, DialectDollar, desc, in, nil, false, nil, 0, newRefSlots(args), types); err != nil {
		t.Fatal(err)
	}
	var sent []any
	for _, a := range args {
		if _, ok := a.(*argRef); !ok {
			sent = append(sent, a)
		}
	}
	return b.String(), sent
}

// TestSharePropertyRenderAgreesWithExpansion: for random statements, the rendering with shared parameters
// binds, placeholder by placeholder, the same values as the rendering with one placeholder per mention binds
// with its arguments; it takes exactly the arguments it is sent; and a shared parameter's value is sent once
// per statement that declares it.
func TestSharePropertyRenderAgreesWithExpansion(t *testing.T) {
	t.Parallel()
	const n = 2000
	g := &propGen{rng: rand.New(rand.NewPCG(5, 8))}
	saved := 0
	for i := range n {
		s := g.stmt("s"+strconv.Itoa(i)+"_", 0)
		var plainArgs, args []any
		s.expand(&plainArgs, false)
		s.expand(&args, true)

		plainSQL, plainSent := renderProp(t, s.plain, &s.plainIn, plainArgs)
		want := placeholders(t, plainSQL)
		if !slices.Equal(uniq(want), seq(len(plainSent))) {
			t.Fatalf("case %d: unshared %q does not take exactly its %d arguments", i, plainSQL, len(plainSent))
		}
		sql, sent := renderProp(t, s.desc, &s.in, args)
		got := placeholders(t, sql)
		if len(got) != len(want) {
			t.Fatalf("case %d: %d placeholders, unshared has %d\nshared:   %s\nunshared: %s", i, len(got), len(want), sql, plainSQL)
		}
		for k, num := range got {
			if num < 1 || num > len(sent) || sent[num-1] != plainSent[want[k]-1] {
				t.Fatalf("case %d: placeholder %d is $%d, want the value %v\nshared: %s\nsent: %v", i, k, num, plainSent[want[k]-1], sql, sent)
			}
		}
		if !slices.Equal(uniq(got), seq(len(sent))) {
			t.Fatalf("case %d: placeholders %v do not take exactly the %d arguments sent", i, uniq(got), len(sent))
		}
		for _, a := range sent {
			// every parameter mentioned twice or more that is not forwarded shares: each scalar value is
			// sent once
			if tok, ok := a.(string); ok && scalarToken.MatchString(tok) && count(sent, tok) != 1 {
				t.Fatalf("case %d: %s is sent %d times", i, tok, count(sent, tok))
			}
		}
		saved += len(plainSent) - len(sent)
	}
	if saved == 0 {
		t.Fatal("no case shared a parameter")
	}
}

var scalarToken = regexp.MustCompile(`_p[0-9]+$`)

// Slot.Param shares on the $N dialect only: a ? dialect (whose generated code the generator never gives a
// Param) writes one placeholder per mention.
func TestShareParamDialects(t *testing.T) {
	t.Parallel()
	desc := &QueryDescriptor{Segments: []string{"a = ", " AND b = ", " AND c = ", ""}, Slots: []Slot{
		{Kind: SlotScalar, Param: 2}, {Kind: SlotScalar}, {Kind: SlotScalar, Param: 2},
	}}
	for dialect, want := range map[Dialect]string{
		DialectDollar:   "a = $1 AND b = $2 AND c = $1",
		DialectQuestion: "a = ? AND b = ? AND c = ?",
	} {
		if got := BuildComposedSQL(desc, nil, dialect); got != want {
			t.Errorf("dialect %v: %q, want %q", dialect, got, want)
		}
	}
}

func uniq(ns []int) []int {
	out := slices.Clone(ns)
	slices.Sort(out)
	return slices.Compact(out)
}

func seq(n int) []int {
	out := make([]int, n)
	for k := range out {
		out[k] = k + 1
	}
	return out
}

func count(vals []any, v any) int {
	c := 0
	for _, x := range vals {
		if x == v {
			c++
		}
	}
	return c
}
