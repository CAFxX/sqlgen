package rt

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// A random statement for the share property: scalar mentions of a few parameters (some forwarded), slices,
// optional blocks (nested), composed queries with parameters of their own, and a keyset predicate. The model
// expands the arguments as the generated code does: one per mention, in slot order, the active blocks only.
type propStmt struct {
	id     string
	desc   *QueryDescriptor
	in     RenderInput
	root   []propItem
	refs   map[int]*argRef // forwarded parameters
	subs   []*propStmt
	params int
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
	groups := propGroups(s.root)
	s.desc = s.build(s.root, groups, true)
	s.in.FlagMask = g.rng.Uint64() & (1<<flags - 1)
	for range slices {
		s.in.SliceLens = append(s.in.SliceLens, 1+g.rng.IntN(3))
	}
	for k := range subs {
		sub := g.stmt(id+"q"+strconv.Itoa(k), depth+1)
		s.subs = append(s.subs, sub)
		s.in.Subs = append(s.in.Subs, Query{desc: sub.desc, in: sub.in})
	}
	if numCols := 1 + g.rng.IntN(3); true {
		for c := range numCols {
			s.desc.OrderCols = append(s.desc.OrderCols, "c"+strconv.Itoa(c))
		}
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
	return s
}

// propGroups numbers the parameters mentioned more than once, in the order of their first mention (the
// generator's shareGroups).
func propGroups(root []propItem) map[int]uint8 {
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
	walk(root)
	groups := map[int]uint8{}
	for _, p := range order {
		if count[p] > 1 {
			groups[p] = uint8(len(groups) + 1)
		}
	}
	return groups
}

func (s *propStmt) build(items []propItem, groups map[int]uint8, root bool) *QueryDescriptor {
	d := &QueryDescriptor{Segments: []string{propSegments[len(items)%len(propSegments)]}}
	if root {
		d.Name, d.SharedParams = s.id, uint8(len(groups))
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

// expand appends the statement's arguments as the generated code does. A value is the string token of its
// parameter (the same for every mention), slice element or cursor value; a forwarded one is its *argRef.
func (s *propStmt) expand(dst *[]any) {
	var walk func([]propItem)
	walk = func(items []propItem) {
		for _, it := range items {
			switch it.kind {
			case SlotScalar:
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
				s.subs[it.sub].expand(dst)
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

// renderProp renders s as the wire path does (forwarded values read their records) with the share groups
// mask, and returns the SQL with the arguments it takes.
func renderProp(t *testing.T, s *propStmt, args []any, mask uint64) (string, []any, *shareState) {
	t.Helper()
	in := s.in
	in.Share = mask
	refs := newRefSlots(args)
	types := make([]string, len(args))
	for k := range types {
		types[k] = "int8"
	}
	st := newShareState(DialectDollar, mask)
	var b strings.Builder
	if _, err := streamOpSQL(&b, DialectDollar, s.desc, &in, nil, false, nil, 0, refs, types, st); err != nil {
		t.Fatal(err)
	}
	var drops []int32
	if st != nil {
		drops = st.drops
	}
	var sent []any
	for _, a := range appendKept(nil, args, drops) {
		if _, ok := a.(*argRef); !ok {
			sent = append(sent, a)
		}
	}
	return b.String(), sent, st
}

// TestSharePropertyRenderAgreesWithExpansion: for random statements and share masks, the shared rendering
// binds, placeholder by placeholder, the same values as the rendering with one placeholder per mention
// does with the expanded arguments; it takes every argument it is sent; a sharing group's value is sent once;
// and the arguments the sequential path drops for the shape (decide) are the ones the rendering dropped.
func TestSharePropertyRenderAgreesWithExpansion(t *testing.T) {
	t.Parallel()
	const n = 2000
	g := &propGen{rng: rand.New(rand.NewPCG(5, 8))}
	shared := 0
	for i := range n {
		s := g.stmt("s"+strconv.Itoa(i)+"_", 0)
		var args []any
		s.expand(&args)

		plainSQL, plainArgs, _ := renderProp(t, s, args, 0)
		want := placeholders(t, plainSQL)
		bound := make([]any, len(want))
		for k, num := range want {
			bound[k] = plainArgs[num-1]
		}
		if !slices.Equal(uniq(want), seq(len(plainArgs))) {
			t.Fatalf("case %d: unshared %q does not take exactly its %d arguments", i, plainSQL, len(plainArgs))
		}

		_, m := renderMentions(s.desc, &s.in)
		types := make([]string, len(args))
		for k := range types {
			types[k] = []string{"int8", "text"}[g.rng.IntN(2)]
		}
		for _, mask := range []uint64{g.rng.Uint64(), ^uint64(0), shareMask(m, types)} {
			sql, sent, st := renderProp(t, s, args, mask)
			got := placeholders(t, sql)
			if len(got) != len(want) {
				t.Fatalf("case %d mask %x: %d placeholders, unshared has %d\nshared:   %s\nunshared: %s", i, mask, len(got), len(want), sql, plainSQL)
			}
			for k, num := range got {
				if num < 1 || num > len(sent) || sent[num-1] != bound[k] {
					t.Fatalf("case %d mask %x: placeholder %d is $%d, want the value %v\nshared: %s\nsent: %v", i, mask, k, num, bound[k], sql, sent)
				}
			}
			if !slices.Equal(uniq(got), seq(len(sent))) {
				t.Fatalf("case %d mask %x: placeholders %v do not take exactly the %d arguments sent", i, mask, uniq(got), len(sent))
			}
			for gr, ns := range m {
				if mask&(1<<gr) == 0 || len(ns) < 2 {
					continue
				}
				if tok, ok := args[ns[0]-1].(string); ok {
					if c := count(sent, tok); c != 1 {
						t.Fatalf("case %d mask %x: group %d (%s) is sent %d times", i, mask, gr, tok, c)
					}
					shared++
				}
			}
			if s.hasRefs() {
				continue // the sequential path never sees a forwarded value
			}
			var drops []int32
			if st != nil {
				drops = st.drops
			}
			if d := decide(mask, m); mask == shareMask(m, types) && !slices.Equal(d.drops, drops) {
				t.Fatalf("case %d: decide drops %v, the rendering dropped %v", i, d.drops, drops)
			}
		}
	}
	if shared == 0 {
		t.Fatal("no case shared a parameter")
	}
}

func (s *propStmt) hasRefs() bool {
	if len(s.refs) > 0 {
		return true
	}
	for _, sub := range s.subs {
		if sub.hasRefs() {
			return true
		}
	}
	return false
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
