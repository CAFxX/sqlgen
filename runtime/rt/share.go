package rt

// One placeholder per parameter (the $N dialect). A parameter that a statement mentions several times as a
// scalar (Slot.Param) is sent once: every mention writes the $N of the first one. That is sound only when
// the server gives every mention the same type: a shared $N takes the type the server infers for one of its
// contexts, so a value compared with a real and a double precision column, or with a timestamp and a
// timestamptz one, silently becomes another value in one of them (and text against jsonb or bigint fails).
// An explicit cast does not help: the value already arrived as the other type. So the runtime shares the
// mentions of a parameter only when the server typed all of them alike in the statement with one
// placeholder per mention, which it describes once per statement shape: on the sequential path by a PREPARE
// under a scratch name (describeByPrepare; the decision is cached per shape, shareDecision), on the
// single-round-trip path by the pipeliner's DescribeParams (describeParamTypes, whose types are cached per
// shape). Whatever cannot be decided runs with one placeholder per mention, as before.
//
// The expanded argument list keeps one argument per mention (the generated code, and the ? dialects, which
// never share, are unchanged): rendering the shared statement records which arguments it no longer takes
// (shareState.drops), and the runtime leaves them out of what it sends.

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// maxShareGroups bounds the share groups of one operation (RenderInput.Share is a 64-bit mask): the
// repeated parameters beyond it keep one placeholder per mention.
const maxShareGroups = 64

// shareState follows the repeated parameters through the rendering of one operation, its composed queries
// included.
type shareState struct {
	mask uint64 // the share groups whose mentions reuse the $N of the first one (RenderInput.Share)
	next int    // the share group of Slot.Param 1 in the next scope entered
	// first is, per share group that shares, the $N written for its first mention (0: none yet).
	first [maxShareGroups]int32
	// drops are the 0-based positions, ascending, of the arguments whose mention reused an earlier $N.
	drops []int32
	// mentions, when recording (non-nil), receives per share group the 1-based argument positions of its
	// mentions.
	mentions *shareMentions
}

// shareMentions are the argument positions (1-based) of the mentions of each share group.
type shareMentions [maxShareGroups][]int32

// newShareState returns the state for rendering with the share groups mask, nil when nothing is shared.
func newShareState(dialect Dialect, mask uint64) *shareState {
	if mask == 0 || dialect != DialectDollar {
		return nil
	}
	return &shareState{mask: mask}
}

// enterScope numbers the share groups of the repeated parameters of desc, the statement or a composed
// query being entered, after those of the scopes before: it returns the share group of its Slot.Param 1.
func (st *shareState) enterScope(desc *QueryDescriptor) int {
	if st == nil || desc == nil {
		return 0
	}
	base := st.next
	st.next += int(desc.SharedParams)
	return base
}

// dropped is the number of arguments left out so far.
func (st *shareState) dropped() int {
	if st == nil {
		return 0
	}
	return len(st.drops)
}

// mention deals with a mention of the repeated parameter param at cur's argument: it records it, and when
// its share group shares and an earlier mention was written, leaves the argument out and returns the $N of
// that first mention. Otherwise it returns 0 and the caller writes a placeholder of its own.
func (st *shareState) mention(cur *streamCursor, param uint8) int {
	g := cur.groupBase + int(param) - 1
	if g >= maxShareGroups {
		return 0
	}
	if st.mentions != nil {
		st.mentions[g] = append(st.mentions[g], int32(cur.paramIdx))
	}
	if st.mask&(1<<g) == 0 {
		return 0
	}
	if n := st.first[g]; n != 0 {
		st.drops = append(st.drops, int32(cur.paramIdx-1))
		return int(n)
	}
	st.first[g] = int32(cur.num(cur.paramIdx))
	return 0
}

// mayShare reports whether desc, with in, has a repeated parameter (its composed queries included): only
// then can a share group share.
func mayShare(desc *QueryDescriptor, in *RenderInput) bool {
	if desc == nil {
		return false
	}
	if desc.SharedParams > 0 {
		return true
	}
	for i := range in.Subs {
		if s := &in.Subs[i]; mayShare(s.desc, &s.in) {
			return true
		}
	}
	return false
}

// renderMentions renders desc with in for the $N dialect with one placeholder per mention (in.Share is
// ignored: the text is BuildComposedSQL's for in.Share 0) and returns it with the mentions of its share
// groups.
func renderMentions(desc *QueryDescriptor, in *RenderInput) (string, *shareMentions) {
	plain := *in
	plain.Share = 0
	st := &shareState{mentions: new(shareMentions)}
	var b strings.Builder
	b.Grow(estimateOpBytes(desc, &plain, nil))
	_, _ = streamOpSQL(&b, DialectDollar, desc, &plain, nil, false, nil, 0, nil, nil, st)
	return b.String(), st.mentions
}

// repeats reports whether a share group has two mentions at least.
func (m *shareMentions) repeats() bool {
	for _, ns := range m {
		if len(ns) > 1 {
			return true
		}
	}
	return false
}

// shareMask is the gate: the share groups among m, with two mentions at least, whose every mention the
// server gave the same known type (types[n-1] is the type of argument n, "" for one it could not name).
func shareMask(m *shareMentions, types []string) uint64 {
	var mask uint64
	for g, ns := range m {
		if len(ns) < 2 {
			continue
		}
		t := typeOfArg(types, ns[0])
		same := t != ""
		for _, n := range ns[1:] {
			same = same && typeOfArg(types, n) == t
		}
		if same {
			mask |= 1 << g
		}
	}
	return mask
}

func typeOfArg(types []string, n int32) string {
	if n < 1 || int(n) > len(types) {
		return ""
	}
	return types[n-1]
}

// shareDecision is how a statement shape runs on the sequential path: mask is its RenderInput.Share, drops
// the 0-based positions, ascending, of the arguments the shared statement does not take (all mentions of
// a sharing group but its first).
type shareDecision struct {
	mask  uint64
	drops []int32
}

// unshared is the decision for a shape whose parameters keep one placeholder per mention.
var unshared = &shareDecision{}

// decide returns the decision for the share groups mask of a statement whose mentions are m.
func decide(mask uint64, m *shareMentions) *shareDecision {
	if mask == 0 {
		return unshared
	}
	d := &shareDecision{mask: mask}
	for g, ns := range m {
		if mask&(1<<g) != 0 && len(ns) > 1 {
			for _, n := range ns[1:] {
				d.drops = append(d.drops, n-1)
			}
		}
	}
	slices.Sort(d.drops)
	return d
}

// shareKey identifies a statement shape among the decisions: its structural key, or (a key that is not
// exact) its plain SQL.
type shareKey struct {
	key   VariantKey
	plain string
}

func (c *StmtCache) lookupShare(k shareKey) *shareDecision {
	c.paramTypesMu.Lock()
	defer c.paramTypesMu.Unlock()
	return c.shares[k]
}

// storeShare caches a decision made from a description asked for in epoch (see storeParamTypes); a full
// map is emptied.
func (c *StmtCache) storeShare(epoch uint64, k shareKey, d *shareDecision) {
	c.paramTypesMu.Lock()
	defer c.paramTypesMu.Unlock()
	if epoch != c.paramEpoch {
		return
	}
	if c.shares == nil || len(c.shares) >= maxParamTypeShapes {
		c.shares = make(map[shareKey]*shareDecision)
	}
	c.shares[k] = d
}

// shareDecisionFor returns the decision for the shape (key, in) of desc on the sequential path, making it
// the first time: it renders the statement with one placeholder per mention and, when a parameter is
// repeated, describes it (describeSequential). nil when nothing can be shared. An error is the
// statement's: a transaction that could not begin its level, or a statement the server rejected inside a
// transaction (whose description then aborted it).
func (c *StmtCache) shareDecisionFor(ctx context.Context, db *sql.DB, tc *TxStmtCache, key VariantKey, dialect Dialect,
	desc *QueryDescriptor, in *RenderInput,
) (*shareDecision, error) {
	if c == nil || dialect != DialectDollar || !mayShare(desc, in) {
		return nil, nil
	}
	var k shareKey
	var plain string
	var m *shareMentions
	if key.IsExact() {
		k.key = key.withShare(0)
	} else {
		plain, m = renderMentions(desc, in)
		k.plain = plain
	}
	if d := c.lookupShare(k); d != nil {
		return d, nil
	}
	if m == nil {
		plain, m = renderMentions(desc, in)
	}
	epoch := c.paramTypesEpoch()
	if !m.repeats() || !describable(desc) {
		c.storeShare(epoch, k, unshared)
		return unshared, nil
	}
	types, err := c.describeSequential(ctx, db, tc, plain)
	switch {
	case err == nil:
		d := decide(shareMask(m, types), m)
		c.storeShare(epoch, k, d)
		return d, nil
	case errors.Is(err, errNotDescribable):
		c.storeShare(epoch, k, unshared)
	case tc != nil:
		return nil, err
	case definitive(err):
		c.storeShare(epoch, k, unshared)
	}
	return unshared, nil
}

// describable reports whether desc can be described on the sequential path (describeByPrepare): a
// statement PREPARE takes, on an engine whose pg_prepared_statements can be read. CockroachDB's cannot: reading
// the parameter_types of a statement that takes a real fails with an internal error (SQLSTATE XX000, v25.2),
// which aborts the transaction it is read in; its statements share their placeholders on the wire path only.
func describable(desc *QueryDescriptor) bool {
	if desc.engine == EngineCockroachDB {
		return false
	}
	switch desc.StmtVerb {
	case VerbSelect, VerbInsert, VerbUpdate, VerbDelete:
		return true
	}
	return false
}

// definitive reports whether err, a failed description, would fail again: the server rejected the statement
// (a syntax or access rule violation, a feature it does not support), so the shape runs unshared for good.
// Anything else (a connection that failed, a canceled context) is tried again by the next call.
func definitive(err error) bool {
	var st interface{ SQLState() string }
	if !errors.As(err, &st) {
		return false
	}
	s := st.SQLState()
	return strings.HasPrefix(s, "42") || strings.HasPrefix(s, "0A")
}

// describeSequential describes the parameters of plain for the sequential path: inside the call's
// transaction (once its level is established), or on a connection of the pool.
func (c *StmtCache) describeSequential(ctx context.Context, db *sql.DB, tc *TxStmtCache, plain string) ([]string, error) {
	var s sqlSession
	switch {
	case tc != nil:
		if err := tc.materialize(ctx); err != nil {
			return nil, &establishError{err}
		}
		s = tc.tx
	case db == nil:
		return nil, errors.New("sqlgen: no connection to describe the statement on")
	default:
		conn, err := db.Conn(ctx)
		if err != nil {
			return nil, err
		}
		defer func() { _ = conn.Close() }()
		s = conn
	}
	if ok, err := c.describesOn(ctx, s); !ok || err != nil {
		return nil, cmp.Or(err, errNotDescribable)
	}
	c.shareDescribes.Add(1)
	return describeByPrepare(ctx, s, plain)
}

// errNotDescribable: the server's pg_prepared_statements cannot be read (describable).
var errNotDescribable = errors.New("sqlgen: the server cannot describe a prepared statement")

// describesOn reports whether the server behind s can be described by describeByPrepare: not CockroachDB
// (describable), which a package generated for PostgreSQL may run on. It asks once per cache.
func (c *StmtCache) describesOn(ctx context.Context, s sqlSession) (bool, error) {
	switch c.shareServer.Load() {
	case serverDescribes:
		return true, nil
	case serverNoDescribe:
		return false, nil
	}
	rows, err := s.QueryContext(ctx, "SELECT version()")
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	var version string
	if rows.Next() {
		if err := rows.Scan(&version); err != nil {
			return false, err
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	if strings.HasPrefix(version, "CockroachDB") {
		c.shareServer.Store(serverNoDescribe)
		return false, nil
	}
	c.shareServer.Store(serverDescribes)
	return true, nil
}

// The values of StmtCache.shareServer: whether its server can be described (describesOn); 0 not yet known.
const (
	serverDescribes uint32 = 1 + iota
	serverNoDescribe
)

// establishError is the failure of a transaction to establish its level before a describe, which the call
// returns as it is (as it does when that fails before the statement); a statement error is observed.
type establishError struct{ err error }

func (e *establishError) Error() string { return e.err.Error() }
func (e *establishError) Unwrap() error { return e.err }

// observeShareErr returns err, the failure of shareCall, as the call's error.
func observeShareErr(tc *TxStmtCache, desc *QueryDescriptor, err error) error {
	if e, ok := err.(*establishError); ok {
		return e.err
	}
	return tc.Observe(desc.dbEngine(), err)
}

// sqlSession is what describeByPrepare runs on: a transaction or a connection of the pool.
type sqlSession interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// describeNames numbers the scratch names of describeByPrepare: a name a failed DEALLOCATE left behind in
// a session is never used again.
var describeNames atomic.Uint64

// describeByPrepare returns the types the server gives the parameters of plain, one per $N (as the server
// spells them: only their equality matters), by preparing it under a scratch name in s and reading
// pg_prepared_statements (three round trips, once per statement shape). Inside a transaction, a statement
// the server rejects aborts it, with the error the statement itself would have had.
func describeByPrepare(ctx context.Context, s sqlSession, plain string) ([]string, error) {
	name := "_sqlgen_share_" + strconv.FormatUint(describeNames.Add(1), 10)
	if _, err := s.ExecContext(ctx, "PREPARE "+name+" AS "+plain); err != nil {
		return nil, err
	}
	defer func() {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		_, _ = s.ExecContext(dctx, "DEALLOCATE "+name)
		cancel()
	}()
	rows, err := s.QueryContext(ctx, "SELECT u.t::text FROM pg_prepared_statements AS p, unnest(p.parameter_types) WITH ORDINALITY AS u(t, n) WHERE p.name = $1 ORDER BY u.n", name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var types []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return nil, err
		}
		types = append(types, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return types, nil
}

// sharedCall is a sequential statement call with the repeated parameters of its shape sharing their $N:
// the key and the input of the shared variant, and the arguments it takes (in buf, which release returns
// to the pool).
type sharedCall struct {
	key  VariantKey
	in   RenderInput
	args []any
	buf  *[]any
}

func (sc *sharedCall) release() {
	if sc != nil {
		ReleaseArgs(sc.buf)
	}
}

// shareCall returns the call of desc (key, in, args) as its shape's decision runs it, nil when it shares
// nothing. An error is the statement's (shareDecisionFor).
func (c *StmtCache) shareCall(ctx context.Context, db *sql.DB, tc *TxStmtCache, key VariantKey, dialect Dialect,
	desc *QueryDescriptor, in *RenderInput, args []any,
) (*sharedCall, error) {
	d, err := c.shareDecisionFor(ctx, db, tc, key, dialect, desc, in)
	if err != nil || d == nil || d.mask == 0 {
		return nil, err
	}
	if last := d.drops[len(d.drops)-1]; int(last) >= len(args) {
		return nil, fmt.Errorf("sqlgen: internal error: statement %s: the shared parameters leave out argument %d of %d", desc.QualifiedName(), last+1, len(args))
	}
	sc := &sharedCall{key: key.withShare(d.mask), in: *in, buf: AcquireArgsCap(len(args) - len(d.drops))}
	sc.in.Share = d.mask
	sc.args = appendKept(*sc.buf, args, d.drops)
	*sc.buf = sc.args
	return sc, nil
}

// appendKept appends to dst the arguments of args whose positions are not in drops (ascending) and returns
// it.
func appendKept(dst, args []any, drops []int32) []any {
	for k, a := range args {
		if len(drops) > 0 && int(drops[0]) == k {
			drops = drops[1:]
			continue
		}
		dst = append(dst, a)
	}
	return dst
}
