package rt

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestBind(t *testing.T) {
	t.Parallel()
	forwarded := fwdRow(fwdPipeline(EnginePostgres), fwdInsertOrder, "a").Arg()
	for _, tc := range []struct {
		name string
		bind func(dst *[]any) error
		want []any
		err  string
	}{
		{"the zero value", func(dst *[]any) error { return Bind(dst, "p.S", "F", Val(int64(0))) }, []any{int64(0)}, ""},
		{"NULL", func(dst *[]any) error { return Bind(dst, "p.S", "F", Val[*int64](nil)) }, []any{(*int64)(nil)}, ""},
		{"unset", func(dst *[]any) error { return Bind(dst, "p.S", "F", Arg[int64]{}) }, nil,
			"sqlgen: invalid argument: p.S: F: not set (the zero runtime.Arg); write runtime.Val or runtime.Null"},
		{"unset nullable", func(dst *[]any) error { return Bind(dst, "p.S", "F", Arg[*int64]{}) }, nil,
			"sqlgen: invalid argument: p.S: F: not set (the zero runtime.Arg); write runtime.Val or runtime.Null"},
		{"forwarded", func(dst *[]any) error { return Bind(dst, "p.S", "F", forwarded) }, nil,
			"sqlgen: invalid argument: p.S: F: forwarded from a pipeline operation: only a pipeline step of a parameter declared Arg[T] takes it"},
	} {
		var dst []any
		err := tc.bind(&dst)
		if len(dst) != len(tc.want) || len(dst) == 1 && dst[0] != tc.want[0] {
			t.Errorf("%s: bound %#v, want %#v", tc.name, dst, tc.want)
		}
		if tc.err == "" && err != nil || tc.err != "" && (!errors.Is(err, ErrInvalidArgument) || err.Error() != tc.err) {
			t.Errorf("%s: err = %v, want %q", tc.name, err, tc.err)
		}
	}
}

// ErrEmptySliceParam and ErrUninitializedQuery are members of the ErrInvalidArgument family, and distinct.
func TestArgumentErrorFamily(t *testing.T) {
	t.Parallel()
	var zero Query
	var dst []any
	empty := EmptySliceError("p.S", "IDs")
	uninit := AppendQueryArgs(&zero, &dst, EngineSQLite, "p.S", "Sub")
	other := ArgumentError("p.S", "F", "wrong")
	for _, tc := range []struct {
		err    error
		text   string
		is, no []error
	}{
		{ErrEmptySliceParam, "slice parameter cannot be empty", []error{ErrEmptySliceParam, ErrInvalidArgument}, []error{ErrUninitializedQuery}},
		{ErrUninitializedQuery, "curried Query argument is uninitialized", []error{ErrUninitializedQuery, ErrInvalidArgument}, []error{ErrEmptySliceParam}},
		{empty, "p.S: IDs: slice parameter cannot be empty", []error{ErrEmptySliceParam, ErrInvalidArgument}, []error{ErrUninitializedQuery}},
		{uninit, "p.S: Sub: curried Query argument is uninitialized", []error{ErrUninitializedQuery, ErrInvalidArgument}, []error{ErrEmptySliceParam}},
		{other, "p.S: F: wrong", []error{ErrInvalidArgument}, []error{ErrEmptySliceParam, ErrUninitializedQuery}},
		{ErrInvalidArgument, "", []error{ErrInvalidArgument}, []error{ErrEmptySliceParam, ErrUninitializedQuery}},
	} {
		want := strings.TrimSuffix("sqlgen: invalid argument: "+tc.text, ": ")
		if tc.err.Error() != want {
			t.Errorf("%q, want %q", tc.err, want)
		}
		for _, target := range tc.is {
			if !errors.Is(tc.err, target) {
				t.Errorf("%q does not match %q", tc.err, target)
			}
		}
		for _, target := range tc.no {
			if errors.Is(tc.err, target) {
				t.Errorf("%q matches %q", tc.err, target)
			}
		}
	}
}

// A refused Arg fails the pipeline before anything reaches the driver, whatever the path the pipeline would
// have taken: no BEGIN, no statement, no batch.
func TestRefusedArgSendsNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name         string
		wire, wireTx bool
	}{{name: "sequential"}, {name: "wire", wire: true}, {name: "wire transaction", wire: true, wireTx: true}} {
		for _, ownTx := range []bool{false, true} {
			cfg := &mockDriverConfig{enableWire: tc.wire, enableWireTx: tc.wireTx}
			db := newMockDB(t, cfg)
			cache := NewStmtCache()
			queue := func(p *Pipeline) {
				fwdPlain(p, fwdInsertPlain, "queued before")
				fwdExec(p, fwdInsertLine, int64(1), bound(p, Arg[string]{}), int64(1))
			}
			var err error
			if ownTx {
				err = RunPipelineTx(ctx, db, cache, nil, false, EnginePostgres, nil, nil, func(p *Pipeline) error { queue(p); return nil })
			} else {
				p := NewPipeline(ctx, db, cache, nil, false, EnginePostgres)
				queue(p)
				err = p.Flush()
			}
			if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "p.S: F: not set") {
				t.Errorf("%s, own transaction %v: err = %v", tc.name, ownTx, err)
			}
			if n := cfg.beginCalls.Load() + cfg.prepareCalls.Load() + cfg.execCalls.Load() + cfg.queryCalls.Load() +
				cfg.wireCalls.Load() + cfg.wireTxCalls.Load(); n != 0 {
				t.Errorf("%s, own transaction %v: %d calls reached the driver", tc.name, ownTx, n)
			}
		}
	}
}

// The producer-side refusals name the producing statement and the method; a handle that cannot queue is
// reported as such, not as a forwarding mistake.
func TestForwardRefusalsNameTheStatement(t *testing.T) {
	t.Parallel()
	p := fwdPipeline(EnginePostgres)
	fwdPlain(p, fwdInsertPlain, "a").LastInsertIDArg()
	if want := "sqlgen: invalid argument: InsertPlain: LastInsertIDArg: the $N dialect"; !strings.HasPrefix(p.buildErr.Error(), want) {
		t.Errorf("%v, want %s...", p.buildErr, want)
	}
	p = fwdPipeline(EnginePostgres)
	p.QueueExecNoop().LastInsertIDArg()
	if want := "sqlgen: invalid argument: operation 0: LastInsertIDArg: the $N dialect"; !strings.HasPrefix(p.buildErr.Error(), want) {
		t.Errorf("%v, want %s...", p.buildErr, want)
	}
	p = fwdPipeline(EngineSQLite)
	_ = fwdRow(p, fwdGetTwo).Arg()
	if want := "sqlgen: invalid argument: GetTwo: Arg: returns 2 columns; only the value of a statement with exactly one output column can be forwarded"; p.buildErr.Error() != want {
		t.Errorf("%v, want %s", p.buildErr, want)
	}
	p = fwdPipeline(EnginePostgres)
	outer := p
	cond := fwdRow(p, fwdGetOrder, "a").Found()
	p.If(cond, func(arm *Pipeline) {
		a := fwdRow(arm, fwdGetOrder, "b").Arg()
		fwdExec(outer, fwdInsertLine, bound(outer, a), "s", int64(1))
	})
	if p.buildErr == nil || !strings.Contains(p.buildErr.Error(), "outer pipeline handle") {
		t.Errorf("queuing on the outer handle: %v", p.buildErr)
	}
}
