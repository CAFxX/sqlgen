package crosspkg_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/a"
	"github.com/CAFxX/sqlgen/internal/crosspkg/testdata/b"
	"github.com/CAFxX/sqlgen/runtime"
)

// Packages a and b both generate a statement called Touch. A failure in a pipeline that queues both names the
// package of the statement that failed, in the message and in the error's fields, while Statement stays the
// bare name (the machine-readable key; Package qualifies it).
func TestErrorsNameThePackageOfTheStatement(t *testing.T) {
	t.Parallel()
	db := openDB(t)
	qa := a.New(db)
	ctx := context.Background()

	t.Run("assertion", func(t *testing.T) {
		for pkg, queue := range map[string]func(p *a.Pipeline){
			"a": func(p *a.Pipeline) { p.Touch("x", 99).AssertRows(1).Label("lbl") },
			"b": func(p *a.Pipeline) { b.WrapPipeline(p.Runtime()).Touch("x", 99).AssertRows(1).Label("lbl") },
		} {
			err := qa.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
				p.Touch("first", 1)
				queue(p)
				return nil
			})
			var ae *runtime.AssertionError
			if !errors.As(err, &ae) || !errors.Is(err, runtime.ErrAssertionFailed) {
				t.Fatalf("%s: err = %v, want an AssertionError", pkg, err)
			}
			if ae.Statement != "Touch" || ae.Package != pkg || ae.Op != 1 || ae.Label != "lbl" {
				t.Errorf("%s: %+v", pkg, ae)
			}
			if want := `statement "` + pkg + `.Touch", operation 1 ("lbl")`; !strings.Contains(err.Error(), want) {
				t.Errorf("%s: message %q lacks %q", pkg, err, want)
			}
		}
	})

	t.Run("forwarded value", func(t *testing.T) {
		err := qa.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
			none := b.WrapPipeline(p.Runtime()).GrpOf(99)
			p.SetGrp(none.Arg(), 1)
			return nil
		})
		var ae *runtime.ArgError
		if !errors.As(err, &ae) || !errors.Is(err, runtime.ErrArgUnresolved) {
			t.Fatalf("err = %v, want an ArgError", err)
		}
		if ae.Statement != "SetGrp" || ae.Package != "a" || ae.Producer != "GrpOf" || ae.ProducerPackage != "b" {
			t.Errorf("%+v", ae)
		}
		if want := `statement "a.SetGrp", operation 1: its producer, statement "b.GrpOf", operation 0`; !strings.Contains(err.Error(), want) {
			t.Errorf("message %q lacks %q", err, want)
		}
	})

	t.Run("queued after the pipeline ran", func(t *testing.T) {
		p := qa.Pipeline(ctx)
		if err := p.Flush(); err != nil {
			t.Fatal(err)
		}
		_, err := b.WrapPipeline(p.Runtime()).Touch("late", 1).Result()
		var re *runtime.PipelineRanError
		if !errors.As(err, &re) || re.Statement != "Touch" || re.Package != "b" || !strings.Contains(err.Error(), `statement "b.Touch"`) {
			t.Errorf("err = %v (%+v)", err, re)
		}
	})

	t.Run("invalid argument", func(t *testing.T) {
		p1 := qa.Pipeline(ctx)
		stale := b.WrapPipeline(p1.Runtime()).GrpOf(1)
		if err := p1.Flush(); err != nil {
			t.Fatal(err)
		}
		err := qa.PipelineTx(ctx, nil, func(p *a.Pipeline) error {
			p.SetGrp(stale.Arg(), 1)
			return nil
		})
		if !errors.Is(err, runtime.ErrInvalidArgument) || !strings.Contains(err.Error(), "a.SetGrp: G: forwards a value from another pipeline") {
			t.Errorf("err = %v, want ErrInvalidArgument naming a.SetGrp", err)
		}
	})
}
