package genrt

import (
	"strconv"
	"strings"
)

// WhereCol is CondOf for the tests of the renderers, which write their SQL here: it takes no descriptor
// and counts the placeholders at run time. No exported API of the package takes SQL text but CondOf, which
// generated code calls.
func (f *RowFuture[T]) WhereCol(sqlPred string, args ...any) PipelineCond {
	if f == nil {
		return PipelineCond{kind: condColPred}
	}
	return testCond(f.pl, f.op, sqlPred, args)
}

// WhereCol is RowFuture.WhereCol for a "many" statement.
func (f *SliceFuture[T]) WhereCol(sqlPred string, args ...any) PipelineCond {
	if f == nil {
		return PipelineCond{kind: condColPred}
	}
	return testCond(f.pl, f.op, sqlPred, args)
}

func testCond(pl *Pipeline, op *PipelineOp, sqlPred string, args []any) PipelineCond {
	sqlPred = markPred(sqlPred)
	if n := strings.Count(sqlPred, string(rune(PredMarker))); n != len(args) && pl != nil {
		pl.setBuildError(invalidArgument("condition: the predicate " + strconv.Quote(sqlPred) + " has " +
			strconv.Itoa(n) + " '?' placeholders but " + strconv.Itoa(len(args)) + " arguments were given"))
	}
	return colPredCond(pl, op, sqlPred, args)
}

// markPred replaces every '?' of s outside '...' strings and "..." / `...` identifiers with a PredMarker,
// as the generator places them.
func markPred(s string) string {
	b := []byte(s)
	var q byte
	for i, c := range b {
		switch {
		case q != 0:
			if c == q {
				q = 0
			}
		case c == '\'' || c == '"' || c == '`':
			q = c
		case c == '?':
			b[i] = PredMarker
		}
	}
	return string(b)
}
