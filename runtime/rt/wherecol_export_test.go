package rt

import "strconv"

// WhereCol is CondOf for the tests of the renderers, which write their SQL here: it takes no descriptor
// and counts the placeholders at run time. No exported API of the package takes SQL text but CondOf, which
// generated code calls.
func (f *RowFuture[T]) WhereCol(sqlPred string, args ...any) PipelineCond {
	if f == nil {
		return PipelineCond{kind: CondColPred}
	}
	return testCond(f.pl, f.op, sqlPred, args)
}

// WhereCol is RowFuture.WhereCol for a "many" statement.
func (f *SliceFuture[T]) WhereCol(sqlPred string, args ...any) PipelineCond {
	if f == nil {
		return PipelineCond{kind: CondColPred}
	}
	return testCond(f.pl, f.op, sqlPred, args)
}

func testCond(pl *Pipeline, op *PipelineOp, sqlPred string, args []any) PipelineCond {
	if n := len(PredPlaceholders(sqlPred)); n != len(args) && pl != nil {
		pl.SetBuildError(InvalidArgument("condition: the predicate " + strconv.Quote(sqlPred) + " has " +
			strconv.Itoa(n) + " '?' placeholders but " + strconv.Itoa(len(args)) + " arguments were given"))
	}
	return colPredCond(pl, op, sqlPred, args)
}
