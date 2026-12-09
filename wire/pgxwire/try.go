package pgxwire

// Batches with Try blocks (genrt.WireTry): the runtime renders the blocks into statements around the operations, and
// cuts the batch into segments with Syncs; the driver sends them like any batch (batch.go). An error ends a segment,
// not the batch: the batch failed when an error other than one the blocks raise on purpose (genrt.TryStep.Caught)
// happened, and the first one is its failure.

import (
	"cmp"

	"github.com/CAFxX/sqlgen/genrt"
)

// RunsTryBlocks implements wire.TryPipeliner: the Try blocks of a pipeline run in its one batch.
func (c *conn) RunsTryBlocks() bool { return true }

// hasTry reports whether the runtime lowered Try blocks into ops.
func hasTry(ops []genrt.PipelineOp) bool {
	for i := range ops {
		if ops[i].Try != nil {
			return true
		}
	}
	return false
}

// savepoints tracks, while a batch is built, the savepoints of the driver's own that undo a failed assertion or
// Abort in a transaction the caller began, and the Try blocks open around the statement being added.
type savepoints struct {
	first  string   // the earliest of the driver's own outside every block: the batch ends by releasing it
	open   []string // the savepoints that begin the Try blocks open, outermost first
	blocks bool     // a block began
}

// guard returns what the recovery of a failure behind the driver's savepoint name releases: the earliest
// savepoint the batch set that is still there, so that none of them outlives the batch.
func (s *savepoints) guard(name string) (release string) {
	switch {
	case s.first != "":
		return s.first
	case len(s.open) > 0: // a failure in an Else that no block catches: its block's savepoints are still there
		return s.open[0]
	}
	s.first = name
	return name
}

// step adds a statement of the Try blocks.
func (b *batchBuilder) step(s *genrt.TryStep, refs *[]stmtRef, sp *savepoints) {
	switch s.Kind {
	case genrt.TryStepSync:
		b.stmts = append(b.stmts, queuedStmt{sync: true})
		*refs = append(*refs, stmtRef{role: roleSync})
		return
	case genrt.TryStepOpen:
		sp.open, sp.blocks = append(sp.open, s.Savepoint), true
	case genrt.TryStepClose:
		sp.open = sp.open[:len(sp.open)-1]
	}
	ref := stmtRef{role: rolePlain}
	if s.Kind == genrt.TryStepVerdict || s.Kind == genrt.TryStepSkip {
		ref = stmtRef{role: roleRaise, step: s}
	}
	if s.Undo != "" {
		ref.undo, ref.release = s.Undo, cmp.Or(sp.first, s.Undo)
	}
	b.exec(s.SQL, nil, nil)
	*refs = append(*refs, ref)
}
