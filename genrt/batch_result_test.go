package genrt

import (
	"database/sql"
	"errors"
	"testing"
)

type errResult struct{ rowsErr, idErr error }

func (r errResult) RowsAffected() (int64, error) { return 0, r.rowsErr }
func (r errResult) LastInsertId() (int64, error) { return 0, r.idErr }

// A chunk whose driver cannot report the affected rows must not make the aggregate look like a clean,
// smaller count: the error has to surface from RowsAffected.
func TestBatchExecResultReportsRowsAffectedErrors(t *testing.T) {
	t.Parallel()
	unsupported := errors.New("rows affected unsupported")
	var br BatchExecResult
	br.add(errResult{})
	br.add(errResult{rowsErr: unsupported})
	br.add(errResult{})
	if _, err := br.RowsAffected(); !errors.Is(err, unsupported) {
		t.Fatalf("RowsAffected error = %v, want %v", err, unsupported)
	}
}

func TestReleaseRowsIsIdempotent(t *testing.T) {
	t.Parallel()
	ms := newManagedStmt(nil, 2)
	call := Call{ms: ms}
	var rows *sql.Rows
	ReleaseRows(nil, EngineSQLite, &rows, &call, nil)
	ReleaseRows(nil, EngineSQLite, &rows, &call, nil) // already cleared: must not release again
	if call.ms != nil {
		t.Fatal("ReleaseRows must clear the statement pointer")
	}
	if got := ms.refs.Load(); got != 1 {
		t.Fatalf("refs = %d, want 1: the second ReleaseRows released again", got)
	}
	probe := newManagedStmt(nil, 1)
	probeCall := Call{ms: probe}
	ReleaseRows(nil, EngineSQLite, &rows, &probeCall, nil)
	if got := probe.refs.Load(); got != 0 {
		t.Fatalf("refs = %d, want 0 after one release", got)
	}
	var nilRows *sql.Rows
	var nilCall Call
	ReleaseRows(nil, EngineSQLite, &nilRows, &nilCall, nil)
}
