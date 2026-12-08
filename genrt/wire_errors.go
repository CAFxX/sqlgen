package genrt

// Errors of a wire batch, translated into what the sequential path returns for the same failure.

import (
	"strconv"
	"strings"
)

func (op *PipelineOp) stmtName() string {
	if op.Desc == nil {
		return ""
	}
	return op.Desc.Name
}

// pkgName is the name of the generated package that owns the operation's statement ("" for an Abort).
func (op *PipelineOp) pkgName() string {
	if op.Desc == nil {
		return ""
	}
	return op.Desc.Package
}

// qualName is the statement as an error message names it: "pkg.Name".
func (op *PipelineOp) qualName() string { return qualify(op.pkgName(), op.stmtName()) }

// TranslateWireError maps the error a guard raised on the server back to what the caller expects:
// op.AbortErr for an Abort operation, an *AssertionError (with the actual row count) for an operation
// with an assertion. A guard fails its statement with invalid_text_representation (22P02) and an
// unmistakable marker in the message (see writeGuardRaise); nothing else is translated, in particular a
// genuine integer overflow (22003) raised by the caller's own statement passes through unchanged, as on
// the sequential path.
func TranslateWireError(op *PipelineOp, err error) error {
	if err == nil || op == nil {
		return err
	}
	if op.overflowGuard {
		return translateOverflowGuard(op, err)
	}
	if state, ok := sqlState(err); ok && state != "22P02" {
		op.Err = err
		return err
	}
	msg := err.Error()
	if op.nRefs > 0 {
		if aerr := translateRefError(op, msg); aerr != nil {
			op.Err = aerr
			return aerr
		}
	}
	if op.Decorators.IsAbort && op.AbortErr != nil && strings.Contains(msg, wireAbortMarker) {
		op.Err = op.AbortErr
		return op.AbortErr
	}
	if op.Decorators.AssertRows >= 0 {
		if i := strings.Index(msg, wireAssertMarker); i >= 0 {
			aerr := &AssertionError{Statement: op.stmtName(), Package: op.pkgName(), Op: op.opIdx, Label: op.label, Want: op.Decorators.AssertRows}
			// The marker carries the row count the statement produced.
			rest := msg[i+len(wireAssertMarker):]
			n := 0
			for n < len(rest) && rest[n] >= '0' && rest[n] <= '9' {
				n++
			}
			if got, perr := strconv.ParseInt(rest[:n], 10, 64); perr == nil {
				aerr.Got, aerr.GotKnown = got, true
			}
			op.Err = aerr
			return aerr
		}
	}
	op.Err = err
	return err
}

// translateRefError builds the *ArgError of the marker sqlgen:ref:<ID>:<record> that the check of op
// (CheckSQL) raised, or returns nil when msg carries no such marker. The record is 'x<rows>' for a
// producer that did not yield exactly one row.
func translateRefError(op *PipelineOp, msg string) *ArgError {
	i := strings.Index(msg, wireRefMarker)
	if i < 0 {
		return nil
	}
	rest := msg[i+len(wireRefMarker):]
	n := 0
	for n < len(rest) && rest[n] >= '0' && rest[n] <= '9' {
		n++
	}
	id, err := strconv.Atoi(rest[:n])
	if err != nil {
		return nil
	}
	r := op.refByID(id)
	if r == nil {
		return nil
	}
	rest = rest[n:]
	var got int64
	known := false
	if strings.HasPrefix(rest, ":x") {
		rest = rest[2:]
		n = 0
		for n < len(rest) && rest[n] >= '0' && rest[n] <= '9' {
			n++
		}
		got, err = strconv.ParseInt(rest[:n], 10, 64)
		known = err == nil
	}
	return r.argError(op, got, known)
}

// translateOverflowGuard is TranslateWireError for guards rendered for the question dialect, whose only
// possible failure is the constant integer overflow ABS(-9223372036854775808): there is no marker, so an
// overflow of that class on a guarded operation is taken to be the guard.
func translateOverflowGuard(op *PipelineOp, err error) error {
	state, _ := sqlState(err)
	isOverflow := state == "22003"
	if !isOverflow {
		msg := strings.ToLower(err.Error())
		isOverflow = strings.Contains(msg, "sqlstate 22003") ||
			strings.Contains(msg, "integer overflow") ||
			strings.Contains(msg, "bigint out of range")
	}
	if isOverflow {
		if op.Decorators.IsAbort && op.AbortErr != nil {
			op.Err = op.AbortErr
			return op.AbortErr
		}
		if op.Decorators.AssertRows >= 0 {
			op.Err = &AssertionError{Statement: op.stmtName(), Package: op.pkgName(), Op: op.opIdx, Label: op.label, Want: op.Decorators.AssertRows}
			return op.Err
		}
	}
	op.Err = err
	return err
}
