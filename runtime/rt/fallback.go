package rt

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
)

// FallbackReason says why a pipeline ran statement by statement instead of in a single round trip. It is
// a closed set: CacheStats counts the sequential flushes of each (no strings, no map), and the error a
// runtime.WireRequired pipeline returns carries the detail of the one that applied.
type FallbackReason uint8

const (
	// FallbackOther: a wire driver declined the batch without saying why.
	FallbackOther FallbackReason = iota
	// FallbackNotWireConn: the pool's connections are not sqlgen wire connections (a plain database/sql
	// driver, SQLite, or a *sql.DB not opened through pgxwire / mysqlwire).
	FallbackNotWireConn
	// FallbackUserTx: the pipeline runs in a transaction the caller began on a driver that cannot run a
	// batch inside it (mysqlwire).
	FallbackUserTx
	// FallbackSingleConn: the pool is limited to one connection (db.SetMaxOpenConns(1)) and the driver's
	// batches need a second one (mysqlwire).
	FallbackSingleConn
	// FallbackStatement: a statement of the batch has no single-round-trip form (a RETURNING it would
	// have to run twice, an INSERT inside an If arm that cannot be gated, an ordered SELECT whose order the
	// wrapper cannot keep, a statement that reads LAST_INSERT_ID() itself, ...).
	FallbackStatement
	// FallbackArgument: an argument cannot be sent in the batch (a Go type with no literal form, NaN, ...).
	FallbackArgument
	// FallbackTxOptions: the isolation level has no equivalent on the server.
	FallbackTxOptions
	// FallbackPacketSize: the batch is larger than the connection's max_allowed_packet.
	FallbackPacketSize
	// FallbackServer: the server (or its capability probe) cannot run what the batch is made of: no
	// RETURNING, no forwarded values, parameter types that cannot be described, an unusable companion
	// connection.
	FallbackServer
	// FallbackSession: the connection's session settings would keep the batch's results from being read
	// exactly, or a statement of the batch names one of them (pgxwire: DateStyle, extra_float_digits,
	// bytea_output).
	FallbackSession
	// FallbackWireOff: the single-round-trip path is switched off (WithWire(WireOff)).
	FallbackWireOff
	// FallbackTry: the pipeline has a Try block that the wire driver does not run in its batch (a driver without
	// wire.TryPipeliner), that could not start then (its transaction is busy with other work), or that the
	// batch cannot hold: on the PostgreSQL flavor rendered with ? placeholders, or (pgxwire) followed by a
	// statement that sets a mode of the transaction; on the MySQL flavor in a transaction the caller began
	// (RenderMySQLBatch with InTx, which only a third-party driver asks for: mysqlwire runs every pipeline there
	// sequentially).
	FallbackTry
	// FallbackProbing: the wire driver does not know yet what the server runs, and does not wait to learn it
	// (mysqlwire): another connection is probing the server, or the last probe was inconclusive (the server was
	// shutting down, killing sessions, short of a resource, ...) and the next waits a few seconds. Transient.
	FallbackProbing

	// NumFallbackReasons is the number of reasons (the length of CacheStats.FallbackReasons).
	NumFallbackReasons
)

var fallbackNames = [NumFallbackReasons]string{
	FallbackOther:       "other",
	FallbackNotWireConn: "not-wire-connection",
	FallbackUserTx:      "user-transaction",
	FallbackSingleConn:  "single-connection",
	FallbackStatement:   "statement",
	FallbackArgument:    "argument",
	FallbackTxOptions:   "tx-options",
	FallbackPacketSize:  "packet-size",
	FallbackServer:      "server",
	FallbackSession:     "session-settings",
	FallbackWireOff:     "wire-off",
	FallbackTry:         "try-block",
	FallbackProbing:     "probing",
}

// String returns the reason's short name ("user-transaction", "packet-size", ...).
func (r FallbackReason) String() string {
	if r < NumFallbackReasons {
		return fallbackNames[r]
	}
	return "unknown"
}

// detail is what is said about a reason the runtime itself decides (the others carry the driver's text).
func (r FallbackReason) detail() string {
	switch r {
	case FallbackNotWireConn:
		return "the *sql.DB is not opened through a sqlgen wire driver (pgxwire.OpenDB, mysqlwire.OpenDB, or runtime.WrapConnector over one), or its connection does not run batches"
	case FallbackUserTx:
		return "the pipeline runs in a transaction you began and this driver cannot run a batch inside it; use PipelineTx or a standalone Pipeline"
	case FallbackWireOff:
		return "the single-round-trip path is switched off by WithWire(WireOff)"
	case FallbackSingleConn:
		return "the pool allows one connection (db.SetMaxOpenConns(1)) and this driver's batches need a second one"
	}
	return "a wire driver declined the batch"
}

// notApplicableError is what the renderers and the wire drivers return for a batch that cannot run in a
// single round trip: it wraps ErrWireNotApplicable (and the cause, if any) and names the reason.
type notApplicableError struct {
	reason FallbackReason
	detail string
	cause  error
}

func (e *notApplicableError) Error() string {
	if e.cause != nil {
		return e.detail + ": " + e.cause.Error() + ": " + ErrWireNotApplicable.Error()
	}
	return e.detail + ": " + ErrWireNotApplicable.Error()
}

func (e *notApplicableError) Unwrap() []error {
	if e.cause != nil {
		return []error{ErrWireNotApplicable, e.cause}
	}
	return []error{ErrWireNotApplicable}
}

// NotApplicable returns the error a wire driver (or a renderer) returns, before sending anything, for a
// batch it cannot run in a single round trip: it wraps ErrWireNotApplicable, says why in words and files the
// fallback under reason.
func NotApplicable(reason FallbackReason, format string, args ...any) error {
	return &notApplicableError{reason: reason, detail: fmt.Sprintf(format, args...)}
}

// NotApplicableCause is NotApplicable for a decline caused by err (which the result wraps as well).
func NotApplicableCause(reason FallbackReason, err error, format string, args ...any) error {
	return &notApplicableError{reason: reason, detail: fmt.Sprintf(format, args...), cause: err}
}

// fallbackReasonOf returns the reason a wire driver's ErrWireNotApplicable error names (FallbackOther for one
// that names none).
func fallbackReasonOf(err error) FallbackReason {
	var na *notApplicableError
	if errors.As(err, &na) {
		return na.reason
	}
	return FallbackOther
}

// fallbackText is the text of such an error without its ErrWireNotApplicable suffix.
func fallbackText(err error) string {
	return strings.TrimSuffix(err.Error(), ": "+ErrWireNotApplicable.Error())
}

// markedDriver is the driver.Driver a wire driver (mysqlwire) reports from its connector: the runtime
// then knows that a pipeline it runs sequentially was not lacking a wire driver.
type markedDriver struct{ driver.Driver }

// MarkWireDriver wraps d, the driver.Driver a connector of a wire driver returns, so that the runtime can
// tell that a *sql.DB is opened through a wire driver that runs batches only in transactions of its own.
func MarkWireDriver(d driver.Driver) driver.Driver { return markedDriver{d} }

// WireRequiredError is the error the flush of a pipeline returns on a Queries made with WireRequired when the
// pipeline would have run statement by statement: nothing was executed. errors.Is(err, ErrWireNotApplicable)
// is true for it; Reason is the FallbackReason it would have been counted under and Detail says what is wrong.
type WireRequiredError struct {
	Reason FallbackReason
	Detail string
}

func (e *WireRequiredError) Error() string {
	return ErrWireNotApplicable.Error() + " (WireRequired; reason " + e.Reason.String() + "): " + e.Detail
}

func (e *WireRequiredError) Unwrap() error { return ErrWireNotApplicable }
