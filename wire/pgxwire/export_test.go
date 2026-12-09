package pgxwire

import "reflect"

// StmtName and ServerText are stmtName and serverText, for the tests of the package's users.
var (
	StmtName   = stmtName
	ServerText = serverText
)

// connOf returns the connection of this package dc is (what database/sql's Conn.Raw hands out, wrapped by
// sqlgen.WrapConnector or not).
func connOf(dc any) *conn {
	for range 2 {
		if c, ok := dc.(*conn); ok {
			return c
		}
		// genrt's wrapper embeds the connection as the field Conn
		dc = reflect.ValueOf(dc).Elem().FieldByName("Conn").Interface()
	}
	panic("pgxwire: not a connection of this package")
}

// HeldPrepared returns the statements the connection dc holds confirmed, name -> text; nil when it prepares
// nothing.
func HeldPrepared(dc any) map[string]string {
	c := connOf(dc)
	if c.named == nil {
		return nil
	}
	held := map[string]string{}
	for name, e := range c.named.byName {
		if e.confirmed {
			held[name] = e.text
		}
	}
	return held
}

// HeldArgBytes returns how many bytes of encoded arguments the connection dc keeps between calls.
func HeldArgBytes(dc any) int {
	n := 0
	for _, v := range connOf(dc).args.ParamValues {
		n += len(v)
	}
	return n
}

// InBandArg reports whether a sequential call with the argument v may run in-band (inBandType).
func InBandArg(v any) bool { return v == nil || inBandType(reflect.TypeOf(v), false) }
