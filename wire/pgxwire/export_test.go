package pgxwire

import "reflect"

// StmtName and ServerText are stmtName and serverText, for the tests of the package's users.
var (
	StmtName   = stmtName
	ServerText = serverText
)

// HeldPrepared returns the statements the connection dc (what database/sql's Conn.Raw hands out, wrapped by
// sqlgen.WrapConnector or not) holds confirmed, name -> text; nil when it prepares nothing.
func HeldPrepared(dc any) map[string]string {
	for range 2 {
		if c, ok := dc.(*conn); ok {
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
		// genrt's wrapper embeds the connection as the field Conn
		dc = reflect.ValueOf(dc).Elem().FieldByName("Conn").Interface()
	}
	panic("pgxwire: not a connection of this package")
}
