package mysqlwire

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
)

// ErrNoCompanion reports that a pooled connection has no pipeline companion open (no pipeline ran on it).
var ErrNoCompanion = errors.New("mysqlwire: the connection has no pipeline companion")

// CompanionQuery runs query on the pipeline companion of the pooled connection c (the session the batches
// run on) and returns its first row as strings (nil when it returns no row). The real-engine tests use it to
// look at the state a batch leaves behind on the session that ran it.
func CompanionQuery(ctx context.Context, c *sql.Conn, query string) (row []string, err error) {
	rerr := c.Raw(func(dc any) error {
		u, ok := dc.(*userConn)
		if !ok {
			return fmt.Errorf("not a mysqlwire connection: %T", dc)
		}
		if u.pipe == nil {
			return ErrNoCompanion
		}
		rows, err := u.pipe.qc.QueryContext(ctx, query, nil)
		if err != nil {
			return err
		}
		dest := make([]driver.Value, len(rows.Columns()))
		nerr := rows.Next(dest)
		if nerr == nil {
			row = make([]string, len(dest))
			for i, v := range dest {
				if b, ok := v.([]byte); ok {
					v = string(b) // the driver reuses its buffer
				}
				row[i] = fmt.Sprint(v)
			}
		} else if nerr != io.EOF {
			err = nerr
		}
		return errors.Join(err, rows.Close())
	})
	return row, rerr
}

// OpenDBRewriting is OpenDB whose batches go through rewrite: it changes the text of every round trip of a batch
// before it is sent. The real-engine tests use it to make a statement of a batch fail.
func OpenDBRewriting(dsn string, rewrite func(string) string) (*sql.DB, error) {
	c, err := NewConnector(dsn)
	if err != nil {
		return nil, err
	}
	c.(*connector).rewrite = rewrite
	return sql.OpenDB(c), nil
}

// SyntaxLanguages are the languages (lc_messages) of the messages of error 1064 that the hermetic tests know.
func SyntaxLanguages() (names []string) {
	for _, m := range syntaxMessages {
		names = append(names, m.name)
	}
	return names
}
