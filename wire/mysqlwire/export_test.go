package mysqlwire

import (
	"database/sql"

	"github.com/go-sql-driver/mysql"

	"github.com/CAFxX/sqlgen/genrt"
)

// OpenDBRewriting is OpenDB whose batches go through rewrite: it changes the text of every round trip of a batch
// before it is sent. The real-engine tests use it to make a statement of a batch fail.
func OpenDBRewriting(dsn string, rewrite func(string) string) (*sql.DB, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	c, err := newConnector(cfg)
	if err != nil {
		return nil, err
	}
	c.rewrite = rewrite
	return sql.OpenDB(genrt.WrapConnector(c)), nil
}
