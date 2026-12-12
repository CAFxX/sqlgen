package mysqlwire

import (
	"database/sql"
	"sync"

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

// OpenDBPreparing is OpenDB whose batches run every operation as a statement prepared on the connection, hot or
// not and on every server, with at most limit per connection (0: as the runtime says, on TiDB only), and whose
// connections Conns returns. The real-engine tests run the whole suite that way too, to compare it with the
// literal statements.
func OpenDBPreparing(dsn string, limit int) (*sql.DB, *Conns, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return nil, nil, err
	}
	c, err := newConnector(cfg)
	if err != nil {
		return nil, nil, err
	}
	c.prepareAll = limit
	cs := &Conns{}
	c.track = func(cn *conn) {
		cs.mu.Lock()
		defer cs.mu.Unlock()
		cs.list = append(cs.list, cn)
	}
	return sql.OpenDB(genrt.WrapConnector(c)), cs, nil
}

// Conns are the connections a pool opened.
type Conns struct {
	mu   sync.Mutex
	list []*conn
}

// Held returns, for each connection that is not closed, the texts its batches hold prepared, by name, as it
// believes the server holds them (the confirmed slots), and whether it stopped preparing. Only while no pipeline
// runs.
func (cs *Conns) Held() (held []map[string]string, off []bool) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	for _, cn := range cs.list {
		if !valid(cn.Conn) {
			continue
		}
		h := map[string]string{}
		stopped := false
		if s := cn.slots; s != nil {
			for _, e := range s.all {
				if e.confirmed {
					h[e.name] = e.text
				}
			}
			stopped = s.off
		}
		held, off = append(held, h), append(off, stopped)
	}
	return held, off
}
