package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/genrt"
)

// provokeDeadlock makes two transactions lock two rows in opposite order and returns the error the
// engine raised for the victim (always exactly one of them fails on a correct engine).
func provokeDeadlock(t *testing.T, db *sql.DB, table string, ph func(int) string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	upd := func(tx *sql.Tx, id int) error {
		_, err := tx.ExecContext(ctx, fmt.Sprintf("UPDATE %s SET v = v + 1 WHERE id = %s", table, ph(id)), id)
		return err
	}
	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := upd(tx1, 1); err != nil {
		t.Fatal(err)
	}
	if err := upd(tx2, 2); err != nil {
		t.Fatal(err)
	}
	// Each holds a row and now asks for the other's: whichever asks second closes the cycle, so the order in
	// which the two start to wait does not matter (and the engine chooses the victim).
	type result struct {
		tx  *sql.Tx
		err error
	}
	res := make(chan result, 2)
	go func() { res <- result{tx1, upd(tx1, 2)} }()
	go func() { res <- result{tx2, upd(tx2, 1)} }()
	var victim error
	for i := 0; i < 2; i++ {
		select {
		case r := <-res:
			if r.err != nil {
				victim = r.err
				// Releases the survivor, which may still be waiting. Only the victim, whose statement has returned:
				// Rollback of the other would first wait for its statement.
				_ = r.tx.Rollback()
			}
		case <-ctx.Done():
			t.Fatal("deadlock was not detected within 30s")
		}
	}
	_ = tx1.Rollback()
	_ = tx2.Rollback()
	return victim
}

// TestRealEngineDeadlockIsRetryable: the retry policy is only useful if the *real* errors raised by
// real drivers are recognised as transient.
func TestRealEngineDeadlockIsRetryable(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if e.family == famCockroach {
			t.Skip("CockroachDB reports contention as 40001 retry errors; covered by TestRealEngineSerializationFailureIsRetryable")
		}
		table := makeTable(t, db, "dl", "CREATE TABLE %s (id INT PRIMARY KEY, v INT NOT NULL)")
		mustExec(t, db, fmt.Sprintf("INSERT INTO %s VALUES (1, 0), (2, 0)", table))
		ph := func(int) string {
			if e.isPG() {
				return "$1"
			}
			return "?"
		}
		err := provokeDeadlock(t, db, table, ph)
		if err == nil {
			t.Fatal("expected one transaction to be chosen as a deadlock victim")
		}
		t.Logf("%s deadlock error (%T): %v", e.name, err, err)
		if !genrt.IsRetryableTxError(err, false) {
			t.Fatalf("real %s deadlock error not classified as retryable: %T %v", e.name, err, err)
		}
	})
}

// TestRealEngineSerializationFailureIsRetryable: a write-write conflict under REPEATABLE READ /
// SERIALIZABLE must yield an error recognised as retryable (SQLSTATE 40001).
func TestRealEngineSerializationFailureIsRetryable(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		var snapshot bool // MariaDB 11.6+ innodb_snapshot_isolation: error 1020
		if e.family == famMariaDB && db.QueryRow("SELECT @@innodb_snapshot_isolation").Scan(&snapshot) != nil {
			snapshot = false // 10.x has no such variable
		}
		if e.isMySQL() && !snapshot {
			t.Skip("MySQL-family engines resolve this by locking (TiDB defaults to pessimistic transactions), not by serialization failure; see the deadlock test and the TiDB optimistic-mode test")
		}
		table := makeTable(t, db, "ser", "CREATE TABLE %s (id INT PRIMARY KEY, v INT NOT NULL)")
		mustExec(t, db, fmt.Sprintf("INSERT INTO %s VALUES (1, 0)", table))
		ctx := context.Background()
		iso := sql.LevelSerializable
		if e.family == famPostgres || e.family == famYugabyte || snapshot {
			// snapshot isolation: the second writer fails with 40001 or 1020. (The SERIALIZABLE of YugabyteDB and
			// MariaDB takes read locks, so the first UPDATE below would wait on the second transaction's read.)
			iso = sql.LevelRepeatableRead
		}
		tx1, _ := db.BeginTx(ctx, &sql.TxOptions{Isolation: iso})
		tx2, _ := db.BeginTx(ctx, &sql.TxOptions{Isolation: iso})
		defer tx1.Rollback()
		defer tx2.Rollback()
		if snapshot { // a server whose messages are not English: the error number must do
			if _, err := tx2.ExecContext(ctx, "SET lc_messages = 'de_DE'"); err != nil {
				t.Fatal(err)
			}
		}
		for _, tx := range []*sql.Tx{tx1, tx2} {
			var v int
			if err := tx.QueryRowContext(ctx, fmt.Sprintf("SELECT v FROM %s WHERE id = 1", table)).Scan(&v); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := tx1.ExecContext(ctx, fmt.Sprintf("UPDATE %s SET v = 1 WHERE id = 1", table)); err != nil {
			t.Fatal(err)
		}
		if err := tx1.Commit(); err != nil {
			t.Fatalf("first commit: %v", err)
		}
		var err error
		if _, err = tx2.ExecContext(ctx, fmt.Sprintf("UPDATE %s SET v = 2 WHERE id = 1", table)); err == nil {
			err = tx2.Commit()
		}
		if err == nil {
			t.Fatal("expected a serialization failure")
		}
		t.Logf("%s serialization error (%T): %v", e.name, err, err)
		if !genrt.IsRetryableTxError(err, false) {
			t.Fatalf("real %s serialization failure not classified as retryable: %T %v", e.name, err, err)
		}
		var _ = errors.Is
	})
}

// TestRealEngineTiDBOptimisticConflictIsRetryable: TiDB's optimistic transaction mode detects a write-write
// conflict at commit (error 9007 "Write conflict ... [try again later]", or 8022 "KV error safe to retry"),
// which must be classified as retryable, and RunTxWithRetry must then re-run the attempt and succeed.
func TestRealEngineTiDBOptimisticConflictIsRetryable(t *testing.T) {
	t.Parallel()
	forEachEngine(t, func(t *testing.T, e engine, db *sql.DB) {
		if e.family != famTiDB {
			t.Skip("TiDB optimistic transaction mode only")
		}
		table := makeTable(t, db, "opt", "CREATE TABLE %s (id INT PRIMARY KEY, v INT NOT NULL)")
		mustExec(t, db, fmt.Sprintf("INSERT INTO %s VALUES (1, 0)", table))
		ctx := context.Background()
		// A pool whose every session runs in optimistic mode (tidb_txn_mode is a session variable).
		dsn := e.dsn
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		odb, err := sql.Open(e.driver, dsn+sep+"tidb_txn_mode=optimistic")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = odb.Close() })
		upd := func(tx *sql.Tx, set string) error {
			_, err := tx.ExecContext(ctx, fmt.Sprintf("UPDATE %s SET v = %s WHERE id = 1", table, set))
			return err
		}
		value := func() (v int) {
			if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT v FROM %s WHERE id = 1", table)).Scan(&v); err != nil {
				t.Fatal(err)
			}
			return v
		}

		// Raw: both transactions update the row without blocking; the loser fails at commit.
		tx1, err := odb.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		tx2, err := odb.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx1.Rollback(); _ = tx2.Rollback() }()
		if err := upd(tx1, "1"); err != nil {
			t.Fatal(err)
		}
		if err := upd(tx2, "2"); err != nil { // optimistic: no lock is taken, the conflict surfaces at commit
			t.Fatal(err)
		}
		if err := tx1.Commit(); err != nil {
			t.Fatalf("first commit: %v", err)
		}
		err = tx2.Commit()
		if err == nil {
			t.Fatal("expected a write conflict at commit")
		}
		t.Logf("%s optimistic conflict (%T): %v", e.name, err, err)
		if !genrt.IsRetryableTxError(err, true) {
			t.Fatalf("TiDB optimistic write conflict not classified as retryable: %T %v", err, err)
		}

		// End to end: the attempt is re-run after the conflict and then commits.
		attempts := 0
		policy := sqlgen.TxRetryPolicy{MaxRetries: 5, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond}
		err = genrt.RunTxWithRetry(ctx, odb, nil, nil, nil, []sqlgen.TxOption{sqlgen.WithTxRetry(policy)}, func(tc *genrt.TxStmtCache) error {
			attempts++
			if err := upd(tc.Tx(), "100"); err != nil {
				return err
			}
			if attempts == 1 { // a concurrent writer commits to the same row after this transaction started
				mustExec(t, db, fmt.Sprintf("UPDATE %s SET v = 50 WHERE id = 1", table))
			}
			return nil
		})
		if err != nil {
			t.Fatalf("RunTxWithRetry: %v", err)
		}
		if attempts != 2 || value() != 100 {
			t.Fatalf("attempts = %d, value = %d, want 2 attempts and the retried write (100) to win", attempts, value())
		}
	})
}
