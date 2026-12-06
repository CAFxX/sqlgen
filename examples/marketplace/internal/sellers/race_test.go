package sellers_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
)

// Publishing a listing and suspending its seller are each legal against the committed state, and
// together they are not: the deferred constraint locks the seller row, so the suspension waits for
// the publication, then sees the published listing and pauses it. Without the lock both would
// commit (write skew) and leave a published listing behind a suspended seller.
func TestPublishAndSuspendRaceCannotLeaveAPublishedListingBehind(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tn := d.SeedOne(t)
	pool := d.Open(t, platform.RoleApp, false)
	op := d.Open(t, platform.RoleOperator, false)
	ctx := context.Background()
	seller := tn.Sellers[0]

	var listing int64
	if err := op.QueryRow(
		`SELECT id FROM sellers.listings WHERE tenant_id = $1 AND seller_id = $2
			AND state = 'published' LIMIT 1`, int64(tn.ID), seller).Scan(&listing); err != nil {
		t.Fatal(err)
	}
	if _, err := op.Exec(
		`UPDATE sellers.listings SET state = 'paused' WHERE tenant_id = $1 AND id = $2`,
		int64(tn.ID), listing); err != nil {
		t.Fatal(err)
	}

	begin := func() (*sql.Tx, int) {
		tx, err := pool.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		var pid int
		if err := tx.QueryRowContext(
			ctx, `SELECT set_config('app.tenant_id', $1, true), pg_backend_pid()`,
			fmt.Sprint(int64(tn.ID))).Scan(new(string), &pid); err != nil {
			t.Fatal(err)
		}
		return tx, pid
	}
	publisher, _ := begin()
	suspender, suspenderPID := begin()
	defer publisher.Rollback()
	defer suspender.Rollback()

	if _, err := publisher.ExecContext(
		ctx, `UPDATE sellers.listings SET state = 'published', published_at = now() WHERE id = $1`,
		listing); err != nil {
		t.Fatal(err)
	}
	// What COMMIT does first: run the deferred check now, so that the lock it takes is held while
	// the other side moves.
	if _, err := publisher.ExecContext(ctx, `SET CONSTRAINTS ALL IMMEDIATE`); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		if _, err := suspender.ExecContext(
			ctx,
			`UPDATE sellers.sellers SET status = 'suspended', suspended_reason = 'race',
				suspended_at = now() WHERE id = $1`, seller); err != nil {
			done <- err
			return
		}
		// Pausing runs after the publication committed: it must see the listing the publisher made
		// live.
		if _, err := suspender.ExecContext(
			ctx,
			`UPDATE sellers.listings SET state = 'paused' WHERE seller_id = $1
				AND state = 'published'`, seller); err != nil {
			done <- err
			return
		}
		done <- suspender.Commit()
	}()
	for waiting := false; !waiting; {
		select {
		case err := <-done:
			t.Fatalf("the suspension did not wait for the publication (%v): both would commit", err)
		default:
		}
		if err := pool.QueryRowContext(
			ctx,
			`SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1
				AND wait_event_type = 'Lock')`, suspenderPID).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := publisher.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("the suspension after the publication: %v", err)
	}
	var status string
	var published int
	if err := op.QueryRow(
		`SELECT status, (SELECT count(*) FROM sellers.listings WHERE tenant_id = $1
			AND seller_id = $2 AND state = 'published') FROM sellers.sellers WHERE tenant_id = $1
			AND id = $2`, int64(tn.ID), seller).Scan(&status, &published); err != nil {
		t.Fatal(err)
	}
	if status != "suspended" || published != 0 {
		t.Fatalf("seller %s with %d published listings", status, published)
	}
}
