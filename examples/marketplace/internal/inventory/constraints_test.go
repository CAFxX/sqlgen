package inventory_test

import (
	"database/sql"
	"fmt"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
)

// ---- What the database guarantees: its constraints and privileges ----

type direct struct {
	sql        string
	constraint string // the constraint it breaks, or
	state      string // the SQLSTATE that refuses it
}

// try runs each statement as the owner of the world's tenant, rolled back, and says which one did
// not fail as it should.
func (w *world) try(t *testing.T, writes map[string]direct, args ...any) {
	t.Helper()
	for name, c := range writes {
		err := w.d.AsOwner(t, w.tenant, c.sql, args...)
		var bad bool
		switch {
		case c.state != "":
			bad = platform.SQLState(err) != c.state
		case c.constraint != "":
			bad = platform.Constraint(err) != c.constraint
		default:
			bad = err != nil
		}
		if bad {
			t.Errorf("%s: %v (constraint %q, SQLSTATE %s)", name, err, platform.Constraint(err),
				platform.SQLState(err))
		}
	}
}

// The ledger is a record and a reservation changes only how it ends: privileges of the roles of
// the application, whatever statement they run (the owner of the tables is not bound by them).
func TestTheRolesOfTheApplicationCannotRewriteTheRecord(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.receive(t, w.line(0, 0, 3))
	if err := w.reserve("h", w.soon(), w.line(0, 0, 2)); err != nil {
		t.Fatal(err)
	}
	const (
		ledger       = `inventory.stock_movements`
		reservations = `inventory.reservations`
		movements    = `UPDATE ` + ledger + ` SET `
		reserved     = `UPDATE ` + reservations + ` SET `
	)
	roles := []string{platform.RoleApp, platform.RoleOperator}
	pools := map[string]*sql.DB{}
	for _, role := range roles {
		pools[role] = w.d.Open(t, role, false)
	}
	for name, c := range map[string]struct {
		sql    string
		denied bool
	}{
		"a changed movement":    {movements + `on_hand_delta = 9 WHERE false`, true},
		"a removed movement":    {`DELETE FROM ` + ledger + ` WHERE false`, true},
		"a truncated ledger":    {`TRUNCATE ` + ledger, true},
		"a changed quantity":    {reserved + `quantity = 9 WHERE false`, true},
		"a changed holder":      {reserved + `holder = 'x' WHERE false`, true},
		"a changed expiry":      {reserved + `expires_at = now() WHERE false`, true},
		"a changed stock item":  {reserved + `stock_item_id = 1 WHERE false`, true},
		"a removed reservation": {`DELETE FROM ` + reservations + ` WHERE false`, true},
		"a settled reservation": {reserved + `status = status WHERE false`, false},
		"a balance of the shelf": {`UPDATE inventory.stock_items SET on_hand = on_hand
			WHERE false`, false},
	} {
		for _, role := range roles {
			_, err := pools[role].Exec(c.sql)
			denied := platform.SQLState(err) == "42501"
			if denied != c.denied || !denied && err != nil {
				t.Errorf("%s as %s: %v", name, role, err)
			}
		}
	}
}

// The checks of the tables hold whatever the writer: nothing they forbid gets in, at the edge of
// each range and not before.
func TestTheTablesRefuseWhatNoStatementWouldWrite(t *testing.T) {
	t.Parallel()
	w := newWorld(t, 1)
	w.receive(t, w.line(0, 0, 3))
	if err := w.reserve("h", w.soon(), w.line(0, 0, 2)); err != nil {
		t.Fatal(err)
	}
	tenant := int64(w.tenant)
	movement := func(kind string, on, res int, reservation bool) direct {
		id := "NULL"
		if reservation {
			id = "(SELECT min(id) FROM inventory.reservations)"
		}
		return direct{sql: fmt.Sprintf(`INSERT INTO inventory.stock_movements (tenant_id,
			stock_item_id, kind, on_hand_delta, reserved_delta, reservation_id)
			SELECT tenant_id, id, '%s', %d, %d, %s FROM inventory.stock_items WHERE tenant_id = $1`,
			kind, on, res, id), constraint: "movements_have_the_shape_of_their_kind"}
	}
	w.try(t, map[string]direct{
		"a negative shelf": {sql: `UPDATE inventory.stock_items SET on_hand = -1
			WHERE tenant_id = $1`, constraint: "stock_items_on_hand_check"},
		"a shelf too large": {sql: `UPDATE inventory.stock_items SET on_hand = 1000000000001
			WHERE tenant_id = $1`, constraint: "stock_items_on_hand_check"},
		"the largest shelf": {sql: `UPDATE inventory.stock_items SET on_hand = 1000000000000
			WHERE tenant_id = $1`},
		"a negative promise": {sql: `UPDATE inventory.stock_items SET reserved = -1
			WHERE tenant_id = $1`, constraint: "stock_items_reserved_check"},
		"a promise too large": {sql: `UPDATE inventory.stock_items SET reserved = 1000000000001,
			on_hand = 1000000000000, backorder_limit = 1000000000000 WHERE tenant_id = $1`,
			constraint: "stock_items_reserved_check"},
		"the largest promise": {sql: `UPDATE inventory.stock_items SET reserved = 1000000000000,
			on_hand = 1000000000000 WHERE tenant_id = $1`},
		"a negative backorder limit": {sql: `UPDATE inventory.stock_items SET backorder_limit = -1
			WHERE tenant_id = $1`, constraint: "stock_items_backorder_limit_check"},
		"a backorder limit too large": {sql: `UPDATE inventory.stock_items
			SET backorder_limit = 1000000000001 WHERE tenant_id = $1`,
			constraint: "stock_items_backorder_limit_check"},
		"the largest backorder limit": {sql: `UPDATE inventory.stock_items
			SET backorder_limit = 1000000000000 WHERE tenant_id = $1`},
		"a promise past the shelf": {sql: `UPDATE inventory.stock_items SET reserved = 4
			WHERE tenant_id = $1`, constraint: "stock_promised_within_backorder"},
		"a promise just within the shelf": {sql: `UPDATE inventory.stock_items SET reserved = 3
			WHERE tenant_id = $1`},
		"a shelf below the promise": {sql: `UPDATE inventory.stock_items SET on_hand = 1
			WHERE tenant_id = $1`, constraint: "stock_promised_within_backorder"},
		"a reservation of nothing": {sql: `UPDATE inventory.reservations SET quantity = 0
			WHERE tenant_id = $1`, constraint: "reservations_quantity_check"},
		"a reservation of too much": {sql: `UPDATE inventory.reservations
			SET quantity = 1000000001 WHERE tenant_id = $1`,
			constraint: "reservations_quantity_check"},
		"a reservation of the most": {sql: `UPDATE inventory.reservations
			SET quantity = 1000000000 WHERE tenant_id = $1`},
		"a holder of 101 characters": {sql: `UPDATE inventory.reservations
			SET holder = repeat('x', 101) WHERE tenant_id = $1`,
			constraint: "reservations_holder_check"},
		"a holder of 100 characters": {sql: `UPDATE inventory.reservations
			SET holder = repeat('x', 100) WHERE tenant_id = $1`},
		"a holder of nothing": {sql: `UPDATE inventory.reservations SET holder = ''
			WHERE tenant_id = $1`, constraint: "reservations_holder_check"},
		"a reservation settled without a time": {sql: `UPDATE inventory.reservations
			SET status = 'released' WHERE tenant_id = $1`,
			constraint: "reservations_are_settled_once_over"},
		"a reservation that never ends": {sql: `UPDATE inventory.reservations
			SET expires_at = created_at + interval '31 days' WHERE tenant_id = $1`,
			constraint: "reservations_expire_within_a_month"},
		"a reservation that lasts the month": {sql: `UPDATE inventory.reservations
			SET expires_at = created_at + interval '30 days' WHERE tenant_id = $1`},
		"a reservation that expired when it began": {sql: `UPDATE inventory.reservations
			SET expires_at = created_at WHERE tenant_id = $1`,
			constraint: "reservations_expire_within_a_month"},
		"a reference of 101 characters": {sql: `INSERT INTO inventory.stock_movements (tenant_id,
			stock_item_id, kind, on_hand_delta, reserved_delta, reference)
			SELECT tenant_id, id, 'receipt', 1, 0, repeat('x', 101) FROM inventory.stock_items
			WHERE tenant_id = $1`, constraint: "stock_movements_reference_check"},
		"a reference of 100 characters": {sql: `INSERT INTO inventory.stock_movements (tenant_id,
			stock_item_id, kind, on_hand_delta, reserved_delta, reference)
			SELECT tenant_id, id, 'receipt', 1, 0, repeat('x', 100) FROM inventory.stock_items
			WHERE tenant_id = $1`},
		"a reference used twice by a receipt": {sql: `INSERT INTO inventory.stock_movements
			(tenant_id, stock_item_id, kind, on_hand_delta, reserved_delta, reference)
			SELECT tenant_id, id, 'receipt', 1, 0, 'dup' FROM inventory.stock_items
			CROSS JOIN generate_series(1, 2) WHERE tenant_id = $1`,
			constraint: "stock_movements_reference_once"},
		"a reference used by a receipt and an adjustment": {sql: `INSERT INTO
			inventory.stock_movements (tenant_id, stock_item_id, kind, on_hand_delta,
				reserved_delta, reference)
			SELECT tenant_id, id, k, 1, 0, 'dup' FROM inventory.stock_items
			CROSS JOIN (VALUES ('receipt'), ('adjustment')) AS v(k) WHERE tenant_id = $1`,
			constraint: "stock_movements_reference_once"},
		// the shapes of the kinds of movement
		"a receipt of nothing":                            movement("receipt", 0, 0, false),
		"a receipt that takes":                            movement("receipt", -1, 0, false),
		"a receipt that promises":                         movement("receipt", 1, 1, false),
		"an adjustment of nothing":                        movement("adjustment", 0, 0, false),
		"an adjustment that promises":                     movement("adjustment", 1, 1, false),
		"a reserve that takes off the shelf":              movement("reserve", -1, 1, true),
		"a reserve of nothing":                            movement("reserve", 0, 0, true),
		"a reserve that gives back":                       movement("reserve", 0, -1, true),
		"a release that promises":                         movement("release", 0, 1, true),
		"a release that takes off the shelf":              movement("release", -1, -1, true),
		"an expiry that promises":                         movement("expire", 0, 1, true),
		"an expiry that takes off the shelf":              movement("expire", -1, -1, true),
		"a shipment that leaves the shelf":                movement("ship", 0, -1, true),
		"a shipment of promised units off the shelf only": movement("ship", -1, 0, true),
		"a shipment that takes more from the promise":     movement("ship", -1, -2, true),
		"a shipment that adds":                            movement("ship", 1, 1, true),
		"a receipt of a reservation": {sql: `INSERT INTO inventory.stock_movements (tenant_id,
			stock_item_id, kind, on_hand_delta, reserved_delta, reservation_id)
			SELECT tenant_id, id, 'receipt', 1, 0, (SELECT min(id) FROM inventory.reservations)
			FROM inventory.stock_items WHERE tenant_id = $1`,
			constraint: "movements_of_reservations"},
		"a reserve without a reservation": {sql: `INSERT INTO inventory.stock_movements (tenant_id,
			stock_item_id, kind, on_hand_delta, reserved_delta)
			SELECT tenant_id, id, 'reserve', 0, 1 FROM inventory.stock_items WHERE tenant_id = $1`,
			constraint: "movements_of_reservations"},
		"a movement of a kind nobody knows": {sql: `INSERT INTO inventory.stock_movements
			(tenant_id, stock_item_id, kind, on_hand_delta, reserved_delta) SELECT tenant_id, id,
			'steal', 1, 0 FROM inventory.stock_items WHERE tenant_id = $1`,
			constraint: "stock_movements_kind_check"},
		"a delta of a billion": {sql: `INSERT INTO inventory.stock_movements (tenant_id,
			stock_item_id, kind, on_hand_delta, reserved_delta, reference) SELECT tenant_id, id,
			'receipt', 1000000000, 0, 'PO' FROM inventory.stock_items WHERE tenant_id = $1`},
		"a receipt without a reference": {sql: `INSERT INTO inventory.stock_movements (tenant_id,
			stock_item_id, kind, on_hand_delta, reserved_delta, reference) SELECT tenant_id, id,
			'receipt', 1, 0, '' FROM inventory.stock_items WHERE tenant_id = $1`,
			constraint: "movements_referenced"},
		"a count without a reference": {sql: `INSERT INTO inventory.stock_movements (tenant_id,
			stock_item_id, kind, on_hand_delta, reserved_delta) SELECT tenant_id, id,
			'adjustment', 1, 0 FROM inventory.stock_items WHERE tenant_id = $1`,
			constraint: "movements_referenced"},
		"a reserve with a reference": {sql: `INSERT INTO inventory.stock_movements (tenant_id,
			stock_item_id, kind, on_hand_delta, reserved_delta, reservation_id, reference)
			SELECT tenant_id, id, 'reserve', 0, 1, (SELECT min(id) FROM inventory.reservations),
			'PO' FROM inventory.stock_items WHERE tenant_id = $1`,
			constraint: "movements_referenced"},
		"a delta of a billion and one": {sql: `INSERT INTO inventory.stock_movements (tenant_id,
			stock_item_id, kind, on_hand_delta, reserved_delta, reference) SELECT tenant_id, id,
			'receipt', 1000000001, 0, 'PO' FROM inventory.stock_items WHERE tenant_id = $1`,
			constraint: "stock_movements_on_hand_delta_check"},
		"a promise delta of a billion and one": {sql: `INSERT INTO inventory.stock_movements
			(tenant_id, stock_item_id, kind, on_hand_delta, reserved_delta, reservation_id)
			SELECT tenant_id, id, 'reserve', 0, 1000000001,
			(SELECT min(id) FROM inventory.reservations) FROM inventory.stock_items
			WHERE tenant_id = $1`, constraint: "stock_movements_reserved_delta_check"},
	}, tenant)
}
