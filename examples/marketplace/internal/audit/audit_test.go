package audit_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/audit"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

// An entry takes its subject from an earlier step of the same pipeline (a forwarded value), names
// the acting user of its own tenant, and is read back newest first.
func TestRecordWithForwardedSubjectAndHistory(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	app := d.Platform(t, platform.RoleApp)
	tenant := d.NewTenant(t)
	ctx := context.Background()

	var party, user *runtime.RowFuture[int64]
	if err := app.Write(ctx, tenant, func(p *runtime.Pipeline) error {
		people, log := tenants.In(p, tenant), audit.In(p, tenant)
		party = people.RegisterPerson("Ada", "Lovelace", nil)
		user = people.CreateUser(party.Arg(), "ada@example.com")
		log.Record(nil, "party.registered", "party", party.Arg(), audit.NoDetails).AssertRows(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	subject, _ := party.Get()
	actor, _ := user.Get()

	var history *runtime.SliceFuture[audit.Entry]
	if err := app.Write(ctx, tenant, func(p *runtime.Pipeline) error {
		log := audit.In(p, tenant)
		log.Record(&actor, "party.renamed", "party", runtime.Val(subject), json.RawMessage(
			`{"to":"Ada King"}`)).AssertRows(1)
		history = log.History("party", subject, 10)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	es, err := history.Get()
	if err != nil || len(es) != 2 || es[0].Action != "party.renamed" || es[0].ActorUserID == nil ||
		*es[0].ActorUserID != actor || es[1].Action != "party.registered" {
		t.Fatalf("history = %+v, %v", es, err)
	}
}

// The roles the application and the control plane connect as hold no privilege to change or remove
// an entry, TRUNCATE included, and an actor must be a user of the same tenant. The table owner is
// the one role that can: no constraint or trigger stops it (the migrations run as that role), so
// the log is append-only against everyone but whoever runs DDL (ARCHITECTURE.md, "What the
// database guarantees").
func TestAuditLogIsAppendOnly(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	tenant, other := d.NewTenant(t), d.NewTenant(t)
	op, app := d.Open(t, platform.RoleOperator, false), d.Open(t, platform.RoleApp, false)
	owner := d.Open(t, platform.RoleOwner, false)

	if _, err := op.Exec(
		`INSERT INTO audit.entries (tenant_id, action, subject_type, subject_id) VALUES ($1,
			'test.created', 'thing', 1)`, int64(tenant)); err != nil {
		t.Fatal(err)
	}
	for name, stmt := range map[string]string{
		"update":   `UPDATE audit.entries SET action = 'test.edited'`,
		"delete":   `DELETE FROM audit.entries`,
		"truncate": `TRUNCATE audit.entries`,
	} {
		for role, db := range map[string]*sql.DB{"application": app, "control plane": op} {
			if _, err := db.Exec(stmt); platform.SQLState(err) != "42501" {
				t.Errorf("%s by the %s role: %v, want 42501", name, role, err)
			}
		}
	}
	var n int
	op.QueryRow(`SELECT count(*) FROM audit.entries WHERE tenant_id = $1`, int64(tenant)).Scan(&n)
	if n != 1 {
		t.Fatalf("%d entries left, want 1", n)
	}

	// The documented limit: the owner may rewrite the log (here inside a transaction that is rolled
	// back).
	tx, err := owner.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`SELECT set_config('app.tenant_id', $1, true)`,
		fmt.Sprint(int64(tenant))); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`UPDATE audit.entries SET action = 'test.edited'`); err != nil {
		t.Errorf("update by the table owner: %v (ARCHITECTURE.md says it can)", err)
	}

	var foreignUser int64
	if err := op.QueryRow(
		`WITH p AS (INSERT INTO tenants.parties (tenant_id, kind, display_name) VALUES ($1,
			'person', 'X') RETURNING id),
		pp AS (INSERT INTO tenants.people (tenant_id, party_id, given_name, family_name) SELECT $1,
		id, 'X', 'Y' FROM p)
		INSERT INTO tenants.users (tenant_id, person_id, email) SELECT $1, id, 'x@example.com'
		FROM p RETURNING id`, int64(other)).Scan(&foreignUser); err != nil {
		t.Fatal(err)
	}
	_, err = op.Exec(
		`INSERT INTO audit.entries (tenant_id, actor_user_id, action, subject_type, subject_id)
			VALUES ($1, $2, 'test.created', 'thing', 2)`, int64(tenant), foreignUser)
	if got := platform.Constraint(err); got != "entries_tenant_id_actor_user_id_fkey" {
		t.Errorf("an actor of another tenant: constraint %q (%v)", got, err)
	}
}
