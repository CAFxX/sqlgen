package tenants_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/testpg"
	"github.com/CAFxX/sqlgen/runtime"
)

func TestMain(m *testing.M) { os.Exit(testpg.Run(m)) }

func ptr[T any](v T) *T { return &v }

// Registering a person, their login, an organization, a role, its permissions and a membership is one atomic
// pipeline: the person id flows from RegisterPerson into CreateUser on the server (runtime.Arg), and the whole
// onboarding is a single network round trip once the statement shapes are warm.
func TestOnboardingIsOneAtomicRoundTrip(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	app, turns := d.PlatformCounting(t, platform.RoleApp)
	tenant := d.NewTenant(t)
	ctx := context.Background()

	onboard := func(suffix string) (org int64, user int64) {
		t.Helper()
		var orgF, userF *runtime.RowFuture[int64]
		if err := app.Write(ctx, tenant, func(p *platform.Pipeline) error {
			ops := tenants.In(p.Runtime(), tenant)
			person := ops.RegisterPerson("Ada", "Lovelace "+suffix, nil)
			userF = ops.CreateUser(person.Arg(), "ada."+suffix+"@example.com")
			orgF = ops.RegisterOrganization("Analytical Engines "+suffix, ptr("TAX-"+suffix), nil)
			ops.CreateRole("owner_"+suffix, "Owner").AssertFound()
			ops.GrantPermissions([]tenants.RoleGrant{
				{RoleKey: "owner_" + suffix, Permission: "listings.manage"},
				{RoleKey: "owner_" + suffix, Permission: "orders.view"},
			}).AssertRows(2)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		org, _ = orgF.Get()
		user, _ = userF.Get()
		return org, user
	}

	onboard("a") // warms the connection and describes the forwarded-value statement shape
	before := turns.Count()
	org, user := onboard("b")
	if got := turns.Count() - before; got != 1 {
		t.Fatalf("onboarding took %d network round trips, want 1", got)
	}

	var members *runtime.SliceFuture[tenants.Member]
	var perms *runtime.SliceFuture[tenants.Grant]
	if err := app.Write(ctx, tenant, func(p *platform.Pipeline) error {
		ops := tenants.In(p.Runtime(), tenant)
		ops.AddMember(org, user, "owner_b").AssertRows(1)
		members = ops.Members(org)
		perms = ops.Permissions(user)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	ms, _ := members.Get()
	if len(ms) != 1 || ms[0].Email != "ada.b@example.com" || ms[0].RoleKey != "owner_b" || ms[0].DisplayName != "Ada Lovelace b" {
		t.Fatalf("members = %+v", ms)
	}
	ps, _ := perms.Get()
	if len(ps) != 2 || ps[0].OrganizationID != org || ps[0].Permission != "listings.manage" || ps[1].Permission != "orders.view" {
		t.Fatalf("permissions = %+v", ps)
	}
	if st := app.Stats(); st.SequentialPipelines != 0 || st.WirePipelines < 3 {
		t.Fatalf("pipelines took the sequential path: %+v", st)
	}
}

// A failed assertion rolls the whole onboarding back: nothing of it is left.
func TestOnboardingRollsBackAsOne(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	app := d.Platform(t, platform.RoleApp)
	tenant := d.NewTenant(t)
	ctx := context.Background()

	err := app.Write(ctx, tenant, func(p *platform.Pipeline) error {
		ops := tenants.In(p.Runtime(), tenant)
		ops.CreateUser(ops.RegisterPerson("Grace", "Hopper", nil).Arg(), "grace@example.com")
		ops.AddMember(1, 1, "no-such-role").AssertRows(1).Label("membership")
		return nil
	})
	var ae *runtime.AssertionError
	if !errors.As(err, &ae) || ae.Label != "membership" {
		t.Fatalf("err = %v, want the membership assertion", err)
	}
	var user *runtime.RowFuture[tenants.User]
	if err := app.Read(ctx, tenant, func(p *platform.Pipeline) error {
		user = tenants.In(p.Runtime(), tenant).UserByEmail("grace@example.com")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := user.Get(); err != sql.ErrNoRows {
		t.Fatalf("the user of a rolled back pipeline exists: %v", err)
	}
}

func TestPartyIntegrity(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	op := d.Open(t, platform.RoleOperator, true) // bypasses row-level security: only constraints are tested
	tenant := d.NewTenant(t)
	ctx := context.Background()

	var org, person int64
	if err := op.QueryRowContext(ctx, `
		WITH o AS (INSERT INTO tenants.parties (tenant_id, kind, display_name) VALUES ($1, 'organization', 'Org') RETURNING id),
		     p AS (INSERT INTO tenants.parties (tenant_id, kind, display_name) VALUES ($1, 'person', 'Per Son') RETURNING id),
		     oo AS (INSERT INTO tenants.organizations (tenant_id, party_id, legal_name) SELECT $1, id, 'Org' FROM o),
		     pp AS (INSERT INTO tenants.people (tenant_id, party_id, given_name, family_name) SELECT $1, id, 'Per', 'Son' FROM p)
		SELECT o.id, p.id FROM o, p`, int64(tenant)).Scan(&org, &person); err != nil {
		t.Fatal(err)
	}

	for name, stmt := range map[string]struct {
		sql  string
		args []any
		want string
	}{
		"a person row cannot hang off an organization party": {
			`INSERT INTO tenants.people (tenant_id, party_id, given_name, family_name) VALUES ($1, $2, 'x', 'y')`,
			[]any{int64(tenant), org}, "people_tenant_id_party_id_kind_fkey"},
		"a user is a login of a person, not of an organization": {
			`INSERT INTO tenants.users (tenant_id, person_id, email) VALUES ($1, $2, 'org@example.com')`,
			[]any{int64(tenant), org}, "users_tenant_id_person_id_fkey"},
		"emails are stored lower-case": {
			`INSERT INTO tenants.users (tenant_id, person_id, email) VALUES ($1, $2, 'Per@Example.com')`,
			[]any{int64(tenant), person}, "users_email_check"},
		"one party per external reference": {
			`INSERT INTO tenants.parties (tenant_id, kind, display_name, external_ref) VALUES ($1, 'person', 'a', 'ref-1'), ($1, 'person', 'b', 'ref-1')`,
			[]any{int64(tenant)}, "parties_tenant_id_external_ref_key"},
		"a membership needs an organization, not a person": {
			`INSERT INTO tenants.memberships (tenant_id, organization_id, user_id, role_id) VALUES ($1, $2, 1, 1)`,
			[]any{int64(tenant), person}, "memberships_tenant_id_organization_id_fkey"},
	} {
		_, err := op.ExecContext(ctx, stmt.sql, stmt.args...)
		if got := platform.Constraint(err); got != stmt.want {
			t.Errorf("%s: constraint = %q (%v), want %q", name, got, err, stmt.want)
		}
	}
}

func TestSettingsAreJSONDocuments(t *testing.T) {
	t.Parallel()
	d := testpg.Get(t)
	app := d.Platform(t, platform.RoleApp)
	tenant := d.NewTenant(t)
	ctx := context.Background()

	if err := app.Write(ctx, tenant, func(p *platform.Pipeline) error {
		ops := tenants.In(p.Runtime(), tenant)
		ops.PutSetting("listing.moderation", json.RawMessage(`{"mode": "post", "max_images": 8}`)).AssertRows(1)
		ops.PutSetting("listing.moderation", json.RawMessage(`{"mode": "pre", "max_images": 8}`)).AssertRows(1)
		ops.PutSetting("checkout.max_items", json.RawMessage(`50`)).AssertRows(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var one *runtime.RowFuture[json.RawMessage]
	var all *runtime.SliceFuture[tenants.Setting]
	if err := app.Read(ctx, tenant, func(p *platform.Pipeline) error {
		ops := tenants.In(p.Runtime(), tenant)
		one, all = ops.Setting("listing.moderation"), ops.Settings()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	v, _ := one.Get()
	var doc struct{ Mode string }
	if err := json.Unmarshal(v, &doc); err != nil || doc.Mode != "pre" {
		t.Fatalf("setting = %s (%v), want the second write", v, err)
	}
	if rows, _ := all.Get(); len(rows) != 2 || rows[0].Key != "checkout.max_items" {
		t.Fatalf("settings = %+v", rows)
	}
}
