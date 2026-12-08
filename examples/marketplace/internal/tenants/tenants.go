// Package tenants owns marketplaces (tenants), the party model (people, organizations), users,
// roles, memberships and per-tenant settings.
//
// What other modules may use is in this file and contract.go: typed operations that queue on a
// shared pipeline (In, Provision) and named queries (PartyDirectory). The tables and the generated
// package stay private.
//
// Composition idioms (the same in every module; ARCHITECTURE.md, "Composition across modules"):
// operations are methods of Ops, a tenant-bound view of a shared pipeline, In(p, tenant).Step(...),
// which queue one typed step and return its future; the orchestrator owns the transaction and steps
// never begin one; a step takes a value from an earlier step as sqlgen.Arg (future.Arg()) and a
// known value as sqlgen.Val(v); data of other modules arrives as their public queries, composed
// into this module's SQL, never through their tables.
package tenants

import (
	"embed"
	"encoding/json"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants/internal/tenantsdb"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrations is the module's migration set.
func Migrations() migrate.Module {
	return migrate.Module{Name: "tenants", FS: migrations, Dir: "migrations"}
}

// Row types of the operations below.
type (
	Tenant    = tenantsdb.Tenant
	User      = tenantsdb.User
	Member    = tenantsdb.Member
	Grant     = tenantsdb.Grant
	Setting   = tenantsdb.Setting
	RoleGrant = tenantsdb.RoleGrant
)

// Party kinds.
const (
	KindPerson       = "person"
	KindOrganization = "organization"
)

// Control is the control-plane view of a pipeline: operations that span tenants. Run it on a
// pipeline from platform.DB.Control with the operator role.
type Control struct{ pl *tenantsdb.Pipeline }

// Provision returns the control-plane view of p.
func Provision(p *sqlgen.Pipeline) Control { return Control{tenantsdb.WrapPipeline(p)} }

// CreateTenant adds a marketplace and returns its id: one step of app.ProvisionMarketplace, which
// writes what a marketplace also needs of other modules.
func (c Control) CreateTenant(slug, name, currency string) *sqlgen.RowFuture[int64] {
	return c.pl.CreateTenant(slug, name, currency)
}

// After reads at most limit marketplaces' ids greater than after, in order (0: from the first). The
// pipeline fails unless its role sees every tenant's rows: it is how a pass over all of them walks.
func After(p *sqlgen.Pipeline, after platform.TenantID, limit int) *sqlgen.SliceFuture[int64] {
	platform.RequireEveryTenant(p)
	return tenantsdb.WrapPipeline(p).TenantsAfter(int64(after), int64(limit))
}

// Ops is the view of a pipeline for one tenant: every statement it queues carries that tenant's id
// (the database enforces it again through row-level security).
type Ops struct {
	pl     *tenantsdb.Pipeline
	tenant int64
}

// In returns the tenants module's operations on p for the tenant.
func In(p *sqlgen.Pipeline, tenant platform.TenantID) Ops {
	return Ops{tenantsdb.WrapPipeline(p), int64(tenant)}
}

// Tenant reads the marketplace itself.
func (o Ops) Tenant() *sqlgen.RowFuture[Tenant] { return o.pl.GetTenant(o.tenant) }

// RegisterPerson creates a person party and returns its id. externalRef, when not nil, is the
// caller's duplicate guard: it is unique per tenant, so registering the same party twice fails with
// a constraint error (the caller then looks the party up) instead of creating it twice.
func (o Ops) RegisterPerson(givenName, familyName string,
	externalRef *string) *sqlgen.RowFuture[int64] {
	party := o.pl.InsertParty(o.tenant, KindPerson, givenName+" "+familyName,
		externalRef).AssertFound()
	return o.pl.InsertPerson(o.tenant, party.Arg(), givenName, familyName).AssertFound()
}

// RegisterOrganization creates an organization party and returns its id.
func (o Ops) RegisterOrganization(legalName string, taxID,
	externalRef *string) *sqlgen.RowFuture[int64] {
	party := o.pl.InsertParty(o.tenant, KindOrganization, legalName, externalRef).AssertFound()
	return o.pl.InsertOrganization(o.tenant, party.Arg(), legalName, taxID).AssertFound()
}

// CreateUser creates the login of a person. The person may be a value produced earlier in the same
// pipeline (RegisterPerson(...).Arg()).
func (o Ops) CreateUser(person sqlgen.Arg[int64], email string) *sqlgen.RowFuture[int64] {
	return o.pl.CreateUser(o.tenant, person, email)
}

// UserByEmail finds a user; the future's Get returns sql.ErrNoRows when there is none.
func (o Ops) UserByEmail(email string) *sqlgen.RowFuture[User] {
	return o.pl.GetUserByEmail(o.tenant, email)
}

// CreateRole creates (or renames) a role by key and returns its id.
func (o Ops) CreateRole(key, name string) *sqlgen.RowFuture[int64] {
	return o.pl.CreateRole(o.tenant, key, name)
}

// GrantPermissions grants permissions to roles named by key. Roles that do not exist are skipped,
// so callers assert the affected-row count when that matters.
func (o Ops) GrantPermissions(grants []RoleGrant) *sqlgen.ExecFuture {
	return o.pl.GrantPermissions(o.tenant, grants)
}

// AddMember makes the user a member of the organization with the role (an existing membership
// changes role). Zero rows are affected when the role key does not exist.
func (o Ops) AddMember(organizationID, userID int64, roleKey string) *sqlgen.ExecFuture {
	return o.pl.AddMember(o.tenant, organizationID, userID, roleKey)
}

// Members lists the members of an organization.
func (o Ops) Members(organizationID int64) *sqlgen.SliceFuture[Member] {
	return o.pl.OrganizationMembers(o.tenant, organizationID)
}

// Permissions lists what the user may do for each organization they belong to.
func (o Ops) Permissions(userID int64) *sqlgen.SliceFuture[Grant] {
	return o.pl.UserPermissions(o.tenant, userID)
}

// PutSetting stores a JSON document under a setting key.
func (o Ops) PutSetting(key string, value json.RawMessage) *sqlgen.ExecFuture {
	return o.pl.PutSetting(o.tenant, key, value)
}

// Setting reads one setting.
func (o Ops) Setting(key string) *sqlgen.RowFuture[json.RawMessage] {
	return o.pl.GetSetting(o.tenant, key)
}

// Settings lists every setting of the tenant.
func (o Ops) Settings() *sqlgen.SliceFuture[Setting] { return o.pl.ListSettings(o.tenant) }
