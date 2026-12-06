// Package audit owns the append-only audit log: who did what to which entity.
//
// It is the smallest module and the model for how a module contributes a step to another module's
// transaction: Record queues one INSERT on the shared pipeline, with the subject taken from an
// earlier step as a forwarded value, so a business change and its audit entry commit (or roll back)
// together.
package audit

import (
	"embed"
	"encoding/json"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/audit/internal/auditdb"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/migrate"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/runtime"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Migrations is the module's migration set.
func Migrations() migrate.Module {
	return migrate.Module{Name: "audit", FS: migrations, Dir: "migrations"}
}

// Entry is one audit row.
type Entry = auditdb.Entry

// Ops is the view of a pipeline for one tenant.
type Ops struct {
	pl     *auditdb.Pipeline
	tenant int64
}

// In returns the audit operations on p for the tenant.
func In(p *runtime.Pipeline, tenant platform.TenantID) Ops {
	return Ops{auditdb.WrapPipeline(p), int64(tenant)}
}

// NoDetails is an entry without details.
var NoDetails = json.RawMessage(`{}`)

// Record appends an entry. action is "area.verb" ("listing.published"), subjectType the kind of
// entity ("listing"), subject its id (an earlier step's future.Arg(), or runtime.Val(id)). actor is
// the user acting, if any.
func (o Ops) Record(actor *int64, action, subjectType string, subject runtime.Arg[int64],
	details json.RawMessage) *runtime.ExecFuture {
	return o.pl.Record(o.tenant, actor, action, subjectType, subject, details)
}

// History lists the latest entries about one entity, newest first.
func (o Ops) History(subjectType string, subject int64, limit int) *runtime.SliceFuture[Entry] {
	return o.pl.SubjectHistory(o.tenant, subjectType, subject, int64(limit))
}
