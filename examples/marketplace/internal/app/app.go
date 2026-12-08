// Package app is the application layer: the use cases that span modules. Each one is a short script
// over the modules' typed steps, run as ONE transaction (and, on the wire path, one network round
// trip):
//
//	err := db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
//	    cat, sel := catalog.In(p, tenant), sellers.In(p, tenant)
//	    id := sel.OpenSeller(...)            // a step: returns a future
//	    sel.SetFulfillmentLocation(id.Arg()) // a later step takes the value (on the server)
//	    p.If(cond, func(p *sqlgen.Pipeline) { ... })
//	    return nil                           // only queues: the pipeline runs on return
//	})
//
// Rules of the idiom: the orchestrator owns the transaction (platform.DB.Read / Write); modules
// contribute steps (In(p, tenant).Step(...)) and never reach into each other's tables; values flow
// between steps as sqlgen.Arg; p is the shared *sqlgen.Pipeline (no module owns it: every
// module's In takes it), so branches are p.If on a future's condition, and the arm's closure
// receives the same type; an assertion on a step (AssertRows, AssertFound) aborts and rolls back
// the whole pipeline; the callback is pure queuing, so the retry policy of Write can run it again.
package app

import (
	"context"
	"encoding/json"

	"github.com/CAFxX/sqlgen"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/audit"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/ledger"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/pricing"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
)

// App holds the use cases of the marketplace.
type App struct{ db *platform.DB }

// New returns the application on db.
func New(db *platform.DB) *App { return &App{db} }

// Marketplace is what the control plane provisions.
type Marketplace struct {
	Slug, Name, Currency string
	CommissionBPS        int32 // what it takes of a sale, in basis points: 0 to 10000
}

// ProvisionMarketplace creates a marketplace and its ledger's terms, without which it could capture
// no payment, in one transaction: this is the only way one comes to be. It is the control plane's:
// the App is on a database of the operator role.
func (a *App) ProvisionMarketplace(ctx context.Context,
	in Marketplace) (platform.TenantID, error) {
	var id *sqlgen.RowFuture[int64]
	if err := a.db.Control(ctx, func(p *sqlgen.Pipeline) error {
		id = tenants.Provision(p).CreateTenant(in.Slug, in.Name, in.Currency).AssertFound()
		ledger.Provision(p).Terms(id.Arg(), in.CommissionBPS)
		return nil
	}); err != nil {
		return 0, err
	}
	v, err := id.Get()
	return platform.TenantID(v), err
}

// Location is a seller's fulfillment location.
type Location struct{ Country, Region, City, PostalCode, AddressLine string }

// SellerApplication is what a party submits to start selling: an organization (LegalName) or, when
// LegalName is empty, a person (GivenName, FamilyName).
type SellerApplication struct {
	Slug                  string
	LegalName, TaxID      string
	GivenName, FamilyName string
	// the caller's reference of the party: unique per marketplace, a repeated submission is refused
	ExternalRef string
	Location    Location
	Actor       *int64 // the user submitting it
}

// OnboardedSeller identifies what OnboardSeller created.
type OnboardedSeller struct{ PartyID, SellerID int64 }

// OnboardSeller creates a party, opens its seller account, sets its location, activates it and
// records the audit entry: tenants, sellers and audit in one transaction, one round trip. The party
// id and the seller id flow between the steps on the server. A seller that cannot be activated (no
// location) rolls everything back.
func (a *App) OnboardSeller(ctx context.Context, tenant platform.TenantID,
	in SellerApplication) (OnboardedSeller, error) {
	var party, seller *sqlgen.RowFuture[int64]
	err := a.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		people, sel, log := tenants.In(p, tenant), sellers.In(p, tenant), audit.In(p, tenant)

		ref := optional(in.ExternalRef)
		if in.LegalName != "" {
			party = people.RegisterOrganization(in.LegalName, optional(in.TaxID), ref)
		} else {
			party = people.RegisterPerson(in.GivenName, in.FamilyName, ref)
		}
		seller = sel.OpenSeller(party.Arg(), in.Slug).AssertFound()
		loc := in.Location
		sel.SetFulfillmentLocation(seller.Arg(), loc.Country, loc.Region, loc.City, loc.PostalCode,
			loc.AddressLine).AssertRows(1)
		sel.Activate(seller.Arg()).AssertRows(1).Label("activate seller")
		log.Record(in.Actor, "seller.onboarded", "seller", seller.Arg(), audit.NoDetails)
		return nil
	})
	if err != nil {
		return OnboardedSeller{}, err
	}
	var out OnboardedSeller
	if out.PartyID, err = party.Get(); err != nil {
		return OnboardedSeller{}, err
	}
	out.SellerID, err = seller.Get()
	return out, err
}

// PublishResult is the outcome of PublishListing.
type PublishResult struct {
	Published bool
	Blockers  []sellers.PublishBlocker // why not, when it was not
}

// PublishListing puts one listing live and records it. When the listing cannot go live nothing is
// written and the reasons are read in the same round trip: sellers (the update and the reasons),
// catalog (through the variant card the update is guarded by), audit (only on success), with an If
// choosing between the two outcomes.
func (a *App) PublishListing(ctx context.Context, tenant platform.TenantID, listing int64,
	actor *int64) (PublishResult, error) {
	var live *sqlgen.SliceFuture[sellers.PublishedListing]
	var blockers *sqlgen.SliceFuture[sellers.PublishBlocker]
	err := a.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		live = sellers.In(p, tenant).Publish([]int64{listing})
		p.If(live.Found(), func(p *sqlgen.Pipeline) {
			audit.In(p, tenant).Record(actor, "listing.published", "listing", sqlgen.Val(listing),
				audit.NoDetails).AssertRows(1)
		}).Else(func(p *sqlgen.Pipeline) {
			blockers = sellers.In(p, tenant).PublishBlockers(listing)
		})
		return nil
	})
	if err != nil {
		return PublishResult{}, err
	}
	ids, err := live.Get()
	if err != nil || len(ids) == 1 {
		return PublishResult{Published: len(ids) == 1}, err
	}
	b, err := blockers.Get()
	return PublishResult{Blockers: b}, err
}

// PublishListings puts all the listings live or none: the first one that cannot go live aborts the
// transaction.
func (a *App) PublishListings(ctx context.Context, tenant platform.TenantID, listings []int64,
	actor *int64) error {
	return a.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		sel, log := sellers.In(p, tenant), audit.In(p, tenant)
		sel.Publish(listings).AssertRows(int64(len(listings))).Label("publish batch")
		for _, id := range listings {
			log.Record(actor, "listing.published", "listing", sqlgen.Val(id), audit.NoDetails)
		}
		return nil
	})
}

// SuspendSeller suspends a seller, pauses its live listings and records why, atomically; it returns
// how many listings went off sale.
func (a *App) SuspendSeller(ctx context.Context, tenant platform.TenantID, seller int64,
	reason string, actor *int64) (paused int64, err error) {
	var suspension *sellers.Suspension
	err = a.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		sel, log := sellers.In(p, tenant), audit.In(p, tenant)
		suspension = sel.Suspend(seller, reason)
		details, _ := json.Marshal(map[string]string{"reason": reason})
		log.Record(actor, "seller.suspended", "seller", sqlgen.Val(seller), details)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return suspension.Paused()
}

// ChangePrice changes a listing's price as of now: the asking price (what search shows) and the
// price history (what a quote answers for any time) change together or not at all, and a change
// is recorded in the audit log. A price change that the history refuses (pricing.PriceOverlaps: a
// period of the listing that begins in the future) undoes the asking price's too. A
// change to the price in force (a retry) changes nothing and records nothing.
func (a *App) ChangePrice(ctx context.Context, tenant platform.TenantID, listing, priceMinor int64,
	actor *int64) error {
	return a.db.Write(ctx, tenant, func(p *sqlgen.Pipeline) error {
		changed := sellers.In(p, tenant).ChangePrice(listing, priceMinor,
			pricing.FollowAskingPrices)
		p.If(changed.Found(), func(p *sqlgen.Pipeline) {
			details, _ := json.Marshal(map[string]int64{"price_minor": priceMinor})
			audit.In(p, tenant).Record(actor, "listing.price_changed", "listing",
				sqlgen.Val(listing), details)
		})
		return nil
	})
}

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
