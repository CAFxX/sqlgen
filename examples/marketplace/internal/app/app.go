// Package app is the application layer: the use cases that span modules. Each one is a short script over the
// modules' typed steps, run as ONE transaction (and, on the wire path, one network round trip):
//
//	err := db.Write(ctx, tenant, func(p *platform.Pipeline) error {
//	    cat, sel := catalog.In(p.Runtime(), tenant), sellers.In(p.Runtime(), tenant)
//	    id := sel.OpenSeller(...)            // a step: returns a future
//	    sel.SetFulfillmentLocation(id.Arg()) // a later step takes the earlier step's value (on the server)
//	    p.If(cond, func(p *platform.Pipeline) { ... })
//	    return nil                           // the callback only queues; the pipeline runs when it returns
//	})
//
// Rules of the idiom: the orchestrator owns the transaction (platform.DB.Read / Write); modules contribute steps
// (In(p, tenant).Step(...)) and never reach into each other's tables; values flow between steps as runtime.Arg;
// branches are p.If on a future's condition; an assertion on a step (AssertRows, AssertFound) aborts and rolls
// back the whole pipeline; the callback is pure queuing, so the retry policy of Write can run it again.
package app

import (
	"context"
	"encoding/json"

	"github.com/CAFxX/sqlgen/examples/marketplace/internal/audit"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/catalog"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/platform"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/sellers"
	"github.com/CAFxX/sqlgen/examples/marketplace/internal/tenants"
	"github.com/CAFxX/sqlgen/runtime"
)

// App holds the use cases of the marketplace.
type App struct{ db *platform.DB }

// New returns the application on db.
func New(db *platform.DB) *App { return &App{db} }

// Location is a seller's fulfillment location.
type Location struct{ Country, Region, City, PostalCode, AddressLine string }

// SellerApplication is what a party submits to start selling: an organization (LegalName) or, when LegalName is
// empty, a person (GivenName, FamilyName).
type SellerApplication struct {
	Slug                  string
	LegalName, TaxID      string
	GivenName, FamilyName string
	ExternalRef           string // the caller's reference of the party: unique per marketplace, a repeated submission is refused
	Location              Location
	Actor                 *int64 // the user submitting it
}

// OnboardedSeller identifies what OnboardSeller created.
type OnboardedSeller struct{ PartyID, SellerID int64 }

// OnboardSeller creates a party, opens its seller account, sets its location, activates it and records the
// audit entry: tenants, sellers and audit in one transaction, one round trip. The party id and the seller id
// flow between the steps on the server. A seller that cannot be activated (no location) rolls everything back.
func (a *App) OnboardSeller(ctx context.Context, tenant platform.TenantID, in SellerApplication) (OnboardedSeller, error) {
	var party, seller *runtime.RowFuture[int64]
	err := a.db.Write(ctx, tenant, func(p *platform.Pipeline) error {
		people, sel, log := tenants.In(p.Runtime(), tenant), sellers.In(p.Runtime(), tenant), audit.In(p.Runtime(), tenant)

		ref := optional(in.ExternalRef)
		if in.LegalName != "" {
			party = people.RegisterOrganization(in.LegalName, optional(in.TaxID), ref)
		} else {
			party = people.RegisterPerson(in.GivenName, in.FamilyName, ref)
		}
		seller = sel.OpenSeller(party.Arg(), in.Slug).AssertFound()
		loc := in.Location
		sel.SetFulfillmentLocation(seller.Arg(), loc.Country, loc.Region, loc.City, loc.PostalCode, loc.AddressLine).AssertRows(1)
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

// PublishListing puts one listing live and records it. When the listing cannot go live nothing is written and
// the reasons are read in the same round trip: sellers (the update and the reasons), catalog (through the
// variant card the update is guarded by), audit (only on success), with an If choosing between the two outcomes.
func (a *App) PublishListing(ctx context.Context, tenant platform.TenantID, listing int64, actor *int64) (PublishResult, error) {
	var live *runtime.SliceFuture[sellers.PublishedListing]
	var blockers *runtime.SliceFuture[sellers.PublishBlocker]
	err := a.db.Write(ctx, tenant, func(p *platform.Pipeline) error {
		live = sellers.In(p.Runtime(), tenant).Publish([]int64{listing})
		p.If(live.Found(), func(p *platform.Pipeline) {
			audit.In(p.Runtime(), tenant).Record(actor, "listing.published", "listing", runtime.Val(listing), audit.NoDetails).AssertRows(1)
		}).Else(func(p *platform.Pipeline) {
			blockers = sellers.In(p.Runtime(), tenant).PublishBlockers(listing)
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

// PublishListings puts all the listings live or none: the first one that cannot go live aborts the transaction.
func (a *App) PublishListings(ctx context.Context, tenant platform.TenantID, listings []int64, actor *int64) error {
	return a.db.Write(ctx, tenant, func(p *platform.Pipeline) error {
		sel, log := sellers.In(p.Runtime(), tenant), audit.In(p.Runtime(), tenant)
		sel.Publish(listings).AssertRows(int64(len(listings))).Label("publish batch")
		for _, id := range listings {
			log.Record(actor, "listing.published", "listing", runtime.Val(id), audit.NoDetails)
		}
		return nil
	})
}

// SuspendSeller suspends a seller, pauses its live listings and records why, atomically; it returns how many
// listings went off the storefront. The database would refuse the commit if the listings were left published.
func (a *App) SuspendSeller(ctx context.Context, tenant platform.TenantID, seller int64, reason string, actor *int64) (paused int64, err error) {
	var pause *runtime.ExecFuture
	err = a.db.Write(ctx, tenant, func(p *platform.Pipeline) error {
		sel, log := sellers.In(p.Runtime(), tenant), audit.In(p.Runtime(), tenant)
		sel.Suspend(seller, reason).AssertRows(1).Label("suspend seller")
		pause = sel.PauseListings(seller)
		details, _ := json.Marshal(map[string]string{"reason": reason})
		log.Record(actor, "seller.suspended", "seller", runtime.Val(seller), details)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return pause.RowsAffected()
}

// StorefrontPage is everything a category page shows.
type StorefrontPage struct {
	Marketplace tenants.Tenant
	Breadcrumb  []catalog.CategoryCrumb
	Children    []catalog.Category
	Listings    []sellers.StorefrontListing
	Next        sellers.StorefrontCursor // zero when this is the last page
	More        bool
}

// Storefront reads a category page: the marketplace, the breadcrumb, the subcategories and one page of live
// listings of the whole subtree (sellers composing catalog's cards and category subtree and tenants' party
// directory): four modules' reads, one snapshot, one round trip.
func (a *App) Storefront(ctx context.Context, tenant platform.TenantID, category int64, sort sellers.StorefrontSort, after sellers.StorefrontCursor, limit int) (StorefrontPage, error) {
	var (
		market   *runtime.RowFuture[tenants.Tenant]
		crumbs   *runtime.SliceFuture[catalog.CategoryCrumb]
		children *runtime.SliceFuture[catalog.Category]
		listings *runtime.SliceFuture[sellers.StorefrontListing]
	)
	err := a.db.Read(ctx, tenant, func(p *platform.Pipeline) error {
		rt := p.Runtime()
		subtree := catalog.CategorySubtree(tenant, category)
		market = tenants.In(rt, tenant).Tenant().AssertFound()
		crumbs = catalog.In(rt, tenant).Breadcrumb(category)
		children = catalog.In(rt, tenant).Children(&category)
		listings = sellers.In(rt, tenant).Storefront(&subtree, sort, after, limit+1) // one more: is there a next page?
		return nil
	})
	if err != nil {
		return StorefrontPage{}, err
	}
	var page StorefrontPage
	if page.Marketplace, err = market.Get(); err != nil {
		return page, err
	}
	if page.Breadcrumb, err = crumbs.Get(); err != nil {
		return page, err
	}
	if page.Children, err = children.Get(); err != nil {
		return page, err
	}
	if page.Listings, err = listings.Get(); err != nil {
		return page, err
	}
	if page.More = len(page.Listings) > limit; page.More {
		page.Listings = page.Listings[:limit]
		page.Next = sellers.NextStorefrontCursor(page.Listings[limit-1], sort)
	}
	return page, nil
}

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
