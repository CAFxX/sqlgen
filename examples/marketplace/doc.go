// Package marketplace is a multi-tenant marketplace built on sqlgen: see README.md and
// ARCHITECTURE.md.
//
// The code is under internal/: one package per module (platform, tenants, catalog, sellers, audit,
// search, pricing, inventory, orders), the application layer (app), the read API (httpapi) and the
// support for tests and seeding.
package marketplace
