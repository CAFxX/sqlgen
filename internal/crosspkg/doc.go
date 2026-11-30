// Package crosspkg holds the tests of independently generated packages used together: queries of one
// composed into statements of another, and operations of several queued on one pipeline.
//
// Each subdirectory is generated from its own sqlgen.yaml (scripts/sqlgen-all.sh; make check verifies
// they are up to date). a, b and c are SQLite packages whose statement Pick has the same name, position,
// parameters and shape in each package and different SQL, so the statement caches must tell them apart.
// d (postgres) and e (mysql) are packages of other engines, which must be rejected.
package crosspkg
