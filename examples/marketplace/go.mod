module github.com/CAFxX/sqlgen/examples/marketplace

go 1.27

require (
	github.com/CAFxX/sqlgen v0.0.0
	github.com/CAFxX/sqlgen/pgxwire v0.0.0
	github.com/jackc/pgx/v5 v5.13.0
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	golang.org/x/sync v0.24.0 // indirect
	golang.org/x/text v0.41.0 // indirect
)

replace github.com/CAFxX/sqlgen => ../..

replace github.com/CAFxX/sqlgen/pgxwire => ../../pgxwire

replace github.com/CAFxX/sqlgen/verify => ../../verify
