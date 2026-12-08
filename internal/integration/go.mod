module github.com/CAFxX/sqlgen/internal/integration

go 1.27

require (
	github.com/CAFxX/sqlgen v0.0.0
	github.com/CAFxX/sqlgen/cmd/sqlgen-verify v0.0.0
	github.com/CAFxX/sqlgen/wire/mysqlwire v0.0.0
	github.com/CAFxX/sqlgen/wire/pgxwire v0.0.0
	github.com/go-sql-driver/mysql v1.10.2
	github.com/jackc/pgx/v5 v5.13.0
	modernc.org/sqlite v1.61.0
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	golang.org/x/sync v0.24.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.41.0 // indirect
	modernc.org/libc v1.79.0 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
)

replace github.com/CAFxX/sqlgen => ../../

replace github.com/CAFxX/sqlgen/wire/pgxwire => ../../wire/pgxwire

replace github.com/CAFxX/sqlgen/wire/mysqlwire => ../../wire/mysqlwire

replace github.com/CAFxX/sqlgen/cmd/sqlgen-verify => ../../cmd/sqlgen-verify
