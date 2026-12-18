# Developer entry points (CI runs the same targets). The real-engine suite lives in the nested module
# ./internal/integration so the root module keeps only yaml + sqlite as dependencies.

# `docker compose` where a daemon is reachable, otherwise the Lima wrapper used on this workstation.
COMPOSE ?= $(shell docker info >/dev/null 2>&1 && echo "docker compose" || echo "docker.lima compose")

# Engines are named once, everywhere (docker-compose.yml service, SQLGEN_ENGINES, SQLGEN_<NAME>_DSN / _PORT,
# CI matrix): postgres15 postgres18 cockroach yugabyte mysql84 mysql97 mariadb1011 mariadb123 tidb (plus the
# in-process sqlite for the integration suite). ENGINES is a comma separated subset; empty means all of them.
ENGINES ?=
# Per-run knobs of test-integration: GOTESTFLAGS=-v (the other engine targets take it too), INTEG_TIMEOUT=15m,
# RUN=<go test -run regex>, SMOKE=1, SHARD=k/n.
GOTESTFLAGS ?=
RUN ?=
INTEG_TIMEOUT ?= 45m
# SMOKE=1 runs only the smoke subset of the integration suite (SMOKE_RUN): a quick local check on the slow engines
# (YugabyteDB); CI runs the full suite on every engine. The subset covers the generated API (batch,
# lookup, keyset, update/delete, retries), the single-round-trip pipelines (guard matrix, differential fuzz,
# failure paths, round-trip counts) and the seeded differential fuzz.
SMOKE ?=
SMOKE_RUN ?= ^(TestRealEnginePipelineGuardMatrix|TestRealEnginePipelineDifferentialFuzz|TestRealEnginePipelineWireMatchesSequential|TestRealEngineWireFailurePathsLeaveTheConnectionClean|TestRealEngineWirePipelineTxIsOneRoundTrip|TestRealEngineBatchInsertAndLookup|TestRealEngineKeysetPagination|TestRealEngineUpdateAndDelete|TestRealEngineReturningSupport|TestRealEngineDeadlockIsRetryable|TestRealEngineSerializationFailureIsRetryable|TestFuzzConditionalFlags|TestFuzzComposedQueries)$$
run_regex = $(if $(SMOKE),$(SMOKE_RUN),$(RUN))
# SHARD=k/n runs (instead of RUN / SMOKE) the k-th of n shards of the integration suite, split by recorded cost:
# every test falls into exactly one (internal/testshard, whose `record` command writes DURATIONS from CI logs).
SHARD ?=
DURATIONS ?= scripts/test-durations-$(ENGINES).txt
shard_regex = go run ./internal/testshard plan -dir internal/integration -durations $(DURATIONS) -shard $(SHARD)

# PG_POOL=pgxwire gives the integration suite pgxwire pools on the PostgreSQL-protocol engines, where it otherwise
# uses pgx's stdlib driver: the same suite then checks sqlgen's sequential calls run in-band (test-postgres18 runs both).
PG_POOL ?=

# t.Parallel width of the engine suites: 8 per engine of ENGINES, as a test runs its engines one after the other.
# With YugabyteDB among them (as when ENGINES is empty: all of them) 4: every backend costs memory of its own, and the
# server's get killed at the compose stack's 4 GiB limit.
engine_words = $(subst $(comma), ,$(ENGINES))
PARALLEL ?= $(if $(filter yugabyte,$(or $(engine_words),yugabyte)),4,$(shell echo $$((8 * $(words $(engine_words))))))

comma := ,
ENV := . scripts/engines-env.sh &&

# Per-target time of `make fuzz`; time per benchmark of `make bench-smoke`.
FUZZTIME ?= 3m
BENCHTIME ?= 100ms

.PHONY: all test test-cover test-race test-race-hermetic check gen api fuzz bench-smoke test-fuzz-sqlite-full test-fuzz-sqlite-race test-fuzz-sqlite-random test-integration-random test-marketplace test-marketplace-app test-marketplace-slow test-marketplace-rest marketplace-packages test-postgres18 marketplace-build engines-up engines-build engines-down test-engines test-integration test-integration-pgxwire test-pgxwire test-pgxwire-engine test-mysqlwire test-mysqlwire-engine test-wire-hermetic test-fuzz-sqlite bench-engines test-verify verify

all: check test

# Hermetic tests (SQLite + mock driver, the fuzz targets' seed corpora included); no containers needed. Every test
# runs twice: at full size with the coverage gate, and under the race detector (where only the heavy
# single-goroutine property loops are smaller: raceReduced in internal/gen/race_test.go; SQLGEN_RACE_FULL=1 runs those in full).
test: test-cover test-race

test-cover:
	go test -count=1 -covermode=atomic -coverprofile=coverage.out ./...
	scripts/covgate.sh coverage.out 95 total

test-race:
	go test -race -count=1 ./...

# CI's race job: every hermetic suite under the race detector, at once on one machine (the SQLite ones are mostly
# single-goroutine loops, which alone leave most cores idle): the root module's, the wire drivers', sqlgen-verify's and
# every configuration verified against SQLite, and the SQLite differential fuzz. A failing suite does not stop the
# others; make names each one at the end.
test-race-hermetic:
	+$(MAKE) --no-print-directory -k -j4 --output-sync=target test-race test-wire-hermetic verify test-fuzz-sqlite-race ENGINES=sqlite

# Native Go fuzzing, FUZZTIME per target of scripts/fuzz-targets.txt (.github/workflows/fuzz.yml runs it nightly).
fuzz:
	scripts/fuzz.sh run $(FUZZTIME)

# Every benchmark of the root module, briefly: fails if one of them reports nothing.
bench-smoke:
	scripts/bench-smoke.sh $(BENCHTIME)

# gofmt, vet of every module, the committed fixtures and generated code are up to date, the list of fuzz targets
# matches the code.
check:
	@out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "needs gofmt:"; echo "$$out"; exit 1; fi
	@for m in . internal/integration wire/pgxwire wire/mysqlwire cmd/sqlgen-verify examples/marketplace; do (cd $$m && go vet ./...) || exit 1; done
	cd internal/integration && go run ./fixtures -check
	scripts/sqlgen-all.sh -check
	scripts/fuzz.sh check

# Regenerate the engine fixtures from their templates (internal/integration/fixtures), then every generated package.
gen:
	cd internal/integration && go run ./fixtures
	scripts/sqlgen-all.sh

# Rewrite the snapshots of the public packages' exported API (internal/repolint/testdata/api), which a test
# compares with the source.
api:
	SQLGEN_UPDATE_API=1 go test -count=1 -run '^TestPublicAPI$$' ./internal/repolint

# The flagship marketplace example (nested module ./examples/marketplace) against PostgreSQL 18: every test
# creates a throwaway database (dropped afterwards) on the server named by SQLGEN_POSTGRES18_DSN, and
# sqlgen-verify checks every module's configuration against it. `make engines-up ENGINES=postgres18` first.
# Four packages of four tests at a time, as on a CI runner: with the defaults of a larger machine they exhaust the
# server's connections.
# MARKETPLACE_PART splits the packages into three parts that CI runs as three jobs: app is internal/app, slow the
# packages whose tests take longest after it (a plain list, to be rebalanced from the CI logs when the times drift),
# and rest every other package, new ones included. Together they run every test once; without it all of them run.
# `make marketplace-packages MARKETPLACE_PART=...` lists the packages of a part.
marketplace_app = internal/app
marketplace_slow = internal/payflow internal/pricing internal/search
marketplace_listed = $(if $(filter rest,$(MARKETPLACE_PART)),$(marketplace_app) $(marketplace_slow),$(marketplace_$(MARKETPLACE_PART)))
marketplace_list = go list -f '{{.ImportPath}}' ./...$(if $(MARKETPLACE_PART), | grep $(if $(filter rest,$(MARKETPLACE_PART)),-v) -x $(foreach p,$(marketplace_listed),-e "$$(go list -m)/$(p)"))
marketplace_pkgs = "$$($(marketplace_list))"
marketplace_check = $(if $(filter-out app slow rest,$(MARKETPLACE_PART)),$(error MARKETPLACE_PART=$(MARKETPLACE_PART): want app, slow or rest))
test-marketplace:
	$(marketplace_check)$(ENV) cd examples/marketplace && pkgs=$(marketplace_pkgs) && [ -n "$$pkgs" ] && SQLGEN_REQUIRE_ENGINES=1 go test -race -count=1 -p 4 -parallel 4 $(if $(RUN),-run '$(RUN)') $(GOTESTFLAGS) $$pkgs

marketplace-packages:
	$(marketplace_check)cd examples/marketplace && $(marketplace_list)

test-marketplace-app test-marketplace-slow test-marketplace-rest: test-marketplace-%:
	+$(MAKE) --no-print-directory test-marketplace MARKETPLACE_PART=$*

# Every suite that runs against PostgreSQL 18 (the engine suites and the marketplace's), in the groups that CI runs as
# the jobs engines-postgres18-<group> (one runner and one server each; the groups are balanced by their duration), and
# `make test-postgres18` runs all of them at once on one server. A failing suite does not stop the others; make names
# each one at the end. integration: the integration suite on both pools; rest: sqlgen-verify's and pgxwire's own tests
# and the marketplace's other packages.
pg18_integration = test-integration test-integration-pgxwire
pg18_marketplace-app = test-marketplace-app
pg18_marketplace-slow = test-marketplace-slow
pg18_rest = test-marketplace-rest test-verify test-pgxwire
pg18 = +$(MAKE) --no-print-directory -k -j4 --output-sync=target ENGINES=postgres18

test-postgres18:
	$(pg18) $(foreach g,$(pg18_groups),$(pg18_$(g)))

pg18_groups = integration marketplace-app marketplace-slow rest
pg18_targets = $(addprefix test-postgres18-,$(pg18_groups))
.PHONY: $(pg18_targets)
$(pg18_targets): test-postgres18-%:
	$(pg18) $(pg18_$*)

# The integration suite on pgxwire pools (PG_POOL above).
test-integration-pgxwire:
	+$(MAKE) --no-print-directory test-integration PG_POOL=pgxwire

# Real engines: PostgreSQL 15/18, CockroachDB, YugabyteDB, MySQL 8.4/9.7, MariaDB 10.11/12.3, TiDB. The integration module
# also exercises pgxwire and mysqlwire (single-round-trip pipelines); `test-pgxwire` / `test-mysqlwire`
# run the drivers' own tests. ENGINES narrows engines-up and every test target.
engines-up:
	$(COMPOSE) up -d --wait $(subst $(comma), ,$(ENGINES))

engines-down:
	$(COMPOSE) down --volumes

# Compiles the test binaries the engine targets run for ENGINES (all when empty), without running them.
engine_list = $(or $(subst $(comma), ,$(ENGINES)),postgres18 mysql84)
wire_modules = $(if $(filter postgres% cockroach yugabyte,$(engine_list)),wire/pgxwire) $(if $(filter mysql% mariadb% tidb,$(engine_list)),wire/mysqlwire)
engines-build:
	cd internal/integration && go test -race -exec true ./...
	cd cmd/sqlgen-verify && go test -race -exec true ./...
	@for m in $(wire_modules); do echo "cd $$m && go test -race -cover -covermode=atomic -exec true ./..."; (cd $$m && go test -race -cover -covermode=atomic -exec true ./...) || exit 1; done

marketplace-build:
	cd examples/marketplace && go test -race -exec true ./...

# make test-engines                      -> every engine
# make test-engines ENGINES=postgres18   -> only the named engines
test-engines: test-integration test-pgxwire test-mysqlwire

# The integration module (every engine in ENGINES, or all; a missing DSN fails instead of skipping). Its tests,
# like those of the drivers and verify below, run in parallel (PARALLEL), integration's and verify's each in a
# database of its own (internal/testdb; verify's take turns on YugabyteDB instead).
test-integration:
	$(if $(SHARD),regex=$$($(shard_regex)) &&) $(ENV) cd internal/integration && SQLGEN_REQUIRE_ENGINES=1 SQLGEN_ENGINES=$(ENGINES) SQLGEN_PG_POOL=$(PG_POOL) go test -race -count=1 -parallel $(PARALLEL) -timeout $(INTEG_TIMEOUT) $(if $(SHARD),-run "$$regex",$(if $(run_regex),-run '$(run_regex)')) $(GOTESTFLAGS) ./...

# The wire drivers' own tests (pgxwire: PostgreSQL / CockroachDB / YugabyteDB; mysqlwire: MySQL / MariaDB / TiDB;
# skipped when no DSN is set). With ENGINES set, the driver's coverage must stay >= 90% against each engine on its own:
# every engine of the list runs (and is gated) separately, the failing ones are named at the end, and none is skipped
# because another failed (the + runs it under make -n too, which then shows the recipe of every engine).
each_engine = +@failed=; for e in $(or $(subst $(comma), ,$(ENGINES)),'') ; do $(MAKE) --no-print-directory $(1) ENGINES=$$e || failed="$$failed $${e:-all}"; done; [ -z "$$failed" ] || { echo "$(1) failed for:$$failed" >&2; exit 1; }

test-pgxwire:
	$(call each_engine,test-pgxwire-engine)
test-pgxwire-engine:
	$(ENV) cd wire/pgxwire && SQLGEN_ENGINES=$(ENGINES) go test -race -count=1 -parallel $(PARALLEL) -coverprofile=cover.out $(GOTESTFLAGS) ./...
	@if [ -n "$(ENGINES)" ]; then cd wire/pgxwire && ../../scripts/covgate.sh cover.out 90 pgxwire; fi

test-mysqlwire:
	$(call each_engine,test-mysqlwire-engine)
test-mysqlwire-engine:
	$(ENV) cd wire/mysqlwire && SQLGEN_ENGINES=$(ENGINES) go test -race -count=1 -parallel $(PARALLEL) -coverprofile=cover.out $(GOTESTFLAGS) ./...
	@if [ -n "$(ENGINES)" ]; then cd wire/mysqlwire && ../../scripts/covgate.sh cover.out 90 mysqlwire; fi

# The wire drivers' hermetic tests (no engines; the engine tests are skipped without DSNs).
test-wire-hermetic:
	cd wire/pgxwire && go test -race -count=1 ./...
	cd wire/mysqlwire && go test -race -count=1 ./...

# sqlgen-verify (module ./cmd/sqlgen-verify): its own tests on SQLite and on every engine in ENGINES (all of them when
# ENGINES is empty) whose DSN is set: mistakes are reported exactly, the type tables match the drivers.
test-verify:
	$(ENV) cd cmd/sqlgen-verify && SQLGEN_ENGINES=$(verify_engines) go test -race -count=1 -parallel $(PARALLEL) $(GOTESTFLAGS) ./...

# make verify ENGINES=postgres18,mysql84 -> test-verify, then every configuration of the repository (examples,
# integration and internal test fixtures) must verify clean against SQLite and the named engines (all of
# them when ENGINES is empty; a missing DSN fails). test-integration runs the same check on its engines.
verify: test-verify
	$(ENV) cd internal/integration && SQLGEN_REQUIRE_ENGINES=1 SQLGEN_ENGINES=$(verify_engines) go test -race -count=1 -parallel $(PARALLEL) -run '^TestVerify' ./

verify_engines = $(if $(ENGINES),$(ENGINES)$(comma)sqlite)

# The seeded differential suite against in-process SQLite (the engines run it as part of test-integration): the
# full case counts without the race detector, then under it (fewer cases for the single-goroutine suites).
# The seed is fixed, so a gate run is deterministic; SQLGEN_FUZZ_SEED=<n> chooses another.
test-fuzz-sqlite: test-fuzz-sqlite-full test-fuzz-sqlite-race

# The same suite, and test-integration's fuzzers, with a fresh seed (nightly.yml), printed first so that a
# failure can be replayed: SQLGEN_FUZZ_SEED=<n> make test-fuzz-sqlite (or test-integration).
FRESH_SEED = seed=$$(od -An -N8 -tu8 /dev/urandom | tr -d ' ') && echo "SQLGEN_FUZZ_SEED=$$seed" && SQLGEN_FUZZ_SEED=$$seed

test-fuzz-sqlite-random:
	@$(FRESH_SEED) $(MAKE) test-fuzz-sqlite

test-integration-random:
	@$(FRESH_SEED) $(MAKE) test-integration

test-fuzz-sqlite-full:
	cd internal/integration && SQLGEN_ENGINES=sqlite go test -count=1 -run 'TestFuzz' ./

test-fuzz-sqlite-race:
	cd internal/integration && SQLGEN_ENGINES=sqlite go test -race -count=1 -run 'TestFuzz' ./

# Overhead of a generated call vs hand-written database/sql on real servers (ENGINES is required).
bench-engines:
	$(ENV) cd internal/integration && SQLGEN_ENGINES=$(ENGINES) go test -run '^$$' -bench . -benchtime=2s ./...
