TOOL := go tool -modfile=tools/tools.mod
BUF := $(TOOL) buf
GOLANGCI_LINT := $(TOOL) golangci-lint

# Paths whose contents are produced by `make gen` and must never drift.
GENERATED := gen internal/apiserver/servicegen internal/store/sqlite/db

.PHONY: all gen check lint lint-proto lint-go breaking test e2e test-e2e-race stress e2e-host e2e-hangar build-deploy gen-check dev tools deps

all: check

deps: node_modules/.modules.yaml

node_modules/.modules.yaml: package.json pnpm-lock.yaml gen/ts/package.json
	pnpm install --frozen-lockfile

gen: deps
	@if [ -n "$$(find proto -name '*.proto' 2>/dev/null)" ]; then \
		$(BUF) generate && $(BUF) generate --template buf.gen.tower.yaml; \
	else \
		echo "gen: no .proto files yet"; \
	fi
	$(TOOL) sqlc generate

lint: lint-proto lint-go

lint-proto:
	@if [ -n "$$(find proto -name '*.proto' 2>/dev/null)" ]; then $(BUF) lint; fi

lint-go:
	$(GOLANGCI_LINT) run ./...
	$(GOLANGCI_LINT) run --build-tags testbed ./test/testbed/...
	$(GOLANGCI_LINT) run --build-tags hangar ./test/hangar/...
	$(GOLANGCI_LINT) run --build-tags boostcheck ./test/boostcheck/...

# Compares against main; skipped while main has no schema to compare with.
breaking:
	@if git cat-file -e main:proto 2>/dev/null; then \
		$(BUF) breaking --against '.git#branch=main'; \
	else \
		echo "breaking: main has no proto/ yet"; \
	fi

# The race detector, but not on the SQLite driver: SQLite translated to Go,
# whose instrumented memory accesses cost a third of a race run's CPU.
RACE := -race -gcflags=modernc.org/...=-race=false

test:
	go test $(RACE) -timeout 20m ./...

# Hermetic end-to-end tests: tower, hostd and the CLI with fake drivers.
# Without the race detector and in parallel; test-e2e-race runs them under
# it, one at a time (docs/conventions/testing.md says why). Both pass while
# test/e2e holds no package yet.
e2e:
	@if [ -n "$$(find test/e2e -name '*.go' 2>/dev/null)" ]; then \
		go test -timeout 20m -tags e2e ./test/e2e/...; \
	else \
		echo "e2e: no packages under test/e2e yet"; \
	fi

test-e2e-race:
	@if [ -n "$$(find test/e2e -name '*.go' 2>/dev/null)" ]; then \
		go test $(RACE) -parallel 1 -timeout 40m -tags e2e ./test/e2e/...; \
	else \
		echo "test-e2e-race: no packages under test/e2e yet"; \
	fi

# The stress job's load on this machine (tools/stress.sh): -race
# -shuffle=on with GOMAXPROCS=2 and CPU burners, quarantined tests included.
# PKG=packages picks some (default ./...), COUNT=n the runs of each test
# (default 20), RUN=regexp some tests. docs/decisions/testing-strategy.md
# says when to run it.
stress:
	./tools/stress.sh

# Real-host tests (L4) on a testbed test/testbed/setup.sh made: the
# drivers' conformance suites against the real drivers, the provider
# contract against hostd over them (in process and through its tunnel),
# the storage driver on the host, and the demo and a k3s machine end to end
# (docs/runbook/testbed.md). The tests are built as you and run as root,
# one package at a time. RUN=regexp picks some; PKG=drivers one package.
# e2e makes the five base images from nothing at each run, some ten
# minutes; a passing run takes about an hour.
TESTBED_PKGS = $(if $(PKG),./test/testbed/$(PKG),./test/testbed/...)
e2e-host:
	go test -exec 'sudo -E' -tags testbed -p 1 -count=1 -timeout 240m -v $(if $(RUN),-run '$(RUN)') $(TESTBED_PKGS)

# The provider contract against the hangar provider over a real hangar,
# whose endpoint, project, token and image TOWER_HANGAR_* name
# (test/hangar, docs/runbook/testbed.md). As any user, from anywhere that
# reaches the endpoint. RUN=regexp picks some.
e2e-hangar:
	go test -tags hangar -count=1 -timeout 60m -v $(if $(RUN),-run '$(RUN)') ./test/hangar/...

# The binaries docs/runbook/deploy.md installs, tower-guest static.
build-deploy:
	@mkdir -p bin
	go build -o bin/ ./cmd/tower-apiserver ./cmd/tower ./cmd/hostd
	CGO_ENABLED=0 go build -o bin/tower-guest ./cmd/tower-guest

# Regenerates into the working tree and fails if anything changed, so it holds
# for uncommitted work as well as in CI.
gen-check: deps
	@snap=$$(mktemp -d) && cp -r --parents $(GENERATED) $$snap/ && \
	$(MAKE) --no-print-directory gen >/dev/null && \
	if ! for d in $(GENERATED); do diff -r --exclude=node_modules $$snap/$$d $$d || exit 1; done; then \
		echo "gen-check: generated code is stale; run 'make gen' and commit the result"; \
		rm -rf $$snap; exit 1; \
	fi; rm -rf $$snap

check: lint breaking test e2e gen-check

# A local apiserver on 127.0.0.1:8080, its state and a key-encryption key
# of its own under .cache/dev, never committed. docs/runbook/dev-env.md says
# how to make the first admin token on its admin socket.
DEV := .cache/dev

dev: $(DEV)/secrets-kek
	go run ./cmd/tower-apiserver --dev --db $(DEV)/tower.db \
		--admin-socket $(DEV)/admin.sock --secrets-kek $(DEV)/secrets-kek

$(DEV)/secrets-kek:
	@mkdir -p $(DEV)
	@umask 077 && printf 'dev %s\n' "$$(head -c 32 /dev/urandom | base64)" > $@

tools:
	@go tool protoc-gen-go --version
	@go list -m -f '{{.Path}} {{.Version}}' connectrpc.com/connect
	@$(BUF) --version | sed 's/^/buf /'
	@$(TOOL) sqlc version | sed 's/^/sqlc /'
	@$(GOLANGCI_LINT) version --short | sed 's/^/golangci-lint /'
	@node --version | sed 's/^/node /'
	@pnpm --version | sed 's/^/pnpm /'
