# Percentes Phase 0 harness. `make test` is the single gate: unit tests,
# the SPEC.md §8 AC suite, the kind smoke suite, the AC7 reproduce, the
# campaign e2e and the process-kill e2e.
# The pinned golangci-lint is built with go1.21.6 and cannot read export
# data from a newer toolchain, so the go commands here select that one
# unless GOTOOLCHAIN is already set.
export GOTOOLCHAIN ?= go1.21.6
SHELL   := /bin/bash
GO      ?= go
KIND    ?= $(shell command -v kind 2>/dev/null || echo $(HOME)/go/bin/kind)
CLUSTER ?= percentes
IMAGE   ?= percentes/mockserver:dev

.PHONY: all build bins percentes-pilot percentes-release percentes-release-linux test test-unit test-unit-rest test-unit-release test-ac test-ac-rest test-ac2c docker-build kind-up kind-down kind-smoke reproduce campaign-e2e process-kill-e2e clean hooks

all: build

# Point git at the repo's hooks: gofmt/build/lint on commit, subject-line
# rules on commit-msg, race unit tests on push. One command per clone.
hooks:
	git config core.hooksPath hooks
	@echo "hooks installed (core.hooksPath=hooks)"

build:
	$(GO) build ./...

# Build the CLIs as static CGO_ENABLED=0 binaries to fresh output paths:
# rebuilding over a running binary wedged dyld on the development Mac
# (recorded 2026-06-10).
bins:
	CGO_ENABLED=0 $(GO) build -o bin/percentes ./cmd/percentes
	CGO_ENABLED=0 $(GO) build -o bin/percentes-campaign ./cmd/percentes-campaign
	CGO_ENABLED=0 $(GO) build -o bin/mockserver ./cmd/mockserver
	CGO_ENABLED=0 $(GO) build -o bin/percentes-calibrate ./cmd/percentes-calibrate

# The pilot command's client-validity gate reads host CPU, which needs
# cgo on darwin; Linux reads /proc without it. -w drops the DWARF tables:
# with them, a darwin cgo build linked by Xcode ld-1167.5 failed its code
# signature check and was killed at launch (recorded 2026-10-07).
PILOT_BIN ?= bin/percentes-pilot
PILOT_CGO := $(if $(filter Darwin,$(shell uname -s)),1,0)

percentes-pilot:
	CGO_ENABLED=$(PILOT_CGO) $(GO) build -ldflags=-w -o $(PILOT_BIN) ./cmd/percentes-pilot

# The release runner builds as the pilot command does for this host, and
# statically for the Linux client host, where /proc gives host CPU.
RELEASE_BIN        ?= bin/percentes-release
RELEASE_LINUX_ARCH ?= amd64
RELEASE_LINUX_BIN  ?= bin/percentes-release-linux-$(RELEASE_LINUX_ARCH)

percentes-release:
	CGO_ENABLED=$(PILOT_CGO) $(GO) build -ldflags=-w -o $(RELEASE_BIN) ./cmd/percentes-release

percentes-release-linux:
	GOOS=linux GOARCH=$(RELEASE_LINUX_ARCH) CGO_ENABLED=0 $(GO) build -o $(RELEASE_LINUX_BIN) ./cmd/percentes-release

test-unit:
	$(GO) test -race -short ./... -count=1 -timeout 45m

# test-unit in two parts: cmd/percentes-release, the slowest package,
# and every other package.
test-unit-release:
	$(GO) test -race -short ./cmd/percentes-release/ -count=1 -timeout 45m

test-unit-rest:
	pkgs=$$($(GO) list ./... | grep -v '/cmd/percentes-release$$') && \
	$(GO) test -race -short $$pkgs -count=1 -timeout 30m

# The AC suite runs real load with timing-precise gates, so it runs
# without the race detector (which distorts scheduling). The full
# pipeline's concurrency still runs under -race in the unit suite via
# internal/run's in-process end-to-end test. Each target lists the
# skipped tests with their reasons and fails on any skip unless
# PERCENTES_AC_ALLOW_SKIPS=1.
# The test-ac-rest and test-ac2c timeouts let a hung run of either, next
# to a normal run of the other, fail its own step within the continuous
# integration (CI) ac job's 55-minute limit.
test-ac:      AC_SELECT :=
test-ac-rest: AC_SELECT := -skip '^TestAC2cZeroUndispatched$$'
test-ac2c:    AC_SELECT := -run '^TestAC2cZeroUndispatched$$'
test-ac:      AC_TIMEOUT := 45m
test-ac-rest: AC_TIMEOUT := 30m
test-ac2c:    AC_TIMEOUT := 20m

test-ac test-ac-rest test-ac2c:
	@log=$$(mktemp -t percentes-ac.XXXXXX); \
	$(GO) test -v ./internal/ac/ $(AC_SELECT) -count=1 -timeout $(AC_TIMEOUT) 2>&1 | tee "$$log"; status=$${PIPESTATUS[0]}; \
	awk '/^=== (RUN|CONT|NAME) / { cur = $$3 }; /^ +[^ ]+\.go:[0-9]+: / { w = $$0; sub(/^ *[^ ]+: /, "", w); why[cur] = w }; /^ *--- SKIP: / { print "$@: skipped " $$3 ": " why[$$3] }' "$$log"; \
	if [ $$status -ne 0 ]; then rm -f "$$log"; exit $$status; fi; \
	if [ "$${PERCENTES_AC_ALLOW_SKIPS:-0}" != 1 ] && grep -q -- '--- SKIP' "$$log"; then \
		echo "$@: acceptance criteria skipped; PERCENTES_AC_ALLOW_SKIPS=1 accepts skips" >&2; rm -f "$$log"; exit 1; fi; \
	rm -f "$$log"

# The full gate: unit tests, the SPEC.md §8 AC suite, the in-cluster
# smoke suite, the AC7 one-command reproduce and the campaign e2e against
# kind, then the process-kill e2e against local Docker.
test: test-unit test-ac kind-smoke reproduce campaign-e2e process-kill-e2e

# AC7: one-command reproduce from a clean checkout against kind.
reproduce:
	KIND=$(KIND) CLUSTER=$(CLUSTER) IMAGE=$(IMAGE) deploy/kind/reproduce.sh

# The §5 repetition pipeline end to end: an N=2 percentes-campaign against the
# live 2-replica deployment, per-run §10 gates, §7 aggregation.
campaign-e2e:
	KIND=$(KIND) CLUSTER=$(CLUSTER) IMAGE=$(IMAGE) deploy/kind/campaign-e2e.sh

# The process-kill variant end to end: an N=2 percentes-campaign that kills
# the mock container's init process from the host and reads its restart.
process-kill-e2e: docker-build
	IMAGE=$(IMAGE) deploy/process-kill-e2e.sh

docker-build:
	docker build -t $(IMAGE) .

kind-up:
	@$(KIND) get clusters 2>/dev/null | grep -qx '$(CLUSTER)' || \
		$(KIND) create cluster --name $(CLUSTER) --config deploy/kind/kind-config.yaml --wait 120s

kind-down:
	$(KIND) delete cluster --name $(CLUSTER)

kind-smoke: docker-build kind-up
	KIND=$(KIND) CLUSTER=$(CLUSTER) IMAGE=$(IMAGE) deploy/kind/smoke.sh

clean:
	rm -rf bin/
