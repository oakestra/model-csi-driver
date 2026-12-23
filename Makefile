PACKAGES ?= $(shell go list ./... | grep -v /vendor/)
GOARCH ?= $(shell go env GOARCH)
GOPROXY ?= https://goproxy.io

ifdef GOPROXY
PROXY := GOPROXY=${GOPROXY}
endif

# Used to populate variables in version package.
BUILD_TIMESTAMP=$(shell date '+%Y-%m-%dT%H:%M:%S')
VERSION=$(shell git describe --match 'v[0-9]*' --dirty='.m' --always --tags)
REVISION=$(shell git rev-parse HEAD)$(shell if ! git diff --no-ext-diff --quiet --exit-code; then echo .m; fi)

RELEASE_INFO = -X main.revision=${REVISION} -X main.gitVersion=${VERSION} -X main.buildTime=${BUILD_TIMESTAMP}

.PHONY: release test test-coverage test-coverage-ci lint-chart

release:
	@CGO_ENABLED=0 ${PROXY} GOOS=linux GOARCH=${GOARCH} go vet -tags disable_libgit2 $(PACKAGES)
	@CGO_ENABLED=0 ${PROXY} GOOS=linux GOARCH=${GOARCH} go build -tags disable_libgit2 -ldflags '${RELEASE_INFO} -w -extldflags "-static"' -o ./ ./cmd/model-csi-driver
	@CGO_ENABLED=0 ${PROXY} GOOS=linux GOARCH=${GOARCH} go build -tags disable_libgit2 -ldflags '${RELEASE_INFO} -w -extldflags "-static"' -o ./ ./cmd/model-csi-cli

test:
	@echo "Running tests for all packages except pkg/server (requires sudo)..."
	@go list ./... | grep -v -E github.com/modelpack/model-csi-driver/pkg/server | xargs go test -tags disable_libgit2 -gcflags=all=-l -race -v -timeout 10m
	@echo "Running tests for pkg/server (with sudo)..."
	@go test -tags disable_libgit2 -gcflags=all=-l -race -c -o ./server.test github.com/modelpack/model-csi-driver/pkg/server
	@sudo CONFIG_PATH=./test/testdata/config.test.yaml ./server.test -test.v -test.timeout 10m
	@rm -f ./server.test
	@echo "All tests completed successfully!"

test-coverage:
	@echo "mode: atomic" > coverage.out
	@echo "Running tests with coverage for non-server packages..."
	@for pkg in $$(go list ./... | grep -v -E github.com/modelpack/model-csi-driver/pkg/server); do \
		go test -tags disable_libgit2 -gcflags=all=-l -race -coverprofile=coverage.tmp -covermode=atomic -timeout 10m $$pkg || exit 1; \
		if [ -f coverage.tmp ]; then \
			tail -n +2 coverage.tmp >> coverage.out; \
			rm coverage.tmp; \
		fi; \
	done
	@echo "Running tests with coverage for pkg/server..."
	@go test -tags disable_libgit2 -gcflags=all=-l -race -covermode=atomic -c -o ./server.test github.com/modelpack/model-csi-driver/pkg/server
	@sudo CONFIG_PATH=./test/testdata/config.test.yaml ./server.test -test.coverprofile=coverage.server.out -test.timeout 10m || exit 1
	@if [ -f coverage.server.out ]; then \
		tail -n +2 coverage.server.out >> coverage.out; \
		rm coverage.server.out; \
	fi
	@rm -f ./server.test
	@echo "Coverage report generated: coverage.out"

# Works on a copy because helm rejects the VERSION placeholder in Chart.yaml.
lint-chart:
	@set -e; tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	cp -R charts/model-csi-driver "$$tmp/chart"; \
	sed 's/"VERSION"/"0.0.0"/' charts/model-csi-driver/Chart.yaml > "$$tmp/chart/Chart.yaml"; \
	helm lint --strict "$$tmp/chart"; \
	helm lint --strict "$$tmp/chart" -f test/testdata/values.test.yaml; \
	helm template test "$$tmp/chart" > /dev/null; \
	helm template test "$$tmp/chart" -f test/testdata/values.test.yaml > /dev/null

# CI-friendly coverage: no sudo required, excludes pkg/server, uses -coverpkg for
# cross-package coverage so every package's contribution is reflected in the report.
test-coverage-ci:
	@echo "Running CI coverage (excluding pkg/server)..."
	$(eval PKGS := $(shell go list -tags disable_libgit2 ./pkg/... | grep -v pkg/server))
	$(eval COVERPKG := $(shell go list -tags disable_libgit2 ./pkg/... | grep -v pkg/server | tr '\n' ',' | sed 's/,$$//'))  
	@go test -tags disable_libgit2 -gcflags=all=-l -race \
		-coverprofile=coverage.raw.out \
		-coverpkg=$(COVERPKG) \
		-covermode=atomic \
		-timeout 10m \
		$(PKGS)
	@awk 'NR == 1 { print; next } { key = $$1 " " $$2; count[key] += $$3; if (!(key in seen)) { seen[key] = 1; order[++n] = key } } END { for (i = 1; i <= n; i++) print order[i], count[order[i]] }' coverage.raw.out > coverage.out
	@rm -f coverage.raw.out
	@echo "Coverage report generated: coverage.out"
