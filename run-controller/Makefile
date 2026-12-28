.PHONY: test test-unit test-integration test-ci build fmt vet lint clean

# Run all tests
test:
	go test -v ./... -timeout 5m

# Run unit tests only (exclude integration tests)
test-unit:
	go test -v -short ./...

# Run integration tests against the migrated run-controller database the
# POSTGRES_* settings name and the Redis that REDIS_ADDR and REDIS_PASSWORD name
# (`make test-go COMPONENT=run-controller` at the root starts both and sets
# them). With either missing the tests fail. -count=1 runs them every time: go's
# test cache does not see that a database changed.
#
# Some packages run code that deletes old rows of every tenant, so the first
# command stops the target, before any package runs, at a database that holds
# rows or that a running run-controller uses.
test-integration:
	REQUIRE_TEST_DEPS=1 go test -tags integration -count=1 -run '^TestCheckUnused_RefusesADatabaseThatHoldsRows$$' ./test -timeout 3m
	REQUIRE_TEST_DEPS=1 go test -v -tags integration -count=1 ./... -timeout 5m

# Run full test suite with coverage (used in CI)
test-ci:
	go test -v ./... -timeout 5m -coverprofile=/tmp/coverage.out -covermode=atomic -coverpkg=$(shell go list -f '{{if ne .Name "main"}}{{.ImportPath}}{{end}}' ./... | grep . | grep -v '/proto/' | grep -v '/config' | paste -sd,)
	@echo "=== Coverage: run-controller ==="
	@go tool cover -func=/tmp/coverage.out
	@echo "======================"

# Build the component (placeholder for future when main.go is added)
build:
	go build -o bin/run-controller .

# Format code
fmt:
	go fmt ./...

# Run go vet
vet:
	go vet ./...

# Run the repository's linter over this module, at the version
# tools/golangci-lint pins.
lint:
	bash ../scripts/lint-go.sh run-controller

# Clean build artifacts
clean:
	rm -rf bin/
