.PHONY: build run test test-unit test-integration test-ci fmt vet lint clean deps

# Build the component
build:
	go build -o bin/execution-controller .

# Run the component locally
run:
	go run .

# Run all tests against an externally migrated, empty execution-controller test database.
# See test/README.md for POSTGRES_* configuration and isolation requirements.
test:
	@echo "Running all tests..."
	@echo "NOTE: Database tests require an empty, externally migrated execution-controller database"
	go test -v ./... -timeout 5m

# Run the contract tests of the shared fakes in test/fakes (no Docker required)
test-unit:
	@echo "Running the shared fakes' contract tests (no Docker required)..."
	go test -v ./test/fakes/ -timeout 2m

# Run integration tests against the externally migrated execution-controller
# database the POSTGRES_* settings name, the Redis that REDIS_ADDR and
# REDIS_PASSWORD name and the MinIO at MINIO_TEST_ENDPOINT (`make test-go
# COMPONENT=execution-controller` at the root starts them and sets them).
# -count=1 runs them every time: go's test cache does not see that a database
# changed.
test-integration:
	@echo "Running integration tests..."
	REQUIRE_TEST_DEPS=1 go test -tags integration -count=1 -v ./... -timeout 5m

# Format code
fmt:
	go fmt ./...

# Run go vet
vet:
	go vet ./...

# Run the repository's linter over this module, at the version
# tools/golangci-lint pins.
lint:
	bash ../scripts/lint-go.sh execution-controller

# Clean build artifacts
clean:
	rm -rf bin/

# Download dependencies
deps:
	go mod download
	go mod tidy

# Run full test suite with coverage (used in CI)
test-ci:
	go test -v ./... -timeout 5m -coverprofile=/tmp/coverage.out -covermode=atomic -coverpkg=$(shell go list -f '{{if ne .Name "main"}}{{.ImportPath}}{{end}}' ./... | grep . | grep -v '/config' | grep -v '/test/fakes' | paste -sd,)
	@echo "=== Coverage: execution-controller ==="
	@go tool cover -func=/tmp/coverage.out
	@echo "====================================="

# Run tests with race detector
test-race:
	@echo "Running tests with race detector..."
	go test -v -race ./test/... -timeout 5m
