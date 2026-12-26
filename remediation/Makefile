.PHONY: test test-unit test-integration test-ci build fmt vet lint clean

# Run all tests
test:
	go test -v ./... -timeout 5m

# Run unit tests only (exclude integration tests)
test-unit:
	go test -v -short ./...

# Run integration tests against the externally migrated remediation database the
# POSTGRES_* settings name (`make test-go COMPONENT=remediation` at the root
# starts it and sets them).
test-integration:
	REQUIRE_TEST_DEPS=1 go test -v -tags integration ./... -timeout 5m

# Run full test suite with coverage (used in CI)
test-ci:
	go test -v ./... -timeout 5m -coverprofile=/tmp/coverage.out -covermode=atomic -coverpkg=$(shell go list -f '{{if ne .Name "main"}}{{.ImportPath}}{{end}}' ./... | grep . | grep -v '/proto/' | grep -v '/config' | paste -sd,)
	@echo "=== Coverage: remediation ==="
	@go tool cover -func=/tmp/coverage.out
	@echo "======================"

# Build the component
build:
	go build -o bin/remediation .

# Format code
fmt:
	go fmt ./...

# Run go vet
vet:
	go vet ./...

# Run the repository's linter over this module, at the version
# tools/golangci-lint pins.
lint:
	bash ../scripts/lint-go.sh remediation

# Clean build artifacts
clean:
	rm -rf bin/
