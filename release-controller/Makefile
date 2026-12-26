.PHONY: test test-unit test-integration test-ci build fmt vet lint clean

# Run all tests
test:
	go test -v ./... -timeout 5m

# Run unit tests only (exclude integration tests)
test-unit:
	go test -v -short ./...

# Run integration tests against the externally migrated release-controller
# database RELEASE_TEST_PG_DSN names (`make test-go COMPONENT=release-controller`
# at the root starts it and sets the name). -p 1 runs one package at a time,
# because two packages empty the same tables. -count=1 runs them every time: go's
# test cache does not see that a database changed.
test-integration:
	REQUIRE_TEST_DEPS=1 go test -v -tags integration -count=1 -p 1 ./... -timeout 5m

# Run full test suite with coverage (used in CI)
test-ci:
	go test -v ./... -timeout 5m -coverprofile=/tmp/coverage.out -covermode=atomic -coverpkg=$(shell go list -f '{{if ne .Name "main"}}{{.ImportPath}}{{end}}' ./... | grep . | grep -v '/proto/' | grep -v '/config' | paste -sd,)
	@echo "=== Coverage: release-controller ==="
	@go tool cover -func=/tmp/coverage.out
	@echo "======================"

# Build the component
build:
	go build -o bin/release-controller .

# Format code
fmt:
	go fmt ./...

# Run go vet
vet:
	go vet ./...

# Run the repository's linter over this module, at the version
# tools/golangci-lint pins.
lint:
	bash ../scripts/lint-go.sh release-controller

# Clean build artifacts
clean:
	rm -rf bin/
