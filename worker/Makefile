.PHONY: test test-unit test-integration test-ci build fmt vet lint clean

# Run all tests
test:
	go test -v ./... -timeout 5m

# Run unit tests only (exclude integration tests)
test-unit:
	go test -v -short ./...

# Run integration tests against a real Kubernetes API server, which they start
# themselves with testcontainers, so they need Docker, and helm, which renders
# the chart's admission policy. With either missing the tests fail. On macOS with
# colima set TESTCONTAINERS_RYUK_DISABLED=true, as `make test-go
# COMPONENT=worker` at the root does itself. -count=1 runs them every time: go's
# test cache does not see that Docker stopped.
test-integration:
	REQUIRE_TEST_DEPS=1 go test -v -tags integration -count=1 ./... -timeout 5m

# Run full test suite with coverage (used in CI)
test-ci:
	go test -v ./... -timeout 5m -coverprofile=/tmp/coverage.out -covermode=atomic -coverpkg=$(shell go list -f '{{if ne .Name "main"}}{{.ImportPath}}{{end}}' ./... | grep . | grep -v '/proto/' | grep -v '/config' | paste -sd,)
	@echo "=== Coverage: worker ==="
	@go tool cover -func=/tmp/coverage.out
	@echo "======================"

# Build the component
build:
	go build -o bin/worker .

# Format code
fmt:
	go fmt ./...

# Run go vet
vet:
	go vet ./...

# Run the repository's linter over this module, at the version
# tools/golangci-lint pins.
lint:
	bash ../scripts/lint-go.sh worker

# Clean build artifacts
clean:
	rm -rf bin/
