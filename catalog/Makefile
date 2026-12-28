.PHONY: test test-unit test-integration test-ci build fmt vet lint clean

# Run all tests
test:
	go test -v ./... -timeout 5m

# Run unit tests only (exclude integration tests)
test-unit:
	go test -v -short ./...

# Run integration tests against the Neo4j of docker-compose.yml that the NEO4J_*
# settings name (`make test-go COMPONENT=catalog` at the root starts it and sets
# them). Only the tests that use ownNeo4j (adapters/neo4j) start a Neo4j of their
# own, with testcontainers, so they need Docker; on macOS with colima set
# TESTCONTAINERS_RYUK_DISABLED=true, as make test-go does itself. With either
# missing the tests fail. Name a Neo4j whose graph nobody needs: some tests run
# code that deletes old markers and old contract history of every tenant. -p 1
# runs one package at a time, because the packages share the compose Neo4j.
# -count=1 runs them every time: go's test cache does not see that a database
# changed.
test-integration:
	REQUIRE_TEST_DEPS=1 go test -v -tags integration -count=1 -p 1 ./... -timeout 5m

# Run full test suite with coverage (used in CI)
#
# -p 1 serializes packages: integration tests across packages share the Neo4j
# singletons (:TopologyRoot {id:'singleton'}, :Meta {key:'current_release'}),
# so packages running at the same time would overwrite each other's fixtures.
test-ci:
	go test -v -p 1 ./... -timeout 5m -coverprofile=/tmp/coverage.out -covermode=atomic -coverpkg=$(shell go list -f '{{if ne .Name "main"}}{{.ImportPath}}{{end}}' ./... | grep . | grep -v '/proto/' | grep -v '/config' | paste -sd,)
	@echo "=== Coverage: catalog ==="
	@go tool cover -func=/tmp/coverage.out
	@echo "======================"

build:
	go build -o bin/catalog .

fmt:
	go fmt ./...

vet:
	go vet ./...

# Run the repository's linter over this module, at the version
# tools/golangci-lint pins.
lint:
	bash ../scripts/lint-go.sh catalog

clean:
	rm -rf bin/
