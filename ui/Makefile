.PHONY: build install test fmt clean sync-proto

# Build Docker image
build:
	docker build -t continuo-ui:dev .

# Install dependencies
install:
	npm ci

# Run tests
test:
	npm test

# Format code
fmt:
	npm run fmt

# Clean build artifacts
clean:
	rm -rf dist/ dist-server/ node_modules/

# Sync ui/proto/run.proto with the canonical run proto.
# @grpc/proto-loader reads this file at startup; drift here silently drops
# fields on the wire (see tests/server/proto-wire.test.ts for the guard).
sync-proto:
	cp ../run-controller/proto/run/v1/run.proto proto/run.proto
	diff ../run-controller/proto/run/v1/run.proto proto/run.proto
