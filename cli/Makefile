.PHONY: build test test-unit test-integration install fmt vet clean

# cli is deliberately outside the parent go.work so component Docker builds
# don't need to COPY cli/ into their contexts. GOWORK=off keeps these
# targets working from inside cli/ regardless of the parent workspace.
export GOWORK=off

# Build the static binary.
build:
	CGO_ENABLED=0 go build -o bin/continuo ./cmd/continuo

# All tests except integration (matches sibling-component convention).
test: test-unit

test-unit:
	go test -v -short ./...

test-integration:
	go test -v -tags=integration ./... -timeout 2m

# Install to $GOBIN (falls back to ~/go/bin) so humans can run `continuo`.
install:
	go install ./cmd/continuo

fmt:
	go fmt ./...

vet:
	go vet ./...

clean:
	rm -rf bin/

# Regenerate gRPC stubs from the vendored public .proto contracts under proto/.
# Never generates from a component's source tree — the CLI is a pure client.
# Prerequisites on PATH:
#   - protoc, installed WITH its bundled well-known-type includes
#     (Homebrew, apt protobuf-compiler, or an official release zip that
#     includes the include/ dir) so google/protobuf/timestamp.proto resolves.
#   - protoc-gen-go and protoc-gen-go-grpc.
# The committed stubs were generated with protoc-gen-go / protoc-gen-go-grpc
# current as of this commit; a newer plugin pair may produce header churn.
.PHONY: proto
proto:
	protoc \
	  --go_out=. --go_opt=paths=source_relative \
	  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
	  proto/run/v1/run.proto \
	  proto/catalog/v1/catalog.proto \
	  proto/deadletter/v1/deadletter.proto \
	  proto/release/v1/release.proto \
	  proto/execution/v1/execution.proto \
	  proto/remediation/v1/remediation.proto
