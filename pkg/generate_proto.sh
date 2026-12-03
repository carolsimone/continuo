#!/bin/bash
# Generates the Go code of the worker protocol, the contract between
# execution-controller and the worker, beside its .proto file.
set -e
cd "$(dirname "$0")"
protoc \
  --go_out=. \
  --go_opt=paths=source_relative \
  --go-grpc_out=. \
  --go-grpc_opt=paths=source_relative \
  proto/worker/v1/worker.proto
