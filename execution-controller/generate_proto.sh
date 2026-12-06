#!/bin/bash
# Generates the Go code of execution-controller's internal port
# (proto/execution/v1/execution.proto) into api/execution/v1. The ui reads a
# copy of the same file (ui/proto/execution/v1/execution.proto), which
# `make guards` holds to this one.
set -e
cd "$(dirname "$0")"
mkdir -p api/execution/v1
protoc \
  --go_out=. \
  --go_opt=paths=source_relative \
  --go-grpc_out=. \
  --go-grpc_opt=paths=source_relative \
  proto/execution/v1/execution.proto
mv proto/execution/v1/*.pb.go api/execution/v1/
