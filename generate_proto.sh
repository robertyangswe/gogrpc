#!/usr/bin/env bash
# Compiles the .proto file into Go stubs.
# Run this once before running the server or client.
#
# Prerequisites (run once):
#   brew install protobuf
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
#   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
#   export PATH="$PATH:$(go env GOPATH)/bin"

set -euo pipefail

mkdir -p generated/bookstore

protoc \
  --proto_path=protos \
  --go_out=. \
  --go_opt=module=gogrpc \
  --go-grpc_out=. \
  --go-grpc_opt=module=gogrpc \
  protos/bookstore.proto

echo "Proto files generated successfully in generated/bookstore/"
