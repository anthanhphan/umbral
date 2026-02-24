#!/usr/bin/env bash
# Regenerate Go code from proto definitions.
# Usage: ./api/proto/generate.sh
set -euo pipefail

PROTO_DIR="api/proto"
GEN_DIR="api/gen"

# Clean old generated files
rm -f "${GEN_DIR}/umbral/v1/"*.go

# Generate Go + gRPC from all proto files
protoc \
  --proto_path="${PROTO_DIR}" \
  --go_out="${GEN_DIR}" --go_opt=paths=source_relative \
  --go-grpc_out="${GEN_DIR}" --go-grpc_opt=paths=source_relative \
  "${PROTO_DIR}"/umbral/v1/*.proto

echo "Generated $(ls -1 ${GEN_DIR}/umbral/v1/*.go | wc -l | tr -d ' ') Go files"
