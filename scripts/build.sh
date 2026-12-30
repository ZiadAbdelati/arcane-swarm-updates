#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TARGETS="${TARGETS:-linux-amd64,linux-arm64}"
OUTPUT="${OUTPUT:-swarm-updates.zip}"

if command -v go >/dev/null 2>&1; then
  cd "$ROOT_DIR"
  go mod tidy
  go test -v ./...
  go run ./cmd/pack -targets "$TARGETS" -o "$OUTPUT"
else
  docker run --rm \
    -v "$ROOT_DIR:/src" \
    -w /src \
    -e GOCACHE=/tmp/go-build \
    -e GOMODCACHE=/tmp/go-mod \
    golang:1.27-alpine \
    sh -c "go mod tidy && go test -v ./... && go run ./cmd/pack -targets '$TARGETS' -o '$OUTPUT'"
fi
