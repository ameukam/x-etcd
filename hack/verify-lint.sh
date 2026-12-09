#!/usr/bin/env bash
set -euo pipefail

echo "=== go mod tidy check ==="
go mod tidy
git diff --exit-code go.mod go.sum

echo "=== go vet ==="
go vet ./...

echo "=== golangci-lint (33 linters, uncapped) ==="
golangci-lint run --max-same-issues=0 --max-issues-per-linter=0 ./...
