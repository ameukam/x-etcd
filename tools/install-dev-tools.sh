#!/usr/bin/env bash
set -euo pipefail

echo "Installing pinned Go dev/security tools..."
go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
go install golang.org/x/vuln/cmd/govulncheck@v1.10.0
golangci-lint --version
govulncheck -version
