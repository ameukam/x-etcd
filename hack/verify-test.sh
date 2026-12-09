#!/usr/bin/env bash
set -euo pipefail

echo "=== Unit & integration tests (-race -shuffle=on) ==="
go test -race -shuffle=on -count=1 ./...

echo "=== MVCC differential & ApplyBatch stress (-race -count=5) ==="
go test -race -count=5 -run 'TestMVCCDifferential|TestCompactPlanEqualsCompact|TestMVCCApplyBatchDecoupled' ./mvcc
