#!/usr/bin/env bash
set -euo pipefail
umask 077
private="$(mktemp -d)"
trap 'rm -rf "$private"' EXIT
export TAKLER_MONITOR_TRACES="$private/sequences.jsonl"
(
    cd "${TAKLER_REPO:-../takler}"
    uv run --locked --all-groups python -B -m tests.unit.client.test_monitor_view "$TAKLER_MONITOR_TRACES"
)
go test -v -count=1 -run '^TestMonitorPythonTraces$' ./common
