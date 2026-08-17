#!/usr/bin/env bash
set -euo pipefail

log_file="$(mktemp)"
trap 'rm -f "$log_file"' EXIT

/opt/flink/bin/sql-client.sh -f /opt/flink/sql/observability.sql 2>&1 | tee "$log_file"

if grep -q '\[ERROR\]' "$log_file"; then
  echo "Flink SQL submission contained an error" >&2
  exit 1
fi
