#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
RESULTS_DIR=${RESULTS_DIR:-"$ROOT_DIR/results"}
RPS_STEPS=${RPS_STEPS:-"50 100 250 500 1000 2000"}
DURATION=${DURATION:-"5s"}
CONCURRENCY=${CONCURRENCY:-512}
CONNECTIONS=${CONNECTIONS:-4}
TARGET=${TARGET:-"127.0.0.1:50051"}
MAX_TOKENS=${MAX_TOKENS:-32}

command -v ghz >/dev/null || {
  echo "ghz is required: https://ghz.sh" >&2
  exit 1
}

mkdir -p "$RESULTS_DIR/raw"
CSV="$RESULTS_DIR/load_curve.csv"
printf 'offered_rps,total,accepted,shed,rejection_rate,p50_ms,p99_ms,p999_ms\n' >"$CSV"

for rps in $RPS_STEPS; do
  report="$RESULTS_DIR/raw/ghz-${rps}.json"
  echo "Running ${rps} offered RPS for ${DURATION}"
  ghz \
    --insecure \
    --proto "$ROOT_DIR/proto/completion.proto" \
    --call streamgate.v1.Completion.Generate \
    --data "{\"prompt\":\"load curve\",\"model\":\"mock\",\"maxTokens\":${MAX_TOKENS}}" \
    --rps "$rps" \
    --concurrency "$CONCURRENCY" \
    --connections "$CONNECTIONS" \
    --duration "$DURATION" \
    --duration-stop wait \
    --timeout 2s \
    --count-errors \
    --format json \
    --output "$report" \
    "$TARGET"

  python3 - "$report" "$rps" "$CSV" <<'PY'
import csv
import json
import math
import sys

report_path, offered_rps, csv_path = sys.argv[1:]
with open(report_path, encoding="utf-8") as handle:
    report = json.load(handle)

details = report.get("details", [])
accepted_latencies = sorted(
    item["latency"] / 1_000_000
    for item in details
    if item.get("status") == "OK" and not item.get("error")
)
status_counts = report.get("statusCodeDistribution", {})
total = sum(status_counts.values()) or len(details)
accepted = status_counts.get("OK", len(accepted_latencies))
shed = total - accepted

def percentile(values, quantile):
    if not values:
        return 0.0
    index = max(0, math.ceil(quantile * len(values)) - 1)
    return values[index]

row = {
    "offered_rps": int(offered_rps),
    "total": total,
    "accepted": accepted,
    "shed": shed,
    "rejection_rate": shed / total if total else 0.0,
    "p50_ms": percentile(accepted_latencies, 0.50),
    "p99_ms": percentile(accepted_latencies, 0.99),
    "p999_ms": percentile(accepted_latencies, 0.999),
}
with open(csv_path, "a", newline="", encoding="utf-8") as handle:
    writer = csv.DictWriter(handle, fieldnames=row.keys())
    writer.writerow(row)
PY
done

python3 "$ROOT_DIR/scripts/plot.py" "$CSV" "$RESULTS_DIR/load_curve.png"
echo "Wrote $CSV"
echo "Wrote $RESULTS_DIR/load_curve.png"
