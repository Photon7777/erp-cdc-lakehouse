#!/usr/bin/env bash
# Deliver drops one at a time and run the Job after each, as a daily schedule would. Stops at the first failed run.
#   scripts/replay.sh          # drops 00 to 10
#   scripts/replay.sh 4 6      # drops 04 to 06
set -euo pipefail
cd "$(dirname "$0")/.."
for n in $(seq "${1:-0}" "${2:-10}"); do
  scripts/land_drop.sh "$n"
  databricks bundle run erp_pipeline --params "drop=$n"
done
