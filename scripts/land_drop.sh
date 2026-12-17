#!/usr/bin/env bash
# Deliver one drop to the landing volume: data files into one folder per object, manifests into one folder per drop.
#   scripts/land_drop.sh 3
set -euo pipefail
n=$(printf "%02d" "$1")
src="$(cd "$(dirname "$0")/.." && pwd)/drops/drop_$n"
vol="dbfs:/Volumes/erp/landing"
[ -d "$src" ] || { echo "no $src: run generator/make_drops.py first" >&2; exit 1; }
for dir in "$src"/*/; do
  obj=$(basename "$dir")
  databricks fs mkdir "$vol/files/$obj"
  for f in "$dir"*; do databricks fs cp --overwrite "$f" "$vol/files/$obj/$(basename "$f")" >/dev/null; done
done
databricks fs mkdir "$vol/manifests/drop_$n"
for f in "$src"/manifest_*.json; do databricks fs cp --overwrite "$f" "$vol/manifests/drop_$n/$(basename "$f")" >/dev/null; done
echo "landed drop_$n: $(ls "$src"/*/* | wc -l | tr -d ' ') files, $(ls "$src"/manifest_*.json | wc -l | tr -d ' ') manifests"
