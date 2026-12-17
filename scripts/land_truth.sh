#!/usr/bin/env bash
# Upload the generator's answer key (truth/) to the truth volume, for the Silver comparison.
set -euo pipefail
src="$(cd "$(dirname "$0")/.." && pwd)/truth"
for f in "$src"/*; do databricks fs cp --overwrite "$f" "dbfs:/Volumes/erp/landing/truth/$(basename "$f")" >/dev/null; done
echo "uploaded $(ls "$src" | wc -l | tr -d ' ') truth files"
