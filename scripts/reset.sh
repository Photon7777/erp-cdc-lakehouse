#!/usr/bin/env bash
# Wipe everything the pipeline built, so a replay starts from nothing, then redeploy.
# Removes: the bundle's Job and pipeline (and the pipeline's tables), every table in bronze/silver/gold/ops, and the
# delivered files, manifests and Auto Loader state. Keeps: the catalog, the answer key volume, the drops on disk.
set -euo pipefail
cd "$(dirname "$0")/.."
WH=$(databricks warehouses list -o json | python3 -c "import json,sys;print([w['id'] for w in json.load(sys.stdin) if w['name']=='Serverless Starter Warehouse'][0])")
sql() {
  databricks api post /api/2.0/sql/statements --json "$(python3 -c 'import json,sys;print(json.dumps({"warehouse_id":sys.argv[1],"statement":sys.argv[2],"wait_timeout":"50s"}))' "$WH" "$1")" \
    | python3 -c "import json,sys;s=json.load(sys.stdin)['status'];print(s['state'], s.get('error',{}).get('message',''))"
}
databricks bundle destroy --auto-approve
for s in bronze silver gold ops; do echo "drop erp.$s: $(sql "DROP SCHEMA IF EXISTS erp.$s CASCADE")"; done
for v in files manifests checkpoints; do
  for p in $(databricks fs ls "dbfs:/Volumes/erp/landing/$v"); do databricks fs rm -r "dbfs:/Volumes/erp/landing/$v/$p"; done
done
grep -v '^--' databricks/sql/setup_catalog.sql | grep . | while read -r s; do sql "${s%;}" >/dev/null; done
scripts/land_truth.sh
databricks bundle deploy
echo "reset done"
