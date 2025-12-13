#!/usr/bin/env bash
set -e

until python - <<'PY'
import os, sys, requests
url = os.getenv("PREFECT_API_URL")
if not url:
    sys.exit(1)
r = requests.get(url.replace("/api", "") + "/api/health", timeout=5)
sys.exit(0 if r.status_code == 200 else 1)
PY
do
  sleep 1
done

prefect work-pool create "${PREFECT_POOL:-local-process}" --type process >/dev/null 2>&1 || true

python deploy.py

prefect worker start --pool "${PREFECT_POOL:-local-process}"
