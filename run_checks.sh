#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

echo "== python =="
python3 --version

echo "== compile =="
python3 -m compileall -q virtio_ring_reset_validator tests validate.py run_acceptance.py

echo "== unit tests =="
python3 -m unittest discover -s tests -p 'test_*.py' -v

echo "== acceptance campaign =="
python3 validate.py acceptance \
  --seeds 7,42,101,20261210 \
  --io-count 4096 \
  --output artifacts/virtio-ring-acceptance.json \
  --strict

echo "== deterministic demo =="
python3 validate.py demo \
  --seed 7 \
  --io-count 1024 \
  --output artifacts/virtio-demo-report.json

echo "== legacy negative control artifact =="
python3 validate.py legacy --seed 7 --output artifacts/virtio-legacy-incident.json \
  > artifacts/legacy-output.txt

python3 - <<'PY'
import json
from pathlib import Path

acceptance = json.loads(Path("artifacts/virtio-ring-acceptance.json").read_text(encoding="utf-8"))
assert acceptance["overallPassed"] is True, acceptance.get("failedGates")
assert acceptance["gateSummary"]["failed"] == 0
assert acceptance["globalMetrics"]["deterministicReplay"]["pass"] is True
demo = json.loads(Path("artifacts/virtio-demo-report.json").read_text(encoding="utf-8"))
assert demo["overallPassed"] is True
legacy = json.loads(Path("artifacts/virtio-legacy-incident.json").read_text(encoding="utf-8"))
assert legacy["passedNegativeControl"] is True
print(
    f"acceptance {acceptance['gateSummary']['passed']}/{acceptance['gateSummary']['total']} gates passed; "
    f"fingerprint={acceptance['globalMetrics']['deterministicReplay']['fingerprint']}"
)
PY

echo "== checks complete =="
