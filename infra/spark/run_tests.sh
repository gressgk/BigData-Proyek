#!/usr/bin/env bash
# Member 3 tests: producer, validation, aggregation, dedup, checkpoint restart,
# RDD vs Hadoop comparison.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

# shellcheck disable=SC1091
source infra/spark/setup_env.sh

python -m pytest -v -p no:cacheprovider tests/test_streaming.py "$@"
