#!/usr/bin/env bash
# RDD static validation: historical_sales.csv -> category aggregates,
# compared with the ETL partition report and Hadoop historical_metrics.json.
# Extra args are passed through, e.g. --hadoop-metrics <path> --require-hadoop
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

# shellcheck disable=SC1091
source infra/spark/setup_env.sh

python src/rdd/rdd_validation.py "$@"
