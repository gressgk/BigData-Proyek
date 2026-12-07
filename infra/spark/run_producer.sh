#!/usr/bin/env bash
# Terminal 2: replay data/processed/replay_sales.csv into stream_inbox/.
# Examples:
#   bash infra/spark/run_producer.sh                      # demo, ~500 items
#   bash infra/spark/run_producer.sh --limit 0 --interval 0.5   # full replay
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

# shellcheck disable=SC1091
source infra/spark/setup_env.sh

python src/streaming/producer.py "$@"
