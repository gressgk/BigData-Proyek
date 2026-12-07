#!/usr/bin/env bash
# Terminal 1: start Spark Structured Streaming.
# Default paths: stream_inbox/ -> checkpoints/streaming/ -> outputs/streaming/
# (outputs/streaming/ is the path the Member 4 dashboard reads).
# Use --reset to start a fresh replay: deletes the default inbox, checkpoint
# and the default-run outputs only (other folders under outputs/streaming/,
# e.g. saved evidence runs, are kept).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

if [ "${1:-}" = "--reset" ]; then
    shift
    echo "Reset: stream_inbox/, checkpoints/streaming/, default outputs/streaming/ files"
    rm -rf stream_inbox checkpoints/streaming \
        outputs/streaming/accepted_events \
        outputs/streaming/rejected_events \
        outputs/streaming/live_metrics.json \
        outputs/streaming/trending_categories.json \
        outputs/streaming/window_metrics.json
fi

# shellcheck disable=SC1091
source infra/spark/setup_env.sh

python src/streaming/stream_processor.py "$@"
