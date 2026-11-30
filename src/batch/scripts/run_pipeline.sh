#!/bin/bash

set -e

SCRIPT_DIR="/workspace/src/batch/scripts"

echo "================================"
echo "RetailPulse - Batch Pipeline"
echo "================================"

echo "[1/4] Loading historical dataset..."
bash "$SCRIPT_DIR/load_hdfs.sh"

echo "[2/4] Running MapReduce..."
bash "$SCRIPT_DIR/run_batch.sh"

echo "[3/4] Exporting batch metrics..."
bash "$SCRIPT_DIR/export_results.sh"

echo "[4/4] Validating results..."
bash "$SCRIPT_DIR/validate_results.sh"

echo "================================"
echo "Batch pipeline completed!"
echo "================================"