#!/bin/bash

set -e

JAR_FILE="/workspace/src/batch/target/retailpulse-batch.jar"

PARTITION_REPORT="/workspace/outputs/quality/partition_report.json"

BATCH_METRICS="/workspace/outputs/batch/historical_metrics.json"

VALIDATION_REPORT="/workspace/outputs/batch/validation_report.json"

echo "================================"
echo "RetailPulse - Batch Validation"
echo "================================"

# Check required files
for FILE in "$JAR_FILE" "$PARTITION_REPORT" "$BATCH_METRICS"; do

    if [ ! -f "$FILE" ]; then
        echo "Error: File not found."
        echo "$FILE"
        exit 1
    fi

done

# Run validation
java -cp "$JAR_FILE" retailpulse.utils.MetricsValidator \
    "$PARTITION_REPORT" \
    "$BATCH_METRICS" \
    "$VALIDATION_REPORT"

echo "================================"
echo "Validation completed!"
echo "================================"