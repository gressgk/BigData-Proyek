#!/bin/bash

set -e

JAR_FILE="/workspace/src/batch/target/retailpulse-batch.jar"

SALES_OUTPUT="/retailpulse/output/sales/part-r-00000"
ORDER_OUTPUT="/retailpulse/output/orders/_summary.tsv"

LOCAL_OUTPUT="/workspace/outputs/batch"

echo "================================"
echo "RetailPulse - Export Batch Results"
echo "================================"

# Check JAR
if [ ! -f "$JAR_FILE" ]; then
    echo "Error: JAR file not found."
    exit 1
fi

# Check MapReduce results
if ! hdfs dfs -test -f "$SALES_OUTPUT"; then
    echo "Error: Sales output not found."
    exit 1
fi

if ! hdfs dfs -test -f "$ORDER_OUTPUT"; then
    echo "Error: Order output not found."
    exit 1
fi

# Create local output directory
mkdir -p "$LOCAL_OUTPUT"

# Download results from HDFS
echo "Exporting sales results..."

hdfs dfs -get -f "$SALES_OUTPUT" \
    "$LOCAL_OUTPUT/sales_metrics.tsv"

echo "Exporting order results..."

hdfs dfs -get -f "$ORDER_OUTPUT" \
    "$LOCAL_OUTPUT/order_metrics.tsv"

# Convert results into JSON
echo "Generating JSON..."

java -cp "$JAR_FILE" retailpulse.utils.MetricsExporter \
    "$LOCAL_OUTPUT/sales_metrics.tsv" \
    "$LOCAL_OUTPUT/order_metrics.tsv" \
    "$LOCAL_OUTPUT/historical_metrics.json"

echo "================================"
echo "Export completed!"
echo "================================"