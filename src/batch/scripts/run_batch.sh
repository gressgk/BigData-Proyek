#!/bin/bash

set -e

JAR_FILE="/workspace/src/batch/target/retailpulse-batch.jar"

INPUT="/retailpulse/input/historical_sales.csv"

SALES_OUTPUT="/retailpulse/output/sales"
ORDER_OUTPUT="/retailpulse/output/orders"

echo "================================"
echo "RetailPulse - Batch Processing"
echo "================================"

if [ ! -f "$JAR_FILE" ]; then
    echo "Error: JAR file not found."
    echo "Run mvn clean package first."
    exit 1
fi

if ! hdfs dfs -test -f "$INPUT"; then
    echo "Error: Historical dataset not found in HDFS."
    exit 1
fi

# Remove previous outputs
for OUTPUT in "$SALES_OUTPUT" "$ORDER_OUTPUT"; do
    if hdfs dfs -test -e "$OUTPUT"; then
        echo "Removing previous output: $OUTPUT"
        hdfs dfs -rm -r "$OUTPUT"
    fi
done

# Run both MapReduce jobs
echo "Running MapReduce jobs..."

hadoop jar "$JAR_FILE" "$INPUT" "$SALES_OUTPUT"

# Sales results
echo "================================"
echo "Historical Sales Results"
echo "================================"

hdfs dfs -cat "$SALES_OUTPUT/part-r-*"

# Order results
echo "================================"
echo "Historical Order Results"
echo "================================"

hdfs dfs -cat "$ORDER_OUTPUT/_summary.tsv"

echo "================================"
echo "Batch processing completed!"
echo "================================"