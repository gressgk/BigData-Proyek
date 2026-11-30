#!/bin/bash

set -e

JAR_FILE="/workspace/src/batch/target/retailpulse-batch.jar"

INPUT="/retailpulse/input/historical_sales.csv"
OUTPUT="/retailpulse/output/sales"

echo "================================"
echo "RetailPulse - Batch Processing"
echo "================================"

# Check JAR file
if [ ! -f "$JAR_FILE" ]; then
    echo "Error: JAR file not found."
    echo "Run mvn clean package first."
    exit 1
fi

# Check HDFS input
if ! hdfs dfs -test -f "$INPUT"; then
    echo "Error: Historical dataset not found in HDFS."
    exit 1
fi

# Remove previous batch output
if hdfs dfs -test -e "$OUTPUT"; then
    echo "Removing previous output..."
    hdfs dfs -rm -r "$OUTPUT"
fi

# Execute MapReduce
echo "Running MapReduce job..."

hadoop jar "$JAR_FILE" "$INPUT" "$OUTPUT"

# Display results
echo "================================"
echo "Batch Processing Results"
echo "================================"

hdfs dfs -cat "$OUTPUT/part-r-*"

echo "================================"
echo "Batch processing completed!"
echo "================================"