#!/bin/bash

set -e

LOCAL_FILE="/workspace/data/processed/historical_sales.csv"
HDFS_DIR="/retailpulse/input"
HDFS_FILE="$HDFS_DIR/historical_sales.csv"

echo "================================"
echo "RetailPulse - HDFS Data Loading"
echo "================================"

if [ ! -f "$LOCAL_FILE" ]; then
    echo "Error: Historical dataset not found."
    exit 1
fi

echo "Creating HDFS directory..."
hdfs dfs -mkdir -p "$HDFS_DIR"

echo "Uploading historical sales dataset..."
hdfs dfs -put -f "$LOCAL_FILE" "$HDFS_FILE"

echo "HDFS dataset:"
hdfs dfs -ls -h "$HDFS_DIR"

echo "================================"
echo "Data loading completed!"
echo "================================"