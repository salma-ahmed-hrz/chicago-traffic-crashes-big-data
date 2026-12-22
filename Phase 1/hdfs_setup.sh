#!/usr/bin/env bash
# Phase 1: HDFS Directory Setup & Raw Data Ingestion

set -euo pipefail

RAW_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/raw_data" && pwd)"

# 1. Create HDFS directory layout
hdfs dfs -mkdir -p /user/bigdata/chicago_crashes/raw/{crashes,vehicles,people}
hdfs dfs -mkdir -p /user/bigdata/chicago_crashes/{cleaned,features,results,mapreduce_out}

# 2. Upload immutable raw CSV files
hdfs dfs -put -f "${RAW_DIR}"/Traffic_Crashes_-_Crashes_*.csv  /user/bigdata/chicago_crashes/raw/crashes/
hdfs dfs -put -f "${RAW_DIR}"/Traffic_Crashes_-_Vehicles_*.csv /user/bigdata/chicago_crashes/raw/vehicles/
hdfs dfs -put -f "${RAW_DIR}"/Traffic_Crashes_-_People_*.csv   /user/bigdata/chicago_crashes/raw/people/

# 3. Verify storage structure, sizes, replication factor, and block size
hdfs dfs -ls -h -R /user/bigdata/chicago_crashes
hdfs dfs -du -h /user/bigdata/chicago_crashes/raw
hdfs fsck /user/bigdata/chicago_crashes/raw -files -blocks -locations
