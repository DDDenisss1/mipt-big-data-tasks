#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${HADOOP_STREAMING_JAR:?Set HADOOP_STREAMING_JAR}"
: "${1:?Usage: bash run.sh HDFS_INPUT HDFS_OUTPUT}"
: "${2:?Usage: bash run.sh HDFS_INPUT HDFS_OUTPUT}"
INPUT="$1"
OUT="$2"
# Hadoop requires fresh output directories; do not delete existing data.
yarn jar "$HADOOP_STREAMING_JAR" \
    -D mapreduce.job.reduces="${NUM_REDUCERS:-8}" \
    -files mapper1.py,reducer1.py -mapper 'python3 mapper1.py' -reducer 'python3 reducer1.py' \
    -input "$INPUT" -output "$OUT.tmp" >&2
yarn jar "$HADOOP_STREAMING_JAR" \
    -D mapreduce.job.reduces=1 \
    -files mapper2.py,reducer2.py -mapper 'python3 mapper2.py' -reducer 'python3 reducer2.py' \
    -input "$OUT.tmp" -output "$OUT" >&2
hdfs dfs -cat "$OUT/part-*"
