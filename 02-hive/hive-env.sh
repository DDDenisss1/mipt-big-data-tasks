#!/usr/bin/env bash
# Source from the task run scripts; use a separate database and HDFS output directory.
: "${HIVE_DB:=big_data_demo}"
: "${HIVE_INPUT:?Set HIVE_INPUT to the HDFS directory with JSON lines}"
: "${HIVE_OUTPUT:?Set HIVE_OUTPUT to a dedicated HDFS output directory}"
: "${HIVE_JSON_SERDE_JAR:?Set HIVE_JSON_SERDE_JAR to the OpenX JSON SerDe JAR}"
if [[ ! "$HIVE_DB" =~ ^[a-zA-Z_][a-zA-Z0-9_]*$ ]]; then
    echo "Invalid HIVE_DB" >&2
    exit 1
fi
run_hive() {
    hive -hiveconf "demo_db=$HIVE_DB" -hiveconf "input_path=$HIVE_INPUT" \
        -hiveconf "output_path=$HIVE_OUTPUT" -hiveconf "serde_jar=$HIVE_JSON_SERDE_JAR" -f "$1"
}
