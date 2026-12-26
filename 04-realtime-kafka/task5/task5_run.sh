#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
exec "${SPARK_SUBMIT:-spark-submit}" --packages "${KAFKA_SPARK_PACKAGE:-org.apache.spark:spark-streaming-kafka-0-8_2.11:2.3.0}" task5.py "$@"
