#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
exec "${SPARK_SUBMIT:-spark-submit}" task1_rdd.py "$@"
