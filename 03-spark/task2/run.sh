#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
exec "${SPARK_SUBMIT:-spark-submit}" task2_df.py "$@"
