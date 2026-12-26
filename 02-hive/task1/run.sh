#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
source ../hive-env.sh

run_hive 00_task1-create-table-serde.sql

run_hive 01_task1-select-50.sql
