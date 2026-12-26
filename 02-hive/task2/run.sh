#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
source ../hive-env.sh

run_hive 00_task2-create-table-text.sql

run_hive 01_task2-create-table-orc.sql

run_hive 02_task2-create-table-parquet.sql

run_hive 03_task2-select-text.sql
run_hive 04_task2-select-orc.sql
run_hive 05_task2-select-parquet.sql
