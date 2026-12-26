#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
source ../hive-env.sh

run_hive 00_task4-select-profit.sql
