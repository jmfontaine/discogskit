#!/usr/bin/env bash
# DISCOGSKIT_BENCH_UPLOAD hook: the harness calls it with its output directory after each run, outside timed sections,
# and bootstrap.sh after each experiment. DKBENCH_RESULTS_URI is the host's s3://bucket/results/<campaign>/<worker>.
#
# Only the study's records and sanitized logs are uploaded: the output directory also holds the temporary workspaces
# (decompressed XML, converted files, symlinks to the dumps), which an interrupted run leaves behind.
set -euo pipefail

exec aws s3 sync --only-show-errors --no-follow-symlinks \
    --exclude '*' \
    --include budget.json --include campaign.json --include dataset.json --include environment.json --include plan.json \
    --include summary.json --include summary.md \
    --include inputs.json --include qualification.json --include screen.json --include postgresql.json \
    --include 'runs/*/output.log' --include 'runs/*/result.json' \
    --exclude '*/study-*' --exclude 'private/*' \
    "${1:?output directory}" "${DKBENCH_RESULTS_URI:?}/$(basename "$1")"
