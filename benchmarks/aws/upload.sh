#!/usr/bin/env bash
# DISCOGSKIT_BENCH_UPLOAD hook: the harness calls it with its output directory after each run, outside timed sections,
# and bootstrap.sh after each experiment. DKBENCH_RESULTS_URI is the host's s3://bucket/results/<campaign>/<worker>.
#
# Only the study's records and sanitized logs are uploaded: the output directory also holds the temporary workspaces
# (decompressed XML, converted files, symlinks to the dumps), which an interrupted run leaves behind.
set -euo pipefail

output=${1:?output directory}
destination=${DKBENCH_RESULTS_URI:?}/$(basename "$output")

if [[ $(basename "$output") == release-regression ]]; then
    # A sync filter still walks the private, live PostgreSQL cluster. Only enumerate report files.
    cd "$output"
    reports=$(mktemp -d .upload-XXXXXXXX)
    trap 'rm -rf -- "$reports"' EXIT
    for file in budget.json environment.json plan.json postgresql.json qualification.json summary.json summary.md \
        runs/??????/result.json; do
        [[ -f $file && ! -L $file ]] || continue
        mkdir -p "$reports/$(dirname "$file")"
        ln "$file" "$reports/$file"
    done
    aws s3 sync --only-show-errors --no-follow-symlinks "$reports" "$destination"
    exit
fi

exec aws s3 sync --only-show-errors --no-follow-symlinks \
    --exclude '*' \
    --include budget.json --include campaign.json --include dataset.json --include environment.json --include plan.json \
    --include summary.json --include summary.md \
    --include inputs.json --include qualification.json --include screen.json \
    --include 'runs/*/output.log' --include 'runs/*/result.json' \
    --exclude '*/study-*' \
    "$output" "$destination"
