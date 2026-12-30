#!/usr/bin/env bash
# Sample the host (vmstat.log) and the PostgreSQL service's CPU time and memory (postgres.log) every five seconds,
# timestamped in UTC for correlation with the runs, until the instance stops. With an S3 URI as second argument, also
# upload both every minute. A host without PostgreSQL has only vmstat.log.
set -euo pipefail

out=${1:?output directory}
uri=${2:-}
service=$(systemctl show --property=ControlGroup --value postgresql@18-main)
[[ -n $service ]] || TZ=UTC exec vmstat -n -t 5 >"$out/vmstat.log"
cgroup=/sys/fs/cgroup$service

TZ=UTC vmstat -n -t 5 >"$out/vmstat.log" &
echo "time cpu_usage_usec memory_bytes" >"$out/postgres.log"
samples=0
while sleep 5; do
    printf '%s %s %s\n' "$(date -u +%FT%TZ)" "$(awk '$1 == "usage_usec" { print $2 }' "$cgroup/cpu.stat")" \
        "$(<"$cgroup/memory.current")" >>"$out/postgres.log"
    if [[ -n $uri ]] && ((++samples % 12 == 0)); then
        aws s3 cp --only-show-errors --recursive "$out" "$uri" || true
    fi
done
