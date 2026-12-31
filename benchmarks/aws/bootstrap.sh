#!/usr/bin/env bash
# Set up a benchmark host (`bootstrap.sh worker`) or a remote PostgreSQL server (`bootstrap.sh database`) on a fresh
# Ubuntu 24.04 EC2 instance, as root. The user data of templates/{worker,database}.yaml writes ENV_FILE, installs the
# AWS CLI, unpacks the repository into APP and runs this script; it also arms the watchdog and, when this script
# fails or a worker finishes, shuts the instance down, which terminates it.
#
# The data volume holds PostgreSQL's cluster and DATA: the dataset, the harness's output and temporary files (the
# decompressed XML alone outgrows the root volume) and the telemetry. A gzip screen host gets no PostgreSQL.
#
# Nothing secret reaches the logs, which are uploaded to S3: don't add `set -x`.

set -euo pipefail

readonly APP=/opt/discogskit-bench/app
readonly VOLUME=/mnt/bench
readonly DATA=$VOLUME/work
readonly ENV_FILE=/etc/discogskit-bench.env
readonly LOG=/var/log/discogskit-bench.log
readonly UNIT=discogskit-bench
readonly UV_VERSION=0.13.1
readonly ROLE=${1:?usage: bootstrap.sh worker|database}

# shellcheck source=/dev/null
source "$ENV_FILE"

case $ROLE in
    worker) readonly RESULTS_URI="s3://$BUCKET/results/$CAMPAIGN_ID/$WORKER_NAME" ;;
    database) readonly RESULTS_URI="s3://$BUCKET/results/$CAMPAIGN_ID/database" ;;
    *)
        echo "Unknown role: $ROLE" >&2
        exit 2
        ;;
esac

export DEBIAN_FRONTEND=noninteractive HOME=/root

stage=setup
failed=()

# Upload status.json and the bootstrap log. A failed upload is reported in the log but never ends the run.
report() {
    local status=$1 list=""
    if ((${#failed[@]})); then
        list=$(printf '"%s",' "${failed[@]}")
        list=${list%,}
    fi
    printf '{"status":"%s","stage":"%s","failed_experiments":[%s],"updated":%s}\n' \
        "$status" "$stage" "$list" "$(date +%s)" |
        aws s3 cp --only-show-errors - "$RESULTS_URI/status.json" || echo "Could not upload status.json" >&2
    aws s3 cp --only-show-errors "$LOG" "$RESULTS_URI/bootstrap.log" || echo "Could not upload the log" >&2
}

signal_stack() {
    curl -fsS --retry 5 -X PUT -H 'Content-Type:' \
        --data-binary "{\"Status\":\"$1\",\"Reason\":\"$stage\",\"UniqueId\":\"database\",\"Data\":\"$stage\"}" \
        "$WAIT_HANDLE"
}

on_exit() {
    local status=$?
    ((status == 0)) && return
    echo "Failed during $stage with status $status" >&2
    report failed
    [[ $ROLE != database ]] || signal_stack FAILURE || true
}
trap on_exit EXIT
trap 'exit 143' TERM

apt_install() {
    apt-get -o DPkg::Lock::Timeout=600 install -qy --no-install-recommends "$@"
}

# Background package and snap refreshes would compete with the measured runs.
quiet_host() {
    systemctl disable --now apt-daily.timer apt-daily-upgrade.timer unattended-upgrades.service
    snap refresh --hold >/dev/null
}

# The only EBS disk that isn't mounted anywhere (the root disk is): the template's data volume.
data_disk() {
    local disk found=()
    while read -r disk; do
        [[ $(lsblk -dno MODEL "$disk") == *"Elastic Block Store"* ]] || continue
        [[ -n $(lsblk -nro MOUNTPOINTS "$disk" | tr -d '[:space:]') ]] || found+=("$disk")
    done < <(lsblk -dnpo NAME,TYPE | awk '$2 == "disk" { print $1 }')
    if ((${#found[@]} != 1)); then
        echo "Expected one unused EBS volume, found: ${found[*]:-none}" >&2
        return 1
    fi
    echo "${found[0]}"
}

mount_data_volume() {
    local disk
    disk=$(data_disk)
    mkfs.ext4 -q -m 0 "$disk"
    mkdir -p "$VOLUME"
    mount -o noatime "$disk" "$VOLUME"
    mkdir -p "$DATA/telemetry"
}

# PostgreSQL 18 from apt.postgresql.org, its cluster on the data volume.
install_postgres() {
    local conf=/etc/postgresql/18/main/conf.d/discogskit.conf
    mount_data_volume
    if [[ ${EXPERIMENTS:-} != release-regression ]]; then
        mkdir -p "$VOLUME/postgresql" /var/lib/postgresql
        mount --bind "$VOLUME/postgresql" /var/lib/postgresql
    fi
    apt_install postgresql-common
    /usr/share/postgresql-common/pgdg/apt.postgresql.org.sh -y
    if [[ ${EXPERIMENTS:-} == release-regression ]]; then
        # Only binaries. The harness owns a private socket-only cluster on the data volume.
        echo "create_main_cluster = false" >>/etc/postgresql-common/createcluster.conf
        apt_install postgresql-18 apparmor bubblewrap git
        return
    fi
    apt_install postgresql-18
    chown postgres:postgres /var/lib/postgresql
    echo "track_io_timing = on" >"$conf"
    if [[ $ROLE == database ]]; then
        # Only the benchmark hosts' security group reaches the port.
        echo "listen_addresses = '*'" >>"$conf"
        echo "hostssl discogskit_benchmark bench samenet scram-sha-256" >>/etc/postgresql/18/main/pg_hba.conf
    fi
    pg_ctlcluster 18 main restart
}

psql_admin() {
    runuser -u postgres -- psql -qX -v ON_ERROR_STOP=1 "$@"
}

# The harness only needs to own its database; pg_checkpoint and pg_monitor cover flushing and sampling statistics.
create_database() {
    psql_admin <<'SQL'
GRANT pg_checkpoint, pg_monitor TO bench;
CREATE DATABASE discogskit_benchmark OWNER bench;
SQL
}

db_password() {
    aws secretsmanager get-secret-value --secret-id "$1" --query SecretString --output text
}

# Host and PostgreSQL resource samples, until the instance stops; see telemetry.sh.
start_telemetry() {
    chmod +x "$APP/benchmarks/aws/telemetry.sh"
    systemd-run --unit=discogskit-telemetry --quiet "$APP/benchmarks/aws/telemetry.sh" "$DATA/telemetry" "$@"
}

database() {
    local password
    stage=postgres
    report running
    install_postgres
    password=$(db_password "$SECRET_ARN")
    # Through stdin, so the password never appears in a process's arguments.
    printf "CREATE ROLE bench LOGIN PASSWORD '%s';\n" "$password" | psql_admin
    create_database
    # The server can't tell when its hosts' timed runs are, so it uploads every minute.
    start_telemetry "$RESULTS_URI/telemetry"

    stage=ready
    report running
    signal_stack SUCCESS
}

install_uv() {
    local arch sha
    arch=$(uname -m)
    case $arch in
        x86_64) sha=eadd9d27c134ab5ac1ffd4473b97a741407f3ea238288f03121fc4deddf90220 ;;
        aarch64) sha=9041c73c99fdc5892cf128140beb354eca9231d502068cc36e6cb53a8e59ad14 ;;
        *)
            echo "Unsupported architecture: $arch" >&2
            return 1
            ;;
    esac
    curl -fsSL --retry 5 -o /tmp/uv.tar.gz \
        "https://releases.astral.sh/github/uv/releases/download/$UV_VERSION/uv-$arch-unknown-linux-gnu.tar.gz"
    echo "$sha  /tmp/uv.tar.gz" | sha256sum -c --quiet
    tar -xzf /tmp/uv.tar.gz -C /usr/local/bin --strip-components=1
}

# Run the remaining arguments as bench in the unit's harness/ subgroup, with the unit's cgroup delegated to it.
run_experiment() {
    local seconds_left=$1
    shift
    # The harness puts each run in a sibling of harness/, which needs these controllers enabled in the parent.
    # shellcheck disable=SC2016  # expanded by the unit's shell
    systemd-run --unit="$UNIT" --wait --pipe --collect --quiet --expand-environment=no \
        --property=Delegate=yes --property=DelegateSubgroup=harness --property=User=bench \
        --property=RuntimeMaxSec="$seconds_left" --working-directory="$APP" \
        --setenv=AWS_DEFAULT_REGION="$AWS_DEFAULT_REGION" \
        --setenv=DISCOGSKIT_BENCH_CGROUP="/sys/fs/cgroup/system.slice/$UNIT.service" \
        --setenv=DISCOGSKIT_BENCH_COMMIT="$COMMIT" \
        --setenv=DISCOGSKIT_BENCH_DEDICATED=1 \
        --setenv=DISCOGSKIT_BENCH_DSN="postgresql:///discogskit_benchmark?host=/var/run/postgresql&user=bench" \
        ${remote_dsn:+"--setenv=DISCOGSKIT_BENCH_REMOTE_DSN=$remote_dsn"} \
        --setenv=DISCOGSKIT_BENCH_UPLOAD="$APP/benchmarks/aws/upload.sh" \
        --setenv=DKBENCH_RESULTS_URI="$RESULTS_URI" \
        --setenv=HOME="$DATA/home" \
        --setenv=TMPDIR="$DATA/tmp" \
        /bin/bash -c 'echo "+cpu +io +memory" >"$DISCOGSKIT_BENCH_CGROUP/cgroup.subtree_control" && exec "$@"' \
        run "$@"
}

# Download each pinned manifest beside its own dumps. Validate names before
# downloading as root. The harness verifies every hash before timing.
fetch_dataset() {
    local prefix=${1%/} destination=$2 files file
    mkdir -p "$destination"
    aws s3 cp --only-show-errors "s3://$BUCKET/$prefix/subset.json" "$destination/subset.json"
    printf '%s  %s\n' "${prefix##*/}" "$destination/subset.json" | sha256sum -c --quiet
    files=$(cd "$APP" && .venv/bin/python -c '
from pathlib import Path
import sys
from benchmarks.harness.dataset import read_manifest
for item in read_manifest(Path(sys.argv[1]), verify=False)["files"]:
    print(item["file"])
' "$destination")
    for file in $files; do
        aws s3 cp --only-show-errors "s3://$BUCKET/$prefix/$file" "$destination/$file"
        inputs+=("$destination/$file")
    done
}

# Ubuntu 24.04 restricts unprivileged user namespaces. Try the distribution policy first.
# If needed, allow only the packaged sandbox executable, never turn off the host restriction.
check_sandbox() {
    local -a probe=(runuser -u bench -- /usr/bin/bwrap --unshare-all --die-with-parent --as-pid-1
        --ro-bind / / -- /usr/bin/true)
    if "${probe[@]}"; then
        return
    fi
    [[ $(sysctl -n kernel.apparmor_restrict_unprivileged_userns) == 1 ]] || return 1
    # Add, not replace: a conflicting policy must stop the experiment.
    apparmor_parser --add <<'PROFILE'
abi <abi/4.0>,
include <tunables/global>
/usr/bin/bwrap flags=(unconfined) {
    userns,
}
PROFILE
    "${probe[@]}"
}

# Only the reviewed commits from the verified app archive. No branch resolution, .NET build or database login.
prepare_regression() {
    systemd-run --unit="$UNIT-prepare" --wait --pipe --collect --quiet --working-directory="$APP" \
        --property=User=bench --property=RuntimeMaxSec=1800 --property=NoNewPrivileges=yes \
        --property="IPAddressDeny=169.254.169.254 fd00:ec2::254" \
        --setenv=HOME="$DATA/home" --setenv=TMPDIR="$DATA/tmp" \
        "$APP/.venv/bin/python" -m benchmarks.study prepare benchmarks/experiments/regression-tools.yaml \
        --sources benchmarks/aws/c1-sources.json --output "$DATA/tmp/tools"
}

worker() {
    local name ok output seconds_left password gzip_screen=false regression=false
    local -a experiments groups=(--group benchmark) inputs=() study
    remote_dsn=""
    [[ $EXPERIMENTS != gzip-decode ]] || gzip_screen=true
    [[ $EXPERIMENTS != release-regression ]] || regression=true

    if $gzip_screen; then
        stage=scratch
        report running
        mount_data_volume
        # The screen compares with GNU gzip, which Ubuntu's gzip is, and pigz.
        apt_install pigz
        groups+=(--group gzip-screen)
    else
        stage=postgres
        report running
        install_postgres
        if ! $regression; then
            psql_admin -c "CREATE ROLE bench LOGIN"
            create_database
        fi
    fi
    start_telemetry

    stage=python
    report running
    install_uv
    (
        cd "$APP"
        UV_CACHE_DIR=/var/cache/uv UV_PYTHON_INSTALL_DIR=/opt/discogskit-bench/python UV_PYTHON_PREFERENCE=only-managed \
            uv sync --locked --no-dev "${groups[@]}" --python 3.13 --compile-bytecode
    )
    chmod +x "$APP/benchmarks/aws/upload.sh"

    mkdir -p "$DATA/results" "$DATA/tmp"
    useradd --system --user-group --create-home --home-dir "$DATA/home" --shell /usr/sbin/nologin bench
    if $regression; then
        stage=sandbox
        report running
        check_sandbox
    fi
    stage=dataset
    report running
    fetch_dataset "$DATASET_PREFIX" "$DATA/dataset"
    if $gzip_screen; then
        fetch_dataset "${ADDITIONAL_DATASET_PREFIX:?missing full dataset}" "$DATA/full"
    fi
    # Input and code stay root-owned. In particular, root invokes upload.sh after the unit exits.
    chown bench:bench "$DATA/results" "$DATA/tmp"
    if $regression; then
        stage=prepare
        report running
        # Keep dependency diagnostics out of the uploaded bootstrap log.
        if ! prepare_regression >"$VOLUME/prepare.log" 2>&1; then
            # Preparation writes a bounded, scrubbed diagnostic separate from its private build log.
            local failure="$DATA/tmp/tools/failure.json"
            if [[ -f $failure && ! -L $failure ]]; then
                aws s3 cp --only-show-errors "$failure" "$RESULTS_URI/prepare-failure.json"
            fi
            return 1
        fi
    else
        echo "bench ALL=(root) NOPASSWD: /usr/bin/tee /proc/sys/vm/drop_caches" >/etc/sudoers.d/discogskit-bench
        chmod 440 /etc/sudoers.d/discogskit-bench
    fi

    if [[ -n $REMOTE_HOST ]]; then
        stage=remote-database
        report running
        password=$(db_password "$SECRET_ARN")
        # libpq reads the password from here, so no DSN, environment or log holds it.
        (
            umask 077
            printf '%s:5432:discogskit_benchmark:bench:%s\n' "$REMOTE_HOST" "$password" >"$DATA/home/.pgpass"
        )
        chown bench:bench "$DATA/home/.pgpass"
        remote_dsn="postgresql://bench@$REMOTE_HOST:5432/discogskit_benchmark?sslmode=require"
        runuser -u bench -- env HOME="$DATA/home" psql -qXw -c "SELECT 1" "$remote_dsn" >/dev/null
    fi

    IFS=, read -r -a experiments <<<"${EXPERIMENTS:?missing experiment list}"
    for name in "${experiments[@]}"; do
        stage=$name
        report running
        # Stop five minutes before the watchdog does, to leave time to upload what there is.
        seconds_left=$((MAX_RUNTIME_MINUTES * 60 - 300 - $(cut -d. -f1 /proc/uptime)))
        if ((seconds_left <= 0)); then
            echo "No time left for $name" >&2
            failed+=("$name")
            continue
        fi
        output=$DATA/results/$name
        ok=true
        if $regression; then
            study=(regression "benchmarks/experiments/$name.yaml" --dataset "$DATA/dataset"
                --tools "$DATA/tmp/tools" --pg-bin /usr/lib/postgresql/18/bin)
        elif $gzip_screen; then
            # The dumps the manifest lists, which the screen checks against the subset.json beside them.
            study=(gzip "benchmarks/experiments/$name.yaml" "${inputs[@]}")
        else
            study=(run "benchmarks/experiments/$name.yaml" --dataset "$DATA/dataset")
        fi
        # Keep any exception text from database or XML inspection out of the bootstrap upload.
        if $regression; then
            run_experiment "$seconds_left" "$APP/.venv/bin/python" -m benchmarks.study "${study[@]}" \
                --output "$output" >"$VOLUME/regression.log" 2>&1 || ok=false
        else
            run_experiment "$seconds_left" "$APP/.venv/bin/python" -m benchmarks.study "${study[@]}" \
                --output "$output" || ok=false
        fi
        # Between experiments, so outside any timed run.
        if [[ -d $output ]]; then
            DKBENCH_RESULTS_URI=$RESULTS_URI "$APP/benchmarks/aws/upload.sh" "$output" || ok=false
        fi
        aws s3 cp --only-show-errors --recursive "$DATA/telemetry" "$RESULTS_URI/telemetry" || ok=false
        if [[ $ok == false ]]; then
            echo "Experiment $name or its upload failed" >&2
            failed+=("$name")
        fi
    done

    stage=finished
    if ((${#failed[@]})); then
        report failed
    else
        report succeeded
    fi
}

quiet_host
"$ROLE"
