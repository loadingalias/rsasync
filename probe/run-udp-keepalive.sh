#!/usr/bin/env bash
# Run from a clean detached worktree. Only --execute can start a host.
set -euo pipefail

build_recorder() {
    packages=(build-essential bison flex pkg-config libelf-dev libtraceevent-dev zlib1g-dev)
    if ! perf version; then packages+=(linux-tools-aws); fi
    sudo -n apt-get update -qq
    sudo -n DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends "${packages[@]}"
    perf version

    # Apply Linux 022c64992af5 to the recorder only. Keep the distribution's counters and readers.
    scratch=$(mktemp -d)
    trap 'rm -rf -- "$scratch"' EXIT
    (
        cd "$scratch"
        curl -fsS --max-time 90 -O https://cdn.kernel.org/pub/linux/kernel/tools/perf/v7.0.0/perf-7.0.0.tar.xz
        echo '2b14d391a632d060a45c99a2dada04b0a5ad13023bed891a08d30be91e163239  perf-7.0.0.tar.xz' | sha256sum -c -
        tar -xf perf-7.0.0.tar.xz --strip-components=1
        cd tools/perf
        sed -i '/^int perf_mmap__push(/,$ {
            s/u64 head = perf_mmap__read_head(&md->core);/u64 head;/
            /return (rc == -EAGAIN) ? 1 : -1;/a\	head = md->core.overwrite ? md->core.start : md->core.end;
        }' util/mmap.c
        grep -F 'head = md->core.overwrite ? md->core.start : md->core.end;' util/mmap.c
        # This recorder only uses tracepoints. Ubuntu perf counts hardware events.
        make -s -j"$(nproc)" NO_LIBPERL=1 NO_LIBPYTHON=1 NO_JEVENTS=1 perf
        ./perf version
        sha256sum perf
    ) | tee benchmark_results/recorder-build
    fixed="$scratch/tools/perf/perf"
}

if [[ ${1:-} == guest ]]; then
    [[ $DM_SOURCE_STATE == clean ]]
    export RUSTUP_AUTO_INSTALL=0
    mkdir benchmark_results
    uname -r
    python3 -I probe/test_record.py -k test_udp
    if [[ $2 == qualify ]]; then
        touch benchmark_results/persistent
        if ! perf version; then
            sudo -n apt-get update -qq
            sudo -n apt-get install -y -qq --no-install-recommends linux-tools-aws
            perf version
        fi
        shift 2
        set -- --persistent "$@"
    else
        [[ $DEV_MACHINE_TARGET == aws-linux-x64 && ( $2 == isolate || $2 == compare ) ]]
        build_recorder
        if [[ $2 == isolate ]]; then
            python3 -u -I probe/udp-recorder.py "$DM_SOURCE_REVISION" "$fixed"
            exit
        fi
        set -- --trace-rate 24079 --trace-receiver keepalive --perf-record "$fixed"
    fi
    sudo -n sysctl -w net.core.rmem_max=4194304
    cargo xtask test -E 'test(udp) or test(datagram)'
    cargo build --locked --release -p probe
    python3 -I probe/udp.py verify target/release/probe
    result=0
    python3 -u -I probe/udp.py "$DM_SOURCE_REVISION" benchmark_results/udp.json "$@" || result=$?
    # Keep only monotonic times and process IDs from the SSH service.
    sudo -n journalctl -b -u ssh.service --no-pager -o short-monotonic |
        sed -nE 's/^\[ *([0-9.]+)\] .*sshd[^[]*\[([0-9]+)\]: .*session opened for user .*/\1 \2/p' \
        >benchmark_results/logins
    exit "$result"
fi

export DEV_REPO_ROOT="$PWD" DEV_MACHINE_OWNER=rsasync DEV_MACHINE_TASK=R633
target=aws-linux-x64
mode=compare
if [[ ${1:-} == --qualify ]]; then
    mode=qualify
    target=$2
    [[ $target == aws-linux-x64 || $target == aws-linux-arm64-bench ]]
    export DEV_MACHINE_TASK=R615
    shift 2
elif [[ ${1:-} == --isolate ]]; then
    shift
    [[ $# == 0 || ( $# == 1 && $1 == --execute ) ]]
    exec "$HOME/dev-machines/dev-machine" run auto "$target" --ephemeral "$@" bash probe/run-udp-keepalive.sh guest isolate
fi
execute=()
if [[ ${1:-} == --execute ]]; then execute=(--execute); shift; fi
[[ $# == 0 || $mode == qualify ]]
source "$HOME/dev-machines/dev-machine"
update='sudo install -d -m 755 /var/lib/idle-shutdown && date +%s | sudo tee /var/lib/idle-shutdown/last-active >/dev/null'
[[ $(declare -f dm_keepalive_node) == *"$update"* ]] || dm_die 'check the host manager update command'

# Each request from the manager permits one write. EOF ends the guest loop.
idle_session() {
    local dir=$1 n request begin end mode
    for ((n=0; n<64; n++)); do
        read -rt 45 request && [[ $request == update ]] || return
        begin=$EPOCHREALTIME
        idle_update || return 1
        end=$EPOCHREALTIME
        mode=fresh
        if [[ -d $dir ]]; then
            if [[ -f $dir/persistent ]]; then mode=persistent
            elif ((n)); then mode=close
            fi
            echo "$mode $$ $n $begin $end" >> "$dir/updates"
        fi
        echo "$mode"
        [[ $mode == persistent ]] || return 0
    done
}

# Leave the manager in charge of the 30-second wait, parent check and teardown.
ssh() {
    if [[ ${!#} != "$update" ]]; then
        command ssh "$@"
        return
    fi
    local pid reply script
    if [[ -z ${IDLE_PID:-} ]]; then
        printf -v script 'set -eo pipefail\nidle_update() { %s; }\n%s\nidle_session %q' \
            "$update" "$(declare -f idle_session)" "$(dm_sync_path)/benchmark_results"
        coproc IDLE { exec ssh "${@:1:$#-1}" "$script"; }
    fi
    pid=$IDLE_PID
    if ! echo update >&"${IDLE[1]}" || ! read -rt 15 -u "${IDLE[0]}" reply; then
        kill "$pid" 2>/dev/null || true
        wait "$pid" || true
        return 1
    fi
    if [[ $reply != persistent ]]; then wait "$pid"; fi
}

main run auto "$target" --ephemeral "${execute[@]}" bash probe/run-udp-keepalive.sh guest "$mode" "$@"
