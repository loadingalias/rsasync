#!/usr/bin/env bash
# Run from a clean detached worktree. Only --execute can start a host.
set -euo pipefail

if [[ ${1:-} == guest ]]; then
    [[ $DEV_MACHINE_TARGET == aws-linux-x64 && $DM_SOURCE_STATE == clean ]]
    mkdir benchmark_results
    uname -r
    sudo -n sysctl -w net.core.rmem_max=4194304
    if ! perf version; then
        sudo -n apt-get update -qq
        sudo -n DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends linux-tools-aws
        perf version
    fi
    cargo xtask test -E 'test(udp) or test(datagram)'
    python3 -I probe/test_record.py -k test_udp
    cargo build --locked --release -p probe
    python3 -I probe/udp.py verify target/release/probe
    result=0
    python3 -u -I probe/udp.py "$DM_SOURCE_REVISION" benchmark_results/udp.json \
        --trace-rate 24079 --trace-receiver keepalive || result=$?
    # Keep only monotonic times and process IDs from the SSH service.
    sudo -n journalctl -b -u ssh.service --no-pager -o short-monotonic |
        sed -nE 's/^\[ *([0-9.]+)\] .*sshd[^[]*\[([0-9]+)\]: .*session opened for user .*/\1 \2/p' \
        >benchmark_results/logins
    exit "$result"
fi

[[ $# == 0 || ( $# == 1 && $1 == --execute ) ]]
export DEV_REPO_ROOT="$PWD" DEV_MACHINE_OWNER=rsasync DEV_MACHINE_TASK=R633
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

main run auto aws-linux-x64 --ephemeral "$@" bash probe/run-udp-keepalive.sh guest
