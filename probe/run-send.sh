#!/usr/bin/env bash
# The zero-copy send comparison on a pair of hosts (R603 and R604). Node 1 sends from one local worker on
# one CPU (`probe send`): a copy send, a zero-copy send, and a zero-copy send from the registered
# pool. Node 2 runs the sink (`probe sink`). The traffic uses the private addresses of the pair,
# and SSH over the tailnet only controls the hosts. The security group of the pair must let node 1
# reach TCP and UDP port 7603 of node 2. The standard group of dev-machine has no inbound rule.
#
# Run it from the checkout as the local recipe of an ephemeral pair target, and keep its output.
# A host stops at its lease limit, which is 60 minutes unless the caller sets it:
#
#   DEV_MACHINE_AWS_PLACEMENT_GROUP=<cluster group> DEV_MACHINE_MAX_LEASE_MINUTES=90 \
#     ~/dev-machines/dev-machine run rsasync aws-pair-arm64 --ephemeral --execute --local \
#     bash probe/run-send.sh | tee send.jsonl
#   python3 -I probe/send.py send.jsonl
#
# Each setting is a protocol, a payload size and a segment size. Each of its 12 trials runs the
# modes once with fresh processes. On epoll, omit the registered mode and run each order six times. Each run has a
# window of 5 s after 1 s of warm-up, and prints one JSON line: the record of the sender, the
# bytes that the sink counted for a stream, and the packets that the device of the sender sent.
# Before the trials, a preflight runs each setting one time for 1 s. Its lines are no evidence.
# A gathered setting sends some regions of 4,096 bytes in one kernel send, as a send queue does.
# A queue setting admits each payload to the send queue of the stream, which selects the send.
#
# The copy flag of a TCP release proves no copy, because the kernel links notifications. So a
# proof runs each zero-copy TCP setting one time for 1 s with a kernel probe at `skb_copy_ubufs`,
# the one function that copies the pages of a zero-copy send. A send to the loopback address of
# the sender is its positive control: the receive path of the loopback device forces that copy.
set -euo pipefail

target="${PROBE_TARGET:-aws-pair-arm64}"
backend="${PROBE_BACKEND:-io_uring}"
case "$backend" in
    io_uring) candidates="plain registered" ;;
    epoll) candidates="plain" ;;
    *) echo "PROBE_BACKEND must be io_uring or epoll" >&2; exit 1 ;;
esac
port=7603
cpu=2
trials=12
warmup=1
window=5
tcp_bytes="${PROBE_TCP_BYTES-4096 8192 16384 24576 32768 65536}"
# The regions of 4,096 bytes of one kernel send.
gather="${PROBE_GATHER-4 8 16}"
proof_bytes="${PROBE_PROOF_BYTES-4096 8192 16384 24576 32768 65536}"
# The payload bytes that go through the send queue.
queue_bytes="${PROBE_QUEUE_BYTES-32768 65536}"
udp_bytes="${PROBE_UDP_BYTES-1200 4096 8192}"
# One send of 51 segments of 1,200 bytes.
gso_bytes="${PROBE_GSO_BYTES-61200}"
orders=("copy plain registered" "registered plain copy" "plain registered copy" "copy registered plain" "registered copy plain" "plain copy registered")

hosts="$(~/dev-machines/dev-machine nodes rsasync "$target" --live | sed -n 's/^[0-9][0-9]*=//p')"
sender="$(sed -n 1p <<<"$hosts")"
sink="$(sed -n 2p <<<"$hosts")"
[ -n "$sender" ] && [ -n "$sink" ] || { echo "the pair has no two live nodes" >&2; exit 1; }
# Runs the command `$2` on host `$1`. A command over SSH has no login shell, so it gets the path of
# the toolchain here. Each host keeps one connection, so a control call has no new handshake.
control="$(mktemp -d /tmp/send.XXXXXX)"
shared=(-o ControlMaster=auto -o ControlPersist=yes -o "ControlPath=$control/%C")
on() {
    ~/dev-machines/ssh-bin/ssh "${shared[@]}" "ubuntu@$1" "PATH=\$HOME/.cargo/bin:\$PATH; $2"
}
disconnect() {
    for host in "$sender" "$sink"; do ~/dev-machines/ssh-bin/ssh "${shared[@]}" -O exit "ubuntu@$host" 2>/dev/null || true; done
    rm -rf "$control"
}
trap disconnect EXIT

echo "== hosts"
for host in "$sender" "$sink"; do on "$host" 'uname -rv; nproc; lscpu | grep -m1 "Model name"'; done
address="$(on "$sink" "ip -4 -o addr show scope global | awk '!/tailscale/ { split(\$4, a, \"/\"); print a[1]; exit }'")"
device="$(on "$sender" "ip -4 -o route get $address | sed -n 's/.* dev \\([^ ]*\\).*/\\1/p'")"
mtu="$(on "$sender" "cat /sys/class/net/$device/mtu")"
echo "sink address: $address, sender device: $device, mtu: $mtu, memlock KiB: $(on "$sender" 'ulimit -l')"
echo "offloads: $(on "$sender" "ethtool -k $device | grep -E '^(scatter-gather|tx-checksumming|tcp-segmentation-offload|generic-segmentation-offload):' | tr -s ' \n' ' '")"
[ "$(on "$sender" nproc)" -gt "$cpu" ] || { echo "the sender has no CPU $cpu" >&2; exit 1; }

echo "== build"
for host in "$sender" "$sink"; do on "$host" 'cd ~/rsasync && cargo build --quiet --release --locked -p probe'; done
for host in "$sink" "$sender"; do
    # The sink of the sender takes only the positive control of the proof.
    on "$host" "setsid nohup ~/rsasync/target/release/probe sink --port $port > ~/sink.log 2>&1 < /dev/null & sleep 1; pgrep -x probe > /dev/null"
done
shaped() { on "$sender" "ethtool -S $device 2>/dev/null | grep -E 'allowance_exceeded' | tr -s ' \n' ' '"; }
echo "== shaping before: $(shaped)"

counters() { on "$sender" "cd /sys/class/net/$device/statistics && cat tx_packets tx_errors tx_dropped | tr '\n' ' '"; }

# Runs one send of `$1` (protocol) in mode `$2` with `$3` bytes and segments of `$4` bytes, as
# position `$6` of trial `$5`, with `$7` regions in each kernel send, through the send queue when
# `$8` is 1, and prints its line.
measure() {
    local protocol="$1" mode="$2" bytes="$3" segment="$4" trial="$5" position="$6" regions="$7" queue="$8"
    local lines before after record received=0
    lines="$(on "$sink" 'wc -l < ~/sink.log')"
    read -r -a before <<<"$(counters)"
    # A sender that does not end stops the campaign: the time limit is its window and 30 s.
    record="$(on "$sender" "timeout $((warmup + window + 30)) taskset -c $cpu ~/rsasync/target/release/probe send --target $address:$port \
        --backend $backend --protocol $protocol --mode $mode --bytes $bytes --segment $segment --regions $regions \
        --queue $queue --warmup $warmup --window $window")"
    read -r -a after <<<"$(counters)"
    if [ "$protocol" = tcp ]; then
        # The sink prints the count of a connection at its end.
        received="$(on "$sink" "for _ in \$(seq 100); do [ \"\$(wc -l < ~/sink.log)\" -gt $lines ] && break; sleep 0.1; done; \
            tail -n 1 ~/sink.log | tr -dc 0-9")"
    fi
    echo "{\"trial\":$trial,\"position\":$position,\"received\":${received:-0},\"tx_packets\":$((after[0] - before[0])),\
\"tx_errors\":$((after[1] - before[1])),\"tx_dropped\":$((after[2] - before[2])),\"record\":$record}"
}

# Runs the trials of one setting: `$1` (protocol), `$2` bytes, segments of `$3` bytes, the modes
# `$4` that it compares with the copy send, `$5` regions in each kernel send (1 with no `$5`), and
# the send queue when `$6` is 1.
setting() {
    local protocol="$1" bytes="$2" segment="$3" modes="$4" regions="${5:-1}" queue="${6:-0}" trial order position mode
    echo "== setting $protocol $bytes $segment $regions $queue"
    for trial in $(seq 0 $((trials - 1))); do
        order="${orders[$((trial % 6))]}"
        position=0
        for mode in $order; do
            case " copy $modes " in *" $mode "*) ;; *) continue ;; esac
            measure "$protocol" "$mode" "$bytes" "$segment" "$trial" "$position" "$regions" "$queue"
            position=$((position + 1))
        done
    done
}

# Runs each setting.
campaign() {
    local bytes regions
    for bytes in $tcp_bytes; do setting tcp "$bytes" 0 "$candidates"; done
    # The message form of a gathered send takes no registered buffer.
    for regions in $gather; do setting tcp 4096 0 "plain" "$regions"; done
    for bytes in $queue_bytes; do setting tcp "$bytes" 0 "$candidates" 1 1; done
    for bytes in $udp_bytes; do
        # A datagram above the MTU goes in fragments, which this comparison does not cover.
        if [ "$((bytes + 28))" -gt "$mtu" ]; then echo "== skipped udp $bytes: above the MTU"; continue; fi
        setting udp "$bytes" 0 "$candidates"
    done
    # A segmented send has a message form only, so the registered pool does not apply.
    for bytes in $gso_bytes; do setting udp "$bytes" 1200 "plain"; done
}

# A host that cannot run a setting, or a group that drops the traffic, stops the campaign here and
# not in a late trial. The sender cannot see a datagram that the network drops. The sink reads no
# datagram, so its kernel counts each one that arrives at the full socket (`RcvbufErrors`).
echo "== preflight"
on "$sender" "timeout 5 bash -c 'exec 3<>/dev/tcp/$address/$port'" ||
    { echo "node 1 cannot reach TCP port $port of node 2: check the security group" >&2; exit 1; }
refused() { on "$sink" "awk '/^Udp: [0-9]/ { print \$6 }' /proc/net/snmp"; }
before="$(refused)"
(trials=1 warmup=0 window=1 campaign) | sed 's/^/preflight /'
# A schedule with no UDP setting sends no datagram.
[ -z "${udp_bytes}${gso_bytes}" ] || [ "$(refused)" -gt "$before" ] ||
    { echo "no datagram reached UDP port $port of node 2: check the security group" >&2; exit 1; }

# Runs one zero-copy TCP send to `$1` in mode `$2` with `$3` bytes and `$4` regions for 1 s, with
# the probe, through the send queue when `$5` is 1, and prints its line with the calls of
# `skb_copy_ubufs`.
trace=/sys/kernel/tracing
proof() {
    local record copies
    on "$sender" "echo 'p:zc skb_copy_ubufs' | sudo tee -a $trace/kprobe_events > /dev/null && echo 1 | sudo tee $trace/events/kprobes/zc/enable > /dev/null"
    record="$(on "$sender" "timeout 31 taskset -c $cpu ~/rsasync/target/release/probe send --target $1 --protocol tcp \
        --backend $backend --mode $2 --bytes $3 --segment 0 --regions $4 --queue ${5:-0} --warmup 0 --window 1")"
    copies="$(on "$sender" "sudo awk '\$1 == \"zc\" { print \$2 }' $trace/kprobe_profile")"
    on "$sender" "echo 0 | sudo tee $trace/events/kprobes/zc/enable > /dev/null && echo '-:zc' | sudo tee -a $trace/kprobe_events > /dev/null"
    [ -n "$copies" ] || { echo "the probe at skb_copy_ubufs gave no count" >&2; exit 1; }
    echo "proof {\"target\":\"$1\",\"copies\":$copies,\"record\":$record}"
}
echo "== proof"
positive="$(proof "127.0.0.1:$port" plain 65536 1)"
echo "$positive"
case "$positive" in *'"copies":0,'*) echo "the positive control of the proof counted no copy" >&2; exit 1 ;; esac
for bytes in $proof_bytes; do
    for mode in $candidates; do proof "$address:$port" "$mode" "$bytes" 1; done
done
for regions in $gather; do proof "$address:$port" plain 4096 "$regions"; done
for bytes in $queue_bytes; do
    for mode in $candidates; do proof "$address:$port" "$mode" "$bytes" 1 1; done
done

campaign

echo "== shaping after: $(shaped)"
# The pattern of `pkill -f` also matches the shell of this call, and ends it.
for host in "$sink" "$sender"; do on "$host" "pkill -x probe || true"; done
