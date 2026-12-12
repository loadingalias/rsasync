#!/usr/bin/env bash
# The evidence of measured physical time (R113, R115 with the argument `elapsed`, R114 with the
# argument `ntp`, and the floor of ρ through a change of load with `load`) on an EC2 host with the
# ENA PTP hardware clock: the targets aws-linux-x64-h1
# (i7i.xlarge) and aws-linux-arm64-h2 (i8g.xlarge), on Ubuntu 26.04. From the root of the checkout:
#
#   ~/dev-machines/dev-machine run rsasync aws-linux-x64-h1 --ephemeral --execute bash probe/run-time.sh
#   ~/dev-machines/dev-machine run rsasync aws-linux-x64-h1 --ephemeral --execute bash probe/run-time.sh elapsed
#   ~/dev-machines/dev-machine run rsasync aws-linux-x64-h1 --ephemeral --execute bash probe/run-time.sh ntp
#   ~/dev-machines/dev-machine run rsasync aws-linux-x64-h1 --ephemeral --execute bash probe/run-time.sh load
#   ~/dev-machines/dev-machine run rsasync aws-linux-x64-ubuntu2604 bash probe/run-time.sh suspend
#   ~/dev-machines/dev-machine run rsasync aws-linux-x64-h1 --ephemeral --execute bash probe/run-time.sh cost
#
# `suspend` and `cost` (R118) need no PTP clock, so they run on any Linux host. The AWS kernel can
# only hibernate, so `suspend` needs an instance that EC2 launched with hibernation configured. It
# sets up the hibernation agent, starts the probe in the background, prints its first line (a
# sleep of 5 s), and returns. Hibernate it at once (`aws ec2 stop-instances --hibernate`).
# Leave it stopped for 60 s, start it, and check the result with `suspend-result`. With `cost`, the
# benchmark gives the cost of `RawClock::now` and of `RawClock::mark` against one read of the raw
# clock.
#
# With `load`, one publisher runs at the qualified floor for 600 s, and AES keeps each CPU busy
# from 60 s to 240 s. The publisher state each minute shows whether ρ rose above the floor.
#
# With `ntp` (R114), chrony keeps its NTP sources, the Amazon Time Sync Service of the host, and
# the steps 2 and 3 below are these. For 1800 s, one NTP publisher samples 169.254.169.123 at the
# defaults of `PublisherSettings::ntp`, and the checker compares each bound against UTC with the
# PTP clock, which it reads with its own code. The script prints the summary, and chrony's terms
# in the same seconds.
#
# With `elapsed` (R115), the steps 2 and 3 below are these. chrony stops, one publisher runs at the
# qualified floor of the host, and the checker checks each reading and each elapsed time for 270 s.
# `probe time rates` changes the frequency of the kernel by +500 ppm from 60 s to 120 s, and gives
# the rate of CLOCK_MONOTONIC and of the raw clock against the PTP clock before, during, and after.
# It restores the frequency, and chrony starts again. For the wrong implementation of R115, run the
# same command in a scratch copy where both `CLOCK_MONOTONIC_RAW` constants of src/clock (native.rs
# and measured/ptp.rs) are 1, CLOCK_MONOTONIC: the publisher misses its checks at the change, and
# the rate of its clock moves by about 500 ppm, far beyond ρ.
#
# 1. Turn on the PTP clock of the ENA device, and make it the preferred source of chrony, as the
#    EC2 guide for the clock gives.
# 2. For 1800 s, run one publisher, 8 readers, and the checker. At 600 s, step CLOCK_REALTIME by
#    +60 s for 5 s. At 900 s, stop the publisher for 120 s. At 1200 s, start a second publisher,
#    and at 1210 s, kill the first one.
# 3. Print the read counters of the device, the state of each publisher each minute, the readings
#    around each event, the summaries, chrony's terms, and the cost
#    of a read against one read of CLOCK_MONOTONIC_RAW, with the system calls of that run.
#
# The gate tests run as their own command on the same target: `bash -c 'cargo xtask test'`.
set -euo pipefail

seconds=1800
out="$(mktemp -d)"
model=/run/rsasync/ptp0
# The qualified floor of ρ on both host types, 3 ppm: i7i.xlarge once changed its rate by 1.5 ppm
# within 16 s (R115).
floor=3000
uname -rv
cat /sys/devices/virtual/dmi/id/product_name 2>/dev/null || true

case "${1:-}" in
suspend)
    echo "power states: $(cat /sys/power/state 2>&1)"
    dpkg -s ec2-hibinit-agent >/dev/null 2>&1 || sudo apt-get install -y -q ec2-hibinit-agent
    sudo systemctl restart hibinit-agent || true
    swapon --show
    echo "resume: $(cat /sys/power/resume 2>&1) offset $(cat /sys/power/resume_offset 2>&1)"
    cargo build --release --locked -p probe
    setsid nohup "$PWD/target/release/probe" time suspend --seconds 60 >"$HOME/suspend.json" 2>&1 </dev/null &
    pid=$!
    sleep 7
    cat "$HOME/suspend.json"
    grep -H '^clockid:' /proc/"$pid"/fdinfo/*
    exit
    ;;
suspend-result)
    cat "$HOME/suspend.json"
    grep -qx '{"expired":true,"recovered":true}' "$HOME/suspend.json"
    exit
    ;;
cost)
    cargo bench --locked --bench measured_read
    exit
    ;;
esac

# 1. The clock. The ENA driver of Linux turns it off by default.
interface="$(for path in /sys/class/net/*; do
    [ "$(basename "$(readlink -f "$path/device/driver" 2>/dev/null)")" = ena ] && basename "$path" && break
done)"
pci="pci/$(basename "$(readlink -f "/sys/class/net/$interface/device")")"
if [ ! -e /dev/ptp0 ]; then
    sudo devlink dev param set "$pci" name enable_phc value true cmode driverinit
    sudo devlink dev reload "$pci"
    for _ in $(seq 30); do [ -e /dev/ptp0 ] && break; sleep 1; done
fi
cat /sys/class/ptp/ptp0/clock_name
# The counters of the device reads: debugfs of the ENA device, as root.
counters="/sys/kernel/debug/$(basename "$(readlink -f "/sys/class/net/$interface/device")")/phc_stats"
if [ "${1:-}" = ntp ]; then
    # chrony's terms are then of the same NTP server.
    sudo rm -f /etc/chrony/conf.d/ptp.conf
else
    echo 'refclock PHC /dev/ptp0 poll 0 delay 0.000010 prefer' | sudo tee /etc/chrony/conf.d/ptp.conf >/dev/null
fi
sudo systemctl restart chrony
sleep 30
chronyc -n sources

# chrony's terms in the lines of `chronyc -c tracking` in the file $1: |offset| + root dispersion +
# root delay / 2, in nanoseconds.
chrony_terms() {
    awk -F, '{ offset = $5 < 0 ? -$5 : $5; print int((offset + $12 + $11 / 2) * 1e9) }' "$1" | sort -n |
        awk '{ value[NR] = $1 } END { print "chrony terms: p50 " value[int(NR / 2)] " ns, p99 " value[int(NR * 0.99)] " ns, max " value[NR] " ns, " NR " lines" }'
}

if [ "${1:-}" = ntp ]; then
    cargo build --release --locked -p probe
    probe="$PWD/target/release/probe"
    sudo mkdir -p /run/rsasync
    sudo "$probe" time publish --ntp 169.254.169.123:123 --model /run/rsasync/ntp --floor-ppb "$floor" \
        --seconds "$((seconds + 30))" >"$out/a.json" &
    # 16 samples measure a first rate.
    sleep 20
    sudo "$probe" time check --model /run/rsasync/ntp --writer 0 --device /dev/ptp0 --rate 2 --seconds "$seconds" \
        >"$out/check.json" &
    check=$!
    (for _ in $(seq "$seconds"); do chronyc -c tracking; sleep 1; done) >"$out/tracking.csv" &
    tracking=$!
    wait "$check" || echo "the checker ended with status $?"
    kill "$tracking" || true
    sudo pkill -f "^$probe time publish" || true
    echo "publisher, each minute:"
    cat "$out/a.json"
    grep -E '"miss"' "$out/check.json" | head -20 || true
    tail -4 "$out/check.json"
    chrony_terms "$out/tracking.csv"
    rm -rf "$out"
    exit 0
fi

if [ "${1:-}" = load ]; then
    # The floor of ρ through a change of load: AES on each CPU from 60 s to 240 s, then idle.
    cargo build --release --locked -p probe
    probe="$PWD/target/release/probe"
    sudo mkdir -p /run/rsasync
    sudo "$probe" time publish --device /dev/ptp0 --model "$model" --floor-ppb "$floor" --seconds 630 >"$out/a.json" &
    sleep 20
    sudo "$probe" time check --model "$model" --writer 0 --device /dev/ptp0 --rate 2 --seconds 600 >"$out/check.json" &
    check=$!
    sleep 60
    for _ in $(seq "$(nproc)"); do timeout 180 openssl speed -seconds 180 -evp aes-256-gcm >/dev/null 2>&1 & done
    sleep 120
    echo "load average at 180 s: $(cat /proc/loadavg)"
    wait "$check" || echo "the checker ended with status $?"
    sudo pkill -f "^$probe time publish" || true
    echo "publisher, each minute:"
    cat "$out/a.json"
    grep -E '"miss"' "$out/check.json" | head -20 || true
    tail -4 "$out/check.json"
    rm -rf "$out"
    exit 0
fi

if [ "${1:-}" = elapsed ]; then
    cargo build --release --locked -p probe
    probe="$PWD/target/release/probe"
    sudo systemctl stop chrony
    sudo mkdir -p /run/rsasync
    sudo "$probe" time publish --device /dev/ptp0 --model "$model" --floor-ppb "$floor" --seconds 300 >"$out/a.json" &
    # The kept samples fill in 16 s.
    sleep 20
    sudo "$probe" time check --model "$model" --writer 0 --device /dev/ptp0 --rate 2 --seconds 270 >"$out/check.json" &
    check=$!
    sudo "$probe" time rates --device /dev/ptp0 --seconds 240 --ppm 500 --at 60 --for 60
    wait "$check" || echo "the checker ended with status $?"
    sudo pkill -f "^$probe time publish" || true
    sleep 1
    sudo systemctl start chrony
    echo "publisher, each minute:"
    cat "$out/a.json"
    grep -E '"miss"' "$out/check.json" | head -20 || true
    tail -4 "$out/check.json"
    rm -rf "$out"
    exit 0
fi

# 2. The run. With the setup, it ends within the 60 min lease of an evidence host.
echo "device counters before: $(sudo cat "$counters" 2>&1 | tr '\n' ' ' || true)"
cargo build --release --locked -p probe
probe="$PWD/target/release/probe"
# Cargo prints the path of the benchmark binary as "Executable benches/measured_read.rs (<path>)".
bench="$(cargo bench --locked --bench measured_read --no-run 2>&1 | sed -n 's/^ *Executable benches\/measured_read.rs (\(.*\))$/\1/p')"
[ -x "$bench" ] || { echo "no benchmark binary: '$bench'"; exit 1; }
sudo mkdir -p /run/rsasync
sudo "$probe" time publish --device /dev/ptp0 --model "$model" --floor-ppb 1000 --seconds "$seconds" >"$out/a.json" &
sleep 5
first="$(pgrep -f "^$probe time publish")"
for reader in $(seq 8); do
    "$probe" time read --model "$model" --writer 0 --rate 1000 --seconds "$((seconds - 10))" >"$out/read-$reader.json" &
done
sudo "$probe" time check --model "$model" --writer 0 --device /dev/ptp0 --rate 2 --seconds "$((seconds - 10))" >"$out/check.json" &
check=$!
(for _ in $(seq "$seconds"); do chronyc -c tracking; sleep 1; done) >"$out/tracking.csv" &
tracking=$!

sleep 595
echo "step: +60 s at $(date -u +%T)"
sudo date -s "@$(($(date +%s) + 60))" >/dev/null
sleep 5
sudo date -s "@$(($(date +%s) - 60))" >/dev/null
sleep 295
echo "stop: publisher $first for 120 s at $(date -u +%T)"
sudo kill -STOP "$first"
sleep 120
# A stop of its command also stops sudo, which then cannot reap the command at its end and keeps
# the session open. Continue both.
sudo kill -CONT "$first" "$(ps -o ppid= -p "$first" | tr -d ' ')"
sleep 180
echo "second publisher at $(date -u +%T)"
sudo "$probe" time publish --device /dev/ptp0 --model "$model" --floor-ppb 1000 --seconds 1200 >"$out/b.json" &
sleep 10
echo "kill: publisher $first at $(date -u +%T)"
sudo kill -KILL "$first"
wait "$check" || echo "the checker ended with status $?"
kill "$tracking" || true
sleep 15

# 3. The results.
echo "device counters after: $(sudo cat "$counters" 2>&1 | tr '\n' ' ' || true)"
echo "publisher a, each minute:"
cat "$out/a.json"
echo "publisher b, each minute:"
cat "$out/b.json"
cat "$out"/read-*.json
grep -E '"miss"' "$out/check.json" | head -20 || true
# The readings of the checker, which started 5 s after publisher a: the step at 595 s, the stop at
# 895 s, the resume at 1015 s, and the takeover at 1205 s of the checker.
echo "the readings around each event:"
awk -F'[:,]' '/"ms"/ { ms = $2 + 0
    if ((ms >= 593000 && ms <= 606000) || (ms >= 893000 && ms <= 898500) ||
        (ms >= 1013000 && ms <= 1020000) || (ms >= 1203000 && ms <= 1212000)) print }' "$out/check.json"
tail -1 "$out/check.json"
chrony_terms "$out/tracking.csv"

# The cost of a read, with only publisher b on the host, and the system calls of one more run.
"$bench" "$model" 0
if command -v strace >/dev/null; then
    strace -c -f -o "$out/strace.txt" "$bench" "$model" 0 >/dev/null
    tail -3 "$out/strace.txt"
fi
sudo pkill -f "^$probe time publish" || true
rm -rf "$out"
