#!/usr/bin/env bash
# The echo of each server on a pair of hosts. Node 1 runs the server, and node 2 runs the open-loop
# client (`probe client`). The traffic uses the private addresses of the pair, and SSH over the
# tailnet only controls the hosts. The security group of the pair must let node 2 reach TCP port
# 7000 of node 1.
#
# Run it from the checkout as the local recipe of an ephemeral pair target, for example:
#
#   DEV_MACHINE_AWS_PLACEMENT_GROUP=<cluster group> \
#     ~/dev-machines/dev-machine run rsasync aws-pair-arm64 --ephemeral --execute --local \
#     bash probe/run-pair.sh
#
# A case of `PROBE_CASES` is `<server>:<connections>:<requests/s>`. `rsasync` has four local workers
# with `Placement::Dedicated` on CPUs 0-3, and `tokio` has one `current_thread` runtime on each of
# these CPUs. `movable` has one movable worker for each CPU of the host, and `tokio-mt` has one
# work-stealing runtime with as many threads. For these two, a fourth field gives the time in µs that
# a handler holds its worker for each request: an echo alone does not show the wait behind a long
# poll (R432). This script builds the Tokio server outside the repository with the same compiler.
#
# Each of the 12 rounds (`PROBE_ROUNDS`) runs each case with a new server, and each second round turns
# the order around. A window is 4 s (`PROBE_WINDOW`) after 1 s of warm-up (`PROBE_WARMUP`). Its JSON
# line is that of the client with the CPU seconds of the host and of the server, and the context
# switches of the server. The CPU of the host is the window less the idle and iowait time of its CPUs.
# The tick samples the busy kinds of `/proc/stat`, so their sum is wrong. The end of the run gives
# Tokio / rsasync for each load, with the interval of `probe/qualification.md` for 12 rounds.
#
# With `PROBE_PROFILE=1`, the server builds with frame pointers and line tables, and one window of
# 60 s for each case has four profiles of the server, one after the other: hardware counters, system
# calls by kind, io_uring events, and `perf record` stacks by thread.
set -euo pipefail

target="${PROBE_TARGET:-aws-pair-arm64}"
port=7000
client_workers=15
cases="${PROBE_CASES:-movable:1000:100000 tokio-mt:1000:100000 movable:10000:450000 tokio-mt:10000:450000 movable:1000:160000:50 tokio-mt:1000:160000:50}"
warmup="${PROBE_WARMUP:-1}"
window="${PROBE_WINDOW:-4}"
build_env=""
[ -z "${PROBE_PROFILE:-}" ] || build_env='CARGO_PROFILE_RELEASE_DEBUG=line-tables-only RUSTFLAGS="-C force-frame-pointers=yes"'

hosts="$(~/dev-machines/dev-machine nodes rsasync "$target" --live | sed -n 's/^[0-9][0-9]*=//p')"
server="$(sed -n 1p <<<"$hosts")"
client="$(sed -n 2p <<<"$hosts")"
[ -n "$server" ] && [ -n "$client" ] || { echo "the pair has no two live nodes" >&2; exit 1; }
# Runs the command `$2` on host `$1`. A command over SSH has no login shell, so it gets the path of
# the toolchain here.
on() {
    ~/dev-machines/ssh-bin/ssh "ubuntu@$1" "PATH=\$HOME/.cargo/bin:\$PATH; $2"
}

echo "== hosts"
for host in "$server" "$client"; do
    on "$host" 'uname -rv; nproc; lscpu | grep -m1 "Model name"
        cloud-init status --wait > /dev/null 2>&1 || true
        sudo systemctl stop apt-daily.timer apt-daily-upgrade.timer unattended-upgrades > /dev/null 2>&1 || true'
done
address="$(on "$server" "ip -4 -o addr show scope global | awk '!/tailscale/ { split(\$4, a, \"/\"); print a[1]; exit }'")"
echo "server address: $address"
cpus="$(on "$server" nproc)"
# The client closes first, so each closed connection keeps its local port for 60 s (TIME_WAIT).
# A new connection can take such a port, and the range has room for each run of 10,000.
on "$client" 'sudo sysctl -q -w net.ipv4.tcp_tw_reuse=1 net.ipv4.ip_local_port_range="1024 65535"'

echo "== build"
on "$server" "cd ~/rsasync && $build_env cargo build --quiet --release --locked -p probe"
on "$client" 'cd ~/rsasync && cargo build --quiet --release --locked -p probe'
on "$server" 'cd ~/rsasync && cargo test --quiet --release --locked -p probe 2>&1 | tail -3'
on "$server" 'mkdir -p ~/tokio-echo/src && cp ~/rsasync/rust-toolchain.toml ~/tokio-echo/ && cat > ~/tokio-echo/Cargo.toml' <<'EOF'
[package]
name = "tokio-echo"
version = "0.0.0"
edition = "2024"

[dependencies]
libc = "=0.2.191"
tokio = { version = "=1.54.1", features = ["io-util", "net", "rt-multi-thread"] }

[profile.release]
codegen-units = 1
EOF
on "$server" 'cat > ~/tokio-echo/src/main.rs' <<'EOF'
//! A Tokio echo server with one task for each connection: one `current_thread` runtime on each of
//! the first `workers` CPUs, each with its own reuse-port listener, or with a third argument one
//! work-stealing runtime of `workers` threads. That argument gives the time of its handler in µs.
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::runtime::Builder;

async fn serve(port: u16, handler: Duration) {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.set_reuseport(true).unwrap();
    socket.bind(([0, 0, 0, 0], port).into()).unwrap();
    let listener = socket.listen(4096).unwrap();
    println!("listening on 0.0.0.0:{port}");
    loop {
        let (mut stream, _) = listener.accept().await.unwrap();
        stream.set_nodelay(true).unwrap();
        tokio::spawn(async move {
            let mut buffer = vec![0_u8; 16 << 10];
            loop {
                let count = match stream.read(&mut buffer).await {
                    Ok(0) | Err(_) => return,
                    Ok(count) => count,
                };
                if !handler.is_zero() {
                    let end = Instant::now() + handler;
                    while Instant::now() < end {
                        std::hint::spin_loop();
                    }
                }
                if stream.write_all(&buffer[..count]).await.is_err() {
                    return;
                }
            }
        });
    }
}

fn main() {
    let mut arguments = std::env::args().skip(1);
    let workers: usize = arguments.next().unwrap().parse().unwrap();
    let port: u16 = arguments.next().unwrap().parse().unwrap();
    if let Some(handler) = arguments.next() {
        let runtime = Builder::new_multi_thread().worker_threads(workers).enable_io().build().unwrap();
        return runtime.block_on(serve(port, Duration::from_micros(handler.parse().unwrap())));
    }
    let threads: Vec<_> = (0..workers)
        .map(|cpu| {
            std::thread::spawn(move || {
                // SAFETY: the set lives during the call, and the call changes only this thread.
                unsafe {
                    let mut set: libc::cpu_set_t = std::mem::zeroed();
                    libc::CPU_SET(cpu, &mut set);
                    assert_eq!(libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set), 0);
                }
                let runtime = Builder::new_current_thread().enable_io().build().unwrap();
                runtime.block_on(serve(port, Duration::ZERO));
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
}
EOF
on "$server" "cd ~/tokio-echo && $build_env cargo build --quiet --release && grep -A1 '^name = \"tokio\"' Cargo.lock"
[ -z "${PROBE_PROFILE:-}" ] || on "$server" 'sudo DEBIAN_FRONTEND=noninteractive apt-get install -qq -y linux-tools-aws > /dev/null 2>&1 || true'
on "$server" 'cat > ~/window.sh' <<'EOF'
# window.sh <process> <seconds before the window> <window>: the counts of the server in one window.
pid="$1"
switches() { awk '/ctxt/ { n += $2 } END { print n }' /proc/"$pid"/task/*/status; }
# The time, the idle time of the host, and the CPU time of the process.
snap() {
    read -r -a host < /proc/stat
    now="${EPOCHREALTIME/./}"
    read -r -a process < "/proc/$pid/stat"
    echo "$now $((host[4] + host[5])) $((process[13] + process[14]))"
}
sleep "$2"
switched="$(switches)"
before="$(snap)"
sleep "$3"
after="$(snap)"
echo "$before $after $(($(switches) - switched)) $(nproc) $(getconf CLK_TCK)" | awk '{
    printf "\"host_cpu_s\":%.3f,\"server_cpu_s\":%.2f,\"switches\":%d", ($4 - $1) / 1e6 * $8 - ($5 - $2) / $9, ($6 - $3) / $9, $7 }'
EOF

# Starts server `$1`, whose handler takes `$2` µs, on node 1 in place of the server before it, and
# prints its process ID.
start_server() {
    local command probe=rsasync/target/release/probe tokio=tokio-echo/target/release/tokio-echo
    case "$1" in
        rsasync) command="taskset -c 0-3 $probe server --workers 4 --port $port --completions 64" ;;
        tokio) command="taskset -c 0-3 $tokio 4 $port" ;;
        movable) command="$probe server --workers 0 --movable $cpus --echo movable --port $port --completions 64${2:+ --stall $2:1}" ;;
        tokio-mt) command="$tokio $cpus $port ${2:-0}" ;;
    esac
    on "$server" "cd ~; ulimit -n 65536
        if [ -e server.pid ]; then kill \$(cat server.pid); while kill -0 \$(cat server.pid) 2> /dev/null; do sleep 0.05; done; fi
        setsid nohup $command > server.log 2>&1 < /dev/null & echo \$! | tee server.pid
        for _ in \$(seq 100); do grep -q listening server.log && exit; sleep 0.05; done; cat server.log >&2; exit 1"
}

# The command of the client with `$1` connections at rate `$2`, `$3` s of warm-up, and a window of
# `$4` s. Its schedule starts 3 s after the client starts.
client_command() {
    echo "ulimit -n 65536; ~/rsasync/target/release/probe client --target $address:$port --connections $1 \
        --rate $2 --workers $client_workers --warmup $3 --window $4 --seed 1"
}

# One window of the server `$1`, process `$5`, with `$2` connections at rate `$3` and a handler of `$4`
# µs. Both logins come before the window.
measure() {
    local result
    on "$server" "bash ~/window.sh $5 $((3 + warmup)) $window" > /tmp/probe-window.$$ &
    result="$(on "$client" "$(client_command "$2" "$3" "$warmup" "$window")")"
    wait
    echo "{\"server\":\"$1\",\"handler_us\":${4:-0},$(cat /tmp/probe-window.$$),${result#\{}" | tee -a /tmp/probe-windows.$$
}

# Profiles the server process `$4`, of server `$1`, with `$2` connections at `$3` requests/s.
profile() {
    local kind="$1" connections="$2" rate="$3" pid="$4" record
    on "$client" "$(client_command "$connections" "$rate" 5 60)" > /tmp/probe-client.$$ &
    # The schedule starts 3 s after the client starts, and its window after 5 s more.
    sleep 9
    echo "-- counters"
    on "$server" "sudo perf stat -e task-clock,context-switches,cpu-migrations,page-faults,cycles,instructions -p $pid -- sleep 10 2>&1 | grep -E '[0-9]'"
    echo "-- system calls"
    # One descriptor for each event and each thread: more than the default limit.
    on "$server" "sudo sh -c 'ulimit -n 1048576; exec perf stat -x, -e \"syscalls:sys_enter_*\" -p $pid -- sleep 10' 2>&1 | awk -F, '\$1 + 0 > 0 { print \$1, \$3 }' | sort -rn | head -16"
    echo "-- io_uring events"
    on "$server" "sudo sh -c 'ulimit -n 1048576; exec perf stat -x, -e \"io_uring:*\" -p $pid -- sleep 10' 2>&1 | awk -F, '\$1 + 0 > 0 { print \$1, \$3 }' | sort -rn | head -16"
    echo "-- stacks"
    record="sudo perf record -q -F 499 -g -p $pid -o /tmp/perf.data -- sleep 10 > /dev/null 2>&1"
    on "$server" "$record; sudo perf report -i /tmp/perf.data --stdio --sort comm 2>/dev/null | grep -E '^ +[0-9]' | head -12"
    on "$server" "sudo perf report -i /tmp/perf.data --stdio --no-children --sort dso,symbol --percent-limit 0.4 -g none 2>/dev/null | grep -E '^ +[0-9]' | head -60"
    on "$server" "sudo perf report -i /tmp/perf.data --stdio --children --sort symbol --percent-limit 3 -g none 2>/dev/null | grep -E '^ +[0-9]' | head -40"
    wait
    cat /tmp/probe-client.$$
    rm -f /tmp/probe-client.$$
}

# The run ends its last server, so the next recipe on this pair can use the port.
trap 'rm -f /tmp/probe-window*.$$; on "$server" "kill \$(cat server.pid); rm server.pid" || true' EXIT
if [ -n "${PROBE_PROFILE:-}" ]; then
    for case in $cases; do
        IFS=: read -r kind connections rate handler <<<"$case"
        echo "== $kind, $connections connections, $rate requests/s, handler ${handler:-0} µs"
        profile "$kind" "$connections" "$rate" "$(start_server "$kind" "$handler")"
    done
    exit
fi
for _ in $(seq "${PROBE_ROUNDS:-12}"); do
    for case in $cases; do
        IFS=: read -r kind connections rate handler <<<"$case"
        measure "$kind" "$connections" "$rate" "$handler" "$(start_server "$kind" "$handler")"
    done
    cases="$(tr ' ' '\n' <<<"$cases" | tail -r | paste -sd' ' -)"
done
echo "== Tokio / rsasync"
python3 -I - /tmp/probe-windows.$$ <<'EOF'
import json, math, statistics, sys
loads = {}
for line in open(sys.argv[1]):
    window = json.loads(line)
    if window['requests'] != window['scheduled']:
        sys.exit(f'a window has missing replies: {line}')
    load = window['connections'], window['offered'], window['handler_us']
    loads.setdefault(load, {}).setdefault(window['server'], []).append(window)
# Each cost is in µs: the CPU for each reply, and the latency.
costs = {
    'host CPU': lambda window: window['host_cpu_s'] * 1e6 / window['requests'],
    'p99': lambda window: window['latency_ns']['p99'] / 1e3,
    'p99.9': lambda window: window['latency_ns']['p999'] / 1e3,
}
for load, servers in loads.items():
    for ours, rival in (('rsasync', 'tokio'), ('movable', 'tokio-mt')):
        pairs = list(zip(servers.get(rival, ()), servers.get(ours, ())))
        for name, cost in costs.items() if pairs else ():
            ratios = [math.log(cost(theirs) / cost(own)) for theirs, own in pairs]
            mean = statistics.fmean(ratios)
            # The quantile of Student for 12 pairs.
            error = 2.201 * statistics.stdev(ratios) / math.sqrt(12) if len(pairs) == 12 else math.nan
            medians = [statistics.median(map(cost, windows)) for windows in (servers[rival], servers[ours])]
            print(f'{load[0]} connections at {load[1]}/s, handler {load[2]} µs, {rival} / {ours}, {name}: {math.exp(mean):.3f}, '
                  f'95% {math.exp(mean - error):.3f} to {math.exp(mean + error):.3f}, medians {medians[0]:.4g} / {medians[1]:.4g}')
EOF
