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
# A case of `PROBE_CASES` is `<server>:<connections>:<requests/s>`. `rsasync` has one local worker with
# `Placement::Dedicated` and multishot receives on each of the first four CPUs (`PROBE_CPUS`), and `tokio` has one
# `current_thread` runtime on each of these CPUs. `movable` has one movable worker for each CPU of the
# host, and `tokio-mt` has one work-stealing runtime with as many threads. For these two, a fourth field
# gives the time in µs that a handler holds its worker for each request: an echo alone does not show the
# wait behind a long poll (R432). This script builds the Tokio server outside the repository with the
# same compiler and profile. A request has 1,024 bytes, or 16 to 4096 with `PROBE_BYTES`.
#
# `mixed` has one local worker for the echo on CPU 0 and seven movable workers on CPUs 1 to 7. Its fourth field gives
# the bursts of these seven: none, cpu, io or both (`probe server --bursts`). The network gets one queue, with its
# interrupt on CPU 0. Each other name with such a field is a server of `probe/rivals` in the commit `PROBE_RIVALS`,
# which starts as `rivals <server> <bursts> <port>` on the same CPUs. A window is valid only when each burst ended
# before the next one, so all servers did equal work (R803).
#
# With `saturate` in place of the rate, a case has two windows on one server, and it needs `PROBE_BYTES`
# or `PROBE_BURST`. In the first, each connection always has one request outstanding, which gives the rate at
# saturation. The second offers 70% of the lowest rate that a round before the first found for the cases with
# as many connections and the same handler. The server sets the limit only when its CPUs
# have no idle time (`server_idle`) and the network holds no packet back (`held_back`). Use two CPUs: four of a
# c8g.4xlarge reach its packet limit at 1.5 million requests/s of 64 bytes (R618).
#
# With `PROBE_BURST`, each connection serves one request of 16 bytes and closes, and this many connections start
# at one instant. Give a multiple of 15 bursts as the connections.
#
# Each of the 12 rounds (`PROBE_ROUNDS`) runs each case with a new server, and each second round turns
# the order around. A window is 4 s (`PROBE_WINDOW`) after 1 s of warm-up (`PROBE_WARMUP`). Its JSON
# line is that of the client with the counts of `window.py`. The CPU of the host is the window less the
# idle and iowait time of its CPUs. The tick samples the busy kinds of `/proc/stat`, so their sum is
# wrong. A login changes the tail of a window, so a window with more than 8 new processes on a host runs
# again. The host manager logs in every 30 s. A window whose client sent 1% of its requests more than 1 ms late
# also runs again: the host of the client stalled. With `PROBE_BURST`, a connection waits for the last one of its
# slot, so a slow server makes it late too, and no limit applies. The end of the run gives the medians of each
# server, and Tokio / rsasync for each load, with the interval of `probe/qualification.md` for 12 rounds.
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
bytes="${PROBE_BYTES:-}"
server_cpus="0-$((${PROBE_CPUS:-4} - 1))"
slices=
[[ "$cases" != *mixed:* ]] || slices='--slice 20'
build_env='CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1'
[ -z "${PROBE_PROFILE:-}" ] || build_env+=' CARGO_PROFILE_RELEASE_DEBUG=line-tables-only RUSTFLAGS="-C force-frame-pointers=yes"'

hosts="$(~/dev-machines/dev-machine nodes rsasync "$target" --live | sed -n 's/^[0-9][0-9]*=//p')"
server="$(sed -n 1p <<<"$hosts")"
client="$(sed -n 2p <<<"$hosts")"
[ -n "$server" ] && [ -n "$client" ] || { echo "the pair has no two live nodes" >&2; exit 1; }
files="$(mktemp -d /tmp/probe.XXXXXX)"
# Runs the command `$2` on host `$1`, over one connection for each host: a login takes time from a window. A
# command over SSH has no login shell, so it gets the path of the toolchain here.
on() {
    ~/dev-machines/ssh-bin/ssh -o ControlMaster=auto -o ControlPath="$files/%C" -o ControlPersist=10 \
        "ubuntu@$1" "PATH=\$HOME/.cargo/bin:\$PATH; $2"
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
# A new connection can take such a port after 1 ms, and the range has room for each run of 10,000.
on "$client" 'sudo sysctl -q -w net.ipv4.tcp_tw_reuse=1 net.ipv4.tcp_tw_reuse_delay=1 net.ipv4.ip_local_port_range="1024 65535"'

if [[ "$cases" == *mixed:* ]]; then
    on "$server" 'interface=$(awk "\$2 == \"00000000\" { print \$1; exit }" /proc/net/route)
        sudo systemctl stop irqbalance; sudo ethtool -L "$interface" combined 1; sleep 1
        for irq in $(ls "/sys/class/net/$interface/device/msi_irqs"); do
            echo 0 | sudo tee "/proc/irq/$irq/smp_affinity_list" > /dev/null
        done
        grep "$interface" /proc/interrupts; lscpu -e=CPU,CORE'
fi

echo "== build"
[ -z "${PROBE_RIVALS:-}" ] || git archive "$PROBE_RIVALS" probe/rivals | on "$server" "mkdir -p rivals && tar -x --strip-components 2 -C rivals
    cp rsasync/rust-toolchain.toml rivals/ && cd rivals && cargo build --quiet --release --locked"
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
for host in "$server" "$client"; do on "$host" 'cat > ~/window.py' <<'EOF'
"""window.py <instant> <seconds> <process>, or window.py <instant> <seconds> <lead> <command>...

Prints one JSON object with the counts of this host in the window of <seconds> from <instant>, in seconds since the
epoch. Both hosts follow one NTP source, so one instant starts the window on both. With a process, it adds the counts of
that server. With a command, it starts the command <lead> seconds before the window, and adds the JSON line of the command.
"""
import json, os, re, subprocess, sys, time

instant, seconds, first, *command = float(sys.argv[1]), float(sys.argv[2]), *sys.argv[3:]
tick = os.sysconf('SC_CLK_TCK')
interface = next(line.split()[0] for line in open('/proc/net/route') if line.split()[1] == '00000000')


def until(at):
    if at < time.time():
        sys.exit('the instant passed before the login')
    time.sleep(at - time.time())


def held_back():
    """The packets that passed an allowance of the instance type, which its network queued or dropped."""
    lines = subprocess.run(['ethtool', '-S', interface], capture_output=True, text=True, check=True).stdout.splitlines()
    return sum(int(line.split()[1]) for line in lines if 'allowance_exceeded' in line)


def snapshot():
    now, rows = time.time(), {line.split()[0]: line.split()[1:] for line in open('/proc/stat')}
    idle = {name: (int(row[3]) + int(row[4])) / tick for name, row in rows.items() if name.startswith('cpu')}
    return now, idle, int(rows['processes'][0])


def server(process):
    """The CPU seconds of the server and its context switches."""
    used = open(f'/proc/{process}/stat').read().rsplit(')', 1)[1].split()
    tasks = [open(f'/proc/{process}/task/{task}/status').read() for task in os.listdir(f'/proc/{process}/task')]
    switches = sum(int(line.split()[1]) for task in tasks for line in task.splitlines() if 'ctxt_switches' in line)
    return (int(used[11]) + int(used[12])) / tick, switches


def bursts():
    """The milliseconds of each burst so far."""
    return [int(time) for time in re.findall(r'burst: (\d+) ms', open('server.log').read())]


held = held_back()
if command:
    until(instant - float(first))
    client = subprocess.Popen(command, stdout=subprocess.PIPE, text=True)
until(instant)
work = None if command else server(first)
burst = None if command else len(bursts())
now, idle, processes = snapshot()
time.sleep(seconds)
later, idle_later, processes_later = snapshot()
idled = {name: idle_later[name] - idle[name] for name in idle}
counts = {'processes': processes_later - processes}
if command:
    output = client.communicate()[0]
    if client.returncode:
        sys.exit(client.returncode)
    counts = {'client_' + name: value for name, value in counts.items()} | json.loads(output)
    counts['client_held_back'] = held_back() - held
else:
    used, switches = (after - before for after, before in zip(server(first), work))
    cpus = [f'cpu{cpu}' for cpu in os.sched_getaffinity(int(first))]
    counts |= {'host_cpu_s': round((later - now) * os.cpu_count() - idled['cpu'], 3), 'server_cpu_s': round(used, 2),
               'server_idle': round(sum(idled[cpu] for cpu in cpus) / len(cpus) / (later - now), 3),
               'switches': switches, 'held_back': held_back() - held, 'burst_ms': bursts()[burst:],
               'pss_kib': int(re.search(r'Pss: +(\d+)', open(f'/proc/{first}/smaps_rollup').read())[1]),
               'tcp_pages': int(re.search(r'TCP:.* mem (\d+)', open('/proc/net/sockstat').read())[1])}
print(json.dumps(counts))
EOF
done

# Starts server `$1` with the fourth field `$2` of its case, on node 1 in place of the server before it, and
# prints its process ID.
start_server() {
    local command probe=rsasync/target/release/probe tokio=tokio-echo/target/release/tokio-echo
    case "$1" in
        rsasync) command="taskset -c $server_cpus $probe server --workers $((${server_cpus#0-} + 1)) --port $port --completions 64 --receives multi" ;;
        tokio) command="taskset -c $server_cpus $tokio $((${server_cpus#0-} + 1)) $port" ;;
        movable) command="$probe server --workers 0 --movable $cpus --echo movable --port $port --completions 64${2:+ --stall $2:1}" ;;
        tokio-mt) command="$tokio $cpus $port ${2:-0}" ;;
        mixed) command="taskset -c 0-7 $probe server --workers 1 --movable 7 --bursts $2 --port $port --completions 64 --receives multi" ;;
        *) command="taskset -c 0-7 rivals/target/release/rivals $1 $2 $port" ;;
    esac
    on "$server" "cd ~; ulimit -n 65536
        if [ -e server.pid ]; then kill \$(cat server.pid); while kill -0 \$(cat server.pid) 2> /dev/null; do sleep 0.05; done; fi
        setsid nohup $command > server.log 2>&1 < /dev/null & echo \$! | tee server.pid
        for _ in \$(seq 100); do grep -q listening server.log && exit; sleep 0.05; done; cat server.log >&2; exit 1"
}

# The command of the client with `$1` connections at rate `$2`, `$3` s of warm-up, and a window of
# `$4` s. Its schedule starts 3 s after the client starts.
client_command() {
    echo "rsasync/target/release/probe client --target $address:$port --connections $1 --rate $2 \
        --workers $client_workers --warmup $3 --window $4 --seed 1 ${bytes:+--bytes $bytes} ${PROBE_BURST:+--connect-burst $PROBE_BURST} $slices"
}

# One window of the server `$1`, process `$5`, with `$2` connections at rate `$3` and the fourth field `$4`,
# for the load `$6` of the report. A window that a login, a stall of the client or a long burst disturbed runs
# again, at most two times. It fails when none of the three is valid, and the case then has no result in this round.
measure() {
    local instant
    for _ in 1 2 3; do
        # The commands arrive on both hosts in less than a second.
        instant="$(perl -MTime::HiRes=time -e "printf '%.3f', time + 1 + 3 + $warmup")"
        on "$server" "python3 window.py $instant $window $5" > "$files/server" &
        on "$client" "ulimit -n 65536; python3 window.py $instant $window $((3 + warmup)) $(client_command "$2" "$3" "$warmup" "$window")" \
            > "$files/client" || { wait || true; continue; }
        wait "$!" || continue
        jq -cs --arg server "$1" --arg load "$6" --arg work "${4:-0}" --argjson round "$round" \
            '{server: $server, load: $load, work: $work, round: $round} + .[0] + .[1]' \
            "$files/server" "$files/client" | tee "$files/window"
        jq -e --argjson burst "${PROBE_BURST:-0}" '.processes <= 8 and .client_processes <= 8
            and ($burst > 0 or .lag_ns.p99 < 1000000) and all(.burst_ms[]; . < 200)' "$files/window" > /dev/null || continue
        cat "$files/window" >> "$files/windows"
        return
    done
    echo "$1 at $6 has no valid window in round $round" >&2
    return 1
}

# Profiles the server process `$4`, of server `$1`, with `$2` connections at `$3` requests/s.
profile() {
    local kind="$1" connections="$2" rate="$3" pid="$4" record
    on "$client" "ulimit -n 65536; $(client_command "$connections" "$rate" 5 60)" > "$files/client" &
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
    cat "$files/client"
}

# The run ends its last server, so the next recipe on this pair can use the port.
trap 'on "$server" "kill \$(cat server.pid); rm server.pid" || true; rm -r "$files"' EXIT
if [ -n "${PROBE_PROFILE:-}" ]; then
    for case in $cases; do
        IFS=: read -r kind connections rate work <<<"$case"
        echo "== $kind, $connections connections, $rate requests/s, work ${work:-0}"
        profile "$kind" "$connections" "$rate" "$(start_server "$kind" "$work")"
    done
    exit
fi
declare -A rates
for round in $(seq 0 "${PROBE_ROUNDS:-12}"); do
    for case in $cases; do
        IFS=: read -r kind connections rate work <<<"$case"
        [ "$round" != 0 ] || [ "$rate" = saturate ] || continue
        pid="$(start_server "$kind" "$work")"
        if [ "$rate" != saturate ]; then
            measure "$kind" "$connections" "$rate" "$work" "$pid" "$rate/s" || true
            continue
        fi
        measure "$kind" "$connections" saturate "$work" "$pid" saturation || continue
        load="$connections:$work"
        if [ "$round" = 0 ]; then
            found="$(jq '.achieved * 0.7 | floor' "$files/window")"
            [ "${rates[$load]:-$found}" -lt "$found" ] || rates[$load]="$found"
            continue
        fi
        measure "$kind" "$connections" "${rates[$load]}" "$work" "$pid" "${rates[$load]}/s, 70% of the lowest saturation" || true
    done
    cases="$(tr ' ' '\n' <<<"$cases" | tail -r | paste -sd' ' -)"
done
python3 -I - "$files/windows" <<'EOF'
import json, math, statistics, sys
loads = {}
for line in open(sys.argv[1]):
    window = json.loads(line)
    if window['round'] == 0:
        continue
    if window['requests'] != window['scheduled']:
        sys.exit(f'a window has missing replies: {line}')
    load = f"{window['connections']} connections at {window['load']}, work {window['work']}"
    loads.setdefault(load, {}).setdefault(window['server'], {})[window['round']] = window
# Each cost is in µs: the CPU for each reply, and the latency. At saturation, the CPU of the host gives the
# requests for each core.
costs = {
    'host CPU': lambda window: window['host_cpu_s'] * 1e6 / window['requests'],
    'p99': lambda window: window['latency_ns']['p99'] / 1e3,
    'p99.9': lambda window: window['latency_ns']['p999'] / 1e3,
}
if 'slices' in window:
    costs['p99.9 of 99% of the slices'] = lambda window: window['slices']['p999_ns']['p99'] / 1e3
for load, servers in loads.items():
    print(f'== {load}')
    for name, windows in servers.items():
        median = lambda value: statistics.median(map(value, windows.values()))
        print(f"{name}: {median(lambda window: window['achieved']):.0f} requests/s, {1e6 / median(costs['host CPU']):.0f} for each core, "
              + ''.join(f'{cost} {median(value):.2f} µs, ' for cost, value in costs.items())
              + f"idle {median(lambda window: window['server_idle']):.1%}, longest burst {max(max(window['burst_ms'], default=0) for window in windows.values())} ms, "
              f"held back {sum(window['held_back'] + window['client_held_back'] for window in windows.values())}, "
              f"PSS {median(lambda window: window['pss_kib']):.0f} KiB, TCP {median(lambda window: window['tcp_pages']):.0f} pages")
    for ours, rival in [('rsasync', 'tokio'), ('movable', 'tokio-mt')] + [('mixed', name) for name in servers if name != 'mixed']:
        own, theirs = servers.get(ours, {}), servers.get(rival, {})
        rounds = own.keys() & theirs.keys()
        for name, cost in costs.items() if rounds else ():
            ratios = [math.log(cost(theirs[at]) / cost(own[at])) for at in rounds]
            mean, interval = statistics.fmean(ratios), f'{len(rounds)} rounds'
            if len(rounds) == 12:
                # The quantile of Student for 12 pairs.
                error = 2.201 * statistics.stdev(ratios) / math.sqrt(12)
                interval = f'95% {math.exp(mean - error):.3f} to {math.exp(mean + error):.3f}'
            print(f'{rival} / {ours}, {name}: {math.exp(mean):.3f}, {interval}')
EOF
