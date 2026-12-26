#!/usr/bin/env bash
# The performance guard of a change: two or more trees of the checkout, each built from
# `git archive` of its commit, on a loopback echo of one node of `aws-linux-arm64-ubuntu2604`. Run
# it on this Mac while the node is live, from a detached worktree of the commit:
#
#   GUARD_EVIDENCE=<directory> GUARD_TREES='base:<commit before> cand:<commit>' \
#     GUARD_ORDER='base cand cand base' ~/dev-machines/dev-machine run rsasync \
#     aws-linux-arm64-ubuntu2604 --ephemeral --execute --local bash probe/run-guard.sh
#
# Each cell runs the trees in the order of `GUARD_ORDER`. The server runs on CPUs 0-3, the client
# (8 workers, the build of the first tree) on CPUs 4-11, and perf on CPUs 14-15. `GUARD_PERF`
# selects the counters of each window (`stat`, the default), a profile of the user cycles by
# symbol (`record`), or by symbol and line, from builds with line tables (`lines`). `calls` builds
# each tree with frame pointers and gives the cost of each symbol with its callees, down to 0.1%.
# In those modes, the count follows the profile in each window, so a window is 20 s
# (`GUARD_WINDOW`), and else 10 s.
# `GUARD_REPORT` replaces the options of `perf report`, for example the callers of each symbol:
# `--no-children -g caller,0.5,callee --percent-limit 2`.
# `GUARD_ANNOTATE` gives symbols, separated by `;`, whose instructions each profile annotates.
# The task clock, the context switches, and the system calls of each window count the server alone,
# with software counters. The hardware counters count the server alone on bare metal, and the CPUs
# of the server as a whole on a VM: there the guest programs the counters of a thread at each switch
# of the thread, each access to the PMU traps to the hypervisor, and four counters of each thread
# tripled the task clock of each echo on c8g.4xlarge (R428). A profile of a VM samples each thread,
# so the p99 of its window has that cost too.
# `GUARD_EVENTS` replaces the hardware counters, for example with the stalls of the front end and
# the back end. On the c8g.4xlarge guest, perf multiplexed each event of the core already with 4 of
# them (2026-11-30). `GUARD_SAMPLE` replaces the event of the profile, for example
# `l1i_cache_refill:u` for the refills of each symbol.
#
# Each tree links its hot functions first, so the guard compares code and not where the link puts
# it: one tree moved 3.4% between four layouts of its link (R418). A third field `plain` keeps the
# link as it is, and `aligned` puts each function at 64 bytes, for a study of the layout.
# `probe/compare-guard.py` gives the numbers. For --r429, use GUARD_EVENTS=instructions:u,instructions:k
# and GUARD_TREES='local:<rev> movable:<rev> tokio:-'. Repeat 'local movable tokio tokio movable local'
# twice in GUARD_ORDER. Each comparison then covers eight windows without multiplexing on c8g.
#
# A tree named `tokio`, with no commit (`tokio:-`), is a Tokio echo server on one work-stealing
# runtime with the workers of the cell, and with the stalls of `--stall`: the rival of the movable
# echo (R537). The script builds it outside the repository, as `probe/run-pair.sh` builds its
# Tokio server. Put another tree first: the first tree builds the client.
#
# `GUARD_ECHO=movable` serves the echo from movable workers: the workers of each cell are movable
# workers, and no local worker runs. With it, a cell `<connections>:<rate>:<workers>:<micros>:<every>`
# holds the worker of each echo task for `micros` before every `every`-th response (R425), so one
# session can run a cell with stalls and a cell without them (R519). A tree named `movable` serves
# the movable echo in each session, and a tree named `plain` serves from local tasks with movable
# streams, so trees of one commit, `base`, `plain`, and `movable`, give the cost of the path of a
# movable operation and of the pool against the local echo (R538). A tree named `files` serves the
# local echo with registered files (`--files registered`), so `base` and `files` of one commit give
# the cost of the plain descriptors (R429). `GUARD_BACKEND` (`io_uring` or `epoll`) gives each
# rsasync tree that backend (R428).
#
# The sixth field of `<connections>:<rate>:<workers>:<micros>:<every>:<requests>` sets `--per-stream`.
# The client reconnects after that many requests. It can connect before the next scheduled send.
# Use `probe client --connect-burst N` to time the handshake and close (R616).
# The cell `1000:50000:4:::5` gives 10,000 connections each second with no stall.
#
# `GUARD_TARGET` selects another target of 16 vCPUs, for example `aws-linux-x64-ubuntu2604`.
# `GUARD_RECEIVES` gives the receives of the local echo (`multi` when absent): `pool` receives into a
# buffer of the task, as the movable echo does.
set -euo pipefail

target="${GUARD_TARGET:-aws-linux-arm64-ubuntu2604}"
evidence="${GUARD_EVIDENCE:?the evidence directory}"
# Each tree is a name and a commit; each is built from `git archive`.
trees="${GUARD_TREES:?the trees, as name:commit}"
repo="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
perf="${GUARD_PERF:-stat}"
# Start one second inside the client window. Allow eight seconds for each counter run.
# CONNECT_TIME in probe/src/client.rs reserves three seconds before warmup.
warmup=4
sample_start=$((3 + warmup + 1))
seconds="${GUARD_WINDOW:-$([ "$perf" = stat ] && echo 10 || echo 20)}"
minimum=10
[ "$perf" = stat ] || minimum=20
[ "$seconds" -ge "$minimum" ] || { echo "GUARD_WINDOW needs at least $minimum seconds" >&2; exit 1; }
cells="${GUARD_CELLS:-10000:100000:4 1000:100000:1}"
order="${GUARD_ORDER:?the order of the trees in each cell}"
# `GUARD_FEATURES=waits` builds each tree with the ready waits of `probe/src/waits.rs`, which the
# server prints each second: its log keeps the last line.
features="${GUARD_FEATURES:+--features $GUARD_FEATURES}"
# The CPUs of the server. Its workers pin to the first of them. `0-3,12` gives the threads of the
# runtime that are not workers, such as the monitor of the pool, a CPU of their own.
server_cpus="${GUARD_SERVER_CPUS:-0-3}"
started="$(date +%s)"

host="$(~/dev-machines/dev-machine nodes rsasync "$target" --live | sed -n 's/^[0-9][0-9]*=//p' | sed -n 1p)"
[ -n "$host" ] || { echo "the target has no live node" >&2; exit 1; }
on() {
    ~/dev-machines/ssh-bin/ssh "ubuntu@$host" "PATH=\$HOME/.cargo/bin:\$PATH; $1"
}

mkdir -p "$evidence"
if [ -e "$evidence/plan.txt" ]; then echo "use a new evidence directory" >&2; exit 1; fi
printf '%s\n' "$cells" "$order" "$perf" "$seconds" > "$evidence/plan.txt"
echo "== host"
on 'uname -rv; nproc; lscpu | grep -m1 "Model name"' | tee "$evidence/host.txt"
on 'cloud-init status --wait > /dev/null 2>&1 || true; sudo systemctl stop apt-daily.timer apt-daily-upgrade.timer unattended-upgrades > /dev/null 2>&1 || true'
on 'sudo DEBIAN_FRONTEND=noninteractive apt-get install -qq -y linux-tools-aws > /dev/null 2>&1; sudo perf stat -e instructions:u -- true 2>&1 | grep -E "instructions|supported"' \
    | tee "$evidence/perf-check.txt"
# Allow the whole connection burst before warmup. Both listeners use the kernel limit.
on 'sudo sysctl -q -w net.core.somaxconn=65535 net.ipv4.tcp_tw_reuse=1 net.ipv4.ip_local_port_range="1024 65535"'
extra="$(on "sudo perf list 2>/dev/null | grep -owE 'l1i_cache_refill|l1d_cache_refill|l2d_cache_refill|br_mis_pred_retired' | sort -u" | sed 's/$/:u/' | paste -sd, -)"
events="${GUARD_EVENTS:-cycles:u,instructions:u,cycles:k,instructions:k${extra:+,$extra}}"
software=task-clock,context-switches,raw_syscalls:sys_enter
scope="-p \$(cat /tmp/server.pid)"
virtual="$(on 'systemd-detect-virt || true')"
[ "$virtual" = none ] || scope="-C $server_cpus"
echo "events: $software of the server, and $events of $scope ($virtual)" | tee "$evidence/events.txt"

# The Tokio echo of the tree `tokio`, with the toolchain of the first tree.
build_tokio() {
    on "mkdir -p ~/tokio-echo/src && cp ~/t-$first/rust-toolchain.toml ~/tokio-echo/ && cat > ~/tokio-echo/Cargo.toml" <<'EOF'
[package]
name = "tokio-echo"
version = "0.0.0"
edition = "2024"

[dependencies]
tokio = { version = "=1.54.1", features = ["io-util", "net", "rt-multi-thread"] }

[profile.release]
codegen-units = 1
EOF
    on "cat > ~/tokio-echo/src/main.rs" <<'EOF'
//! A Tokio echo server on one work-stealing runtime of `workers` threads, with one task for each
//! connection, as the movable echo of `probe server --echo movable`. Before every `every`-th
//! response of a connection, from the count of its accept, it holds its worker for `micros`.
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn main() {
    let mut arguments = std::env::args().skip(1).map(|argument| argument.parse::<u64>().unwrap());
    let (workers, port, micros, every) = (
        arguments.next().unwrap(),
        arguments.next().unwrap(),
        arguments.next().unwrap(),
        arguments.next().unwrap(),
    );
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers as usize)
        .enable_io()
        .build()
        .unwrap();
    runtime.block_on(async move {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_reuseaddr(true).unwrap();
        socket.bind(([0, 0, 0, 0], port as u16).into()).unwrap();
        let listener = socket.listen(i32::MAX as u32).unwrap();
        println!("listening on 0.0.0.0:{port}");
        let mut accepted = 0_u64;
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.set_nodelay(true).unwrap();
            let mut responses = accepted;
            accepted += 1;
            tokio::spawn(async move {
                let mut buffer = vec![0_u8; 16 << 10];
                loop {
                    let count = match stream.read(&mut buffer).await {
                        Ok(0) | Err(_) => return,
                        Ok(count) => count,
                    };
                    responses += 1;
                    if every > 0 && responses % every == 0 {
                        let end = Instant::now() + Duration::from_micros(micros);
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
    });
}
EOF
    on "cd ~/tokio-echo && cargo generate-lockfile --quiet && cargo build --quiet --release --locked"
}

echo "== builds"
builds=""
first=""
for tree in $trees; do
    # A third field `aligned` builds with each function at 64 bytes, and `plain` keeps the link.
    # Each other tree is relinked with its hot functions first, below.
    IFS=: read -r name commit layout <<<"$tree"
    first="${first:-$name}"
    flags=""
    [ "$layout" = aligned ] && flags="-C llvm-args=-align-all-functions=6"
    [ "$perf" = calls ] && flags="$flags -C force-frame-pointers=yes"
    # Line tables change no code, so the windows of `lines` count the same binaries.
    debug=""
    [ "$perf" = lines ] && debug="CARGO_PROFILE_RELEASE_DEBUG=line-tables-only"
    if [ "$name" = tokio ]; then
        build_tokio &
        builds="$builds $!"
        continue
    fi
    # A tree of the commit and the layout of an earlier tree, such as `plain` beside `movable`,
    # shares its build. The relinks below run one at a time, and each copies its binary out.
    shared="$(for other in $trees; do
        IFS=: read -r other_name other_commit other_layout <<<"$other"
        [ "$other_name" = "$name" ] && break
        [ "$other_name" != tokio ] && [ "$other_commit:$other_layout" = "$commit:$layout" ] && echo "$other_name" && break
    done)"
    if [ -n "$shared" ]; then
        on "rm -rf ~/t-$name && ln -s t-$shared ~/t-$name"
        continue
    fi
    git -C "$repo" archive "$commit" | on "rm -rf ~/t-$name && mkdir ~/t-$name && tar -C ~/t-$name -xf -"
    on "cd ~/t-$name && $debug RUSTFLAGS='$flags' cargo build --quiet --release --locked -p probe $features" &
    builds="$builds $!"
done
for build in $builds; do wait "$build"; done
for tree in $trees; do
    IFS=: read -r name commit layout <<<"$tree"
    built="t-$name/target/release/probe"
    [ "$name" = tokio ] && built="tokio-echo/target/release/tokio-echo"
    on "mkdir -p ~/bin && cp ~/$built ~/bin/$name && echo $name $commit ${layout:-unordered} \$(sha256sum ~/bin/$name)"
done | tee "$evidence/binaries.txt"
echo "built after $(( $(date +%s) - started )) s"

serve() { # binary, workers, stall
    local workers="--workers $2 --receives ${GUARD_RECEIVES:-multi}"
    { [ "${GUARD_ECHO:-local}" = movable ] || [ "$1" = movable ]; } && workers="--workers 0 --movable $2 --echo movable${3:+ --stall $3}"
    [ "$1" = plain ] && workers="--workers $2 --echo plain"
    [ "$1" = files ] && workers="$workers --files registered"
    local command="server $workers --port 7000 --completions 64${GUARD_BACKEND:+ --backend $GUARD_BACKEND}"
    [ "$1" = tokio ] && command="$2 7000 ${3:-0:0}" && command="${command%:*} ${command##*:}"
    on "ulimit -n 65536; nohup taskset -c $server_cpus ~/bin/$1 $command > /tmp/server.log 2>&1 & echo \$! > /tmp/server.pid
        for i in \$(seq 1 100); do grep -q listening /tmp/server.log && break; sleep 0.1; done
        grep -q listening /tmp/server.log"
}
client_command() { # connections, rate, requests of each stream
    echo "exec taskset -c 4-11 ~/bin/$first client --target 127.0.0.1:7000 --connections $1 --rate $2 --workers 8 --warmup $warmup --window $seconds --seed 1${3:+ --per-stream $3}"
}
# `GUARD_BUSY=1` runs a spin of the idle class on each CPU of the server in each window, so no CPU of
# the server halts. On a VM, the change of the task clock against a session without it is the cost
# of the halts and their wakes, which the counters of the guest do not see (R428). The spin yields
# at each step: under lazy preemption (Linux 6.13), a spin with no system call keeps its CPU from a
# woken thread until the next tick, and the p99 of each echo rose from 0.1 to 0.9 ms.
busy() { # start or stop
    [ -n "${GUARD_BUSY:-}" ] || return 0
    if [ "$1" = start ]; then
        on "for _ in \$(seq \$(taskset -c $server_cpus nproc)); do
                nohup chrt -i 0 taskset -c $server_cpus python3 -c 'import os; any(os.sched_yield() for _ in iter(int, 1))' > /dev/null 2>&1 < /dev/null &
                echo \$! >> /tmp/busy.pids
            done"
    else
        on 'kill $(cat /tmp/busy.pids); rm /tmp/busy.pids'
    fi
}

# The hot functions of a tree are the user symbols of 0.05% or more in a profile of its build at
# 1,000 connections, and `lld` links them first.
for tree in $trees; do
    IFS=: read -r name commit layout <<<"$tree"
    [ -z "$layout" ] && [ "$name" != tokio ] || continue
    serve "$name" 1
    on "ulimit -n 65536; $(client_command 1000 100000)" > /dev/null &
    client=$!
    sleep 5
    on "sudo perf record -q -e instructions:u -F 4999 -o /tmp/order.data -p \$(cat /tmp/server.pid) -- sleep 6 > /dev/null 2>&1
        sudo perf report -q -i /tmp/order.data --stdio --no-children --no-demangle --sort symbol --percent-limit 0.05 2>/dev/null \
            | sed -n 's/.*\[\.\] \([^ ]*\).*/\1/p' > ~/t-$name/order.txt"
    wait "$client"
    on 'kill -TERM $(cat /tmp/server.pid); sleep 2'
    # The relink keeps the line tables of `lines`, so it rebuilds only the probe crate.
    debug=""
    [ "$perf" = lines ] && debug="CARGO_PROFILE_RELEASE_DEBUG=line-tables-only"
    # The flags of the build, so that the relink rebuilds no dependency.
    flags=""
    [ "$perf" = calls ] && flags="-C force-frame-pointers=yes"
    on "cd ~/t-$name && lld=\$(rustc --print sysroot)/lib/rustlib/\$(rustc -vV | sed -n 's/^host: //p')/bin/gcc-ld \
        && $debug RUSTFLAGS='$flags' cargo rustc --quiet --release --locked -p probe --bin probe $features -- -C link-arg=-fuse-ld=lld -C link-arg=-B\$lld \
            -C link-arg=-Wl,--symbol-ordering-file=\$HOME/t-$name/order.txt -C link-arg=-Wl,--no-warn-symbol-ordering \
        && cp target/release/probe ~/bin/$name && echo $name $commit ordered \$(wc -l < order.txt) symbols \$(sha256sum ~/bin/$name)"
done | tee -a "$evidence/binaries.txt"

# On a VM, the hardware counters count each process on the CPUs of the server. `dev-machine` logs in each
# 30 s, and one login there raised the user instructions of a window by up to 19% (R643). So each process
# of the host moves beside perf, and its children inherit that. Only `taskset` gives the other CPUs.
on 'for pid in $(ps --ppid 2 -p 2 --deselect -o pid=); do sudo taskset -apc 12-15 $pid; done > /dev/null 2>&1 || true'
for cell in $cells; do
    IFS=: read -r connections rate workers micros every per <<<"$cell"
    stall="${micros:+$micros:$every}"
    window=0
    for tree in $order; do
        window=$((window + 1))
        name="c$connections-r$rate${micros:+-s${micros}x$every}${per:+-n$per}-w$window-$tree"
        echo "== $name"
        busy start
        serve "$tree" "$workers" "$stall"
        profile=""
        if [ "$perf" != stat ]; then
            # The user cycles of each symbol, or of each line, of the server, for the attribution
            # of a difference.
            sort=symbol
            [ "$perf" = lines ] && sort=symbol,srcline
            record="" report="--no-children --percent-limit 0.2"
            [ "$perf" = calls ] && record="-g" report="--children -g none --percent-limit 0.1"
            report="${GUARD_REPORT:-$report}"
            profile="sudo taskset -c 14-15 perf record -q $record -e ${GUARD_SAMPLE:-cycles:u} -F 4999 -o /tmp/$name.data -p \$(cat /tmp/server.pid) -- sleep 8"
        fi
        # Start both processes on the host. SSH and the profile report can take longer
        # than the margin between the last sample and the end of the window.
        on "set -e
            ulimit -n 65536
            start=\$(date +%s%N)
            ($(client_command "$connections" "$rate" "$per")) > /tmp/client.json &
            client=\$!
            sleep $sample_start
            $profile
            [ \$((\$(date +%s%N) - start)) -ge $(((3 + warmup) * 1000000000)) ] || { echo 'counters before warmup ended' >&2; exit 1; }
            sudo taskset -c 14-15 perf stat -x, -e $software -p \$(cat /tmp/server.pid) -- sleep 8 2>&1 &
            software_pid=\$!
            sudo taskset -c 14-15 perf stat -x, -e $events $scope -- sleep 8 2>&1
            wait \$software_pid
            [ \$((\$(date +%s%N) - start)) -le $(((3 + warmup + seconds) * 1000000000)) ] || { echo 'counters after window ended' >&2; exit 1; }
            if ! wait \$client; then
                tail -20 /tmp/server.log >&2
                exit 1
            fi
            kill -TERM \$(cat /tmp/server.pid)" > "$evidence/$name.perf.csv"
        on 'cat /tmp/client.json' > "$evidence/$name.client.json"
        on 'sleep 2; tail -3 /tmp/server.log' > "$evidence/$name.server.log"
        busy stop
        if [ "$perf" != stat ]; then
            on "sudo perf report -q -i /tmp/$name.data --stdio $report --sort $sort" > "$evidence/$name.symbols.txt"
            # The instructions of each symbol of `GUARD_ANNOTATE` (separated by `;`), with their share.
            IFS=';' read -ra annotated <<<"${GUARD_ANNOTATE:-}"
            for symbol in "${annotated[@]}"; do
                on "sudo perf annotate -q -i /tmp/$name.data --stdio --symbol='$symbol' 2>/dev/null | grep -v '^\s*0.00 *:' | head -120" >> "$evidence/$name.annotate.txt"
            done
        fi
        tail -c 300 "$evidence/$name.client.json"; echo
    done
done
echo "windows ended after $(( $(date +%s) - started )) s" | tee "$evidence/complete.txt"
