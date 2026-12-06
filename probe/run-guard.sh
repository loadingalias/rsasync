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
# symbol (`record`), or by symbol and line, from builds with line tables (`lines`). In those two
# modes, the count follows the profile in each window, so a window is 20 s (`GUARD_WINDOW`), and
# else 10 s.
# `GUARD_EVENTS` replaces the counters, for example with the stalls of the front end and the back
# end. On the c8g.4xlarge guest, perf multiplexed each event of the core already with 4 of them
# (2026-11-30). `GUARD_SAMPLE` replaces the event of the profile, for example `l1i_cache_refill:u`
# for the refills of each symbol.
#
# Each tree links its hot functions first, so the guard compares code and not where the link puts
# it: one tree moved 3.4% between four layouts of its link (R418). A third field `plain` keeps the
# link as it is, and `aligned` puts each function at 64 bytes, for a study of the layout.
# `probe/compare-guard.py` gives the numbers.
#
# `GUARD_ECHO=movable` serves the echo from movable workers: the workers of each cell are movable
# workers, and no local worker runs. With it, a cell `<connections>:<rate>:<workers>:<micros>:<every>`
# holds the worker of each echo task for `micros` before every `every`-th response (R425), so one
# session can run a cell with stalls and a cell without them (R519).
set -euo pipefail

target=aws-linux-arm64-ubuntu2604
evidence="${GUARD_EVIDENCE:?the evidence directory}"
# Each tree is a name and a commit; each is built from `git archive`.
trees="${GUARD_TREES:?the trees, as name:commit}"
repo="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
perf="${GUARD_PERF:-stat}"
# A profile takes the first 8 s of each window, and the counters the next 8 s.
seconds="${GUARD_WINDOW:-$([ "$perf" = stat ] && echo 10 || echo 20)}"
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
echo "== host"
on 'uname -rv; nproc; lscpu | grep -m1 "Model name"' | tee "$evidence/host.txt"
on 'cloud-init status --wait > /dev/null 2>&1 || true; sudo systemctl stop apt-daily.timer apt-daily-upgrade.timer unattended-upgrades > /dev/null 2>&1 || true'
on 'sudo DEBIAN_FRONTEND=noninteractive apt-get install -qq -y linux-tools-aws > /dev/null 2>&1; sudo perf stat -e instructions:u -- true 2>&1 | grep -E "instructions|supported"' \
    | tee "$evidence/perf-check.txt"
on 'sudo sysctl -q -w net.ipv4.tcp_tw_reuse=1 net.ipv4.ip_local_port_range="1024 65535"'
extra="$(on "sudo perf list 2>/dev/null | grep -owE 'l1i_cache_refill|l1d_cache_refill|l2d_cache_refill|br_mis_pred_retired' | sort -u" | sed 's/$/:u/' | paste -sd, -)"
events="${GUARD_EVENTS:-task-clock,cycles:u,instructions:u,cycles:k,instructions:k${extra:+,$extra}}"
echo "events: $events" | tee "$evidence/events.txt"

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
    # Line tables change no code, so the windows of `lines` count the same binaries.
    debug=""
    [ "$perf" = lines ] && debug="CARGO_PROFILE_RELEASE_DEBUG=line-tables-only"
    git -C "$repo" archive "$commit" | on "rm -rf ~/t-$name && mkdir ~/t-$name && tar -C ~/t-$name -xf -"
    on "cd ~/t-$name && $debug RUSTFLAGS='$flags' cargo build --quiet --release --locked -p probe $features" &
    builds="$builds $!"
done
for build in $builds; do wait "$build"; done
for tree in $trees; do
    IFS=: read -r name commit layout <<<"$tree"
    on "mkdir -p ~/bin && cp ~/t-$name/target/release/probe ~/bin/$name && echo $name $commit ${layout:-unordered} \$(sha256sum ~/bin/$name)"
done | tee "$evidence/binaries.txt"
echo "built after $(( $(date +%s) - started )) s"

serve() { # binary, workers, stall
    local workers="--workers $2 --receives multi"
    [ "${GUARD_ECHO:-local}" = movable ] && workers="--workers 0 --movable $2 --echo movable${3:+ --stall $3}"
    on "ulimit -n 65536; nohup taskset -c $server_cpus ~/bin/$1 server $workers --port 7000 --completions 64 > /tmp/server.log 2>&1 & echo \$! > /tmp/server.pid
        for i in \$(seq 1 100); do grep -q listening /tmp/server.log && break; sleep 0.1; done
        grep -q listening /tmp/server.log"
}
drive() { # connections, rate
    on "ulimit -n 65536; taskset -c 4-11 ~/bin/$first client --target 127.0.0.1:7000 --connections $1 --rate $2 --workers 8 --warmup 4 --window $seconds --seed 1"
}

# The hot functions of a tree are the user symbols of 0.05% or more in a profile of its build at
# 1,000 connections, and `lld` links them first.
for tree in $trees; do
    IFS=: read -r name commit layout <<<"$tree"
    [ -z "$layout" ] || continue
    serve "$name" 1
    drive 1000 100000 > /dev/null &
    client=$!
    sleep 5
    on "sudo perf record -q -e instructions:u -F 4999 -o /tmp/order.data -p \$(cat /tmp/server.pid) -- sleep 6 > /dev/null 2>&1
        sudo perf report -q -i /tmp/order.data --stdio --no-children --no-demangle --sort symbol --percent-limit 0.05 2>/dev/null \
            | sed -n 's/.*\[\.\] \([^ ]*\).*/\1/p' > ~/t-$name/order.txt"
    wait "$client" || true
    on 'kill -TERM $(cat /tmp/server.pid); sleep 2'
    # The relink keeps the line tables of `lines`, so it rebuilds only the probe crate.
    debug=""
    [ "$perf" = lines ] && debug="CARGO_PROFILE_RELEASE_DEBUG=line-tables-only"
    on "cd ~/t-$name && lld=\$(rustc --print sysroot)/lib/rustlib/aarch64-unknown-linux-gnu/bin/gcc-ld \
        && $debug cargo rustc --quiet --release --locked -p probe --bin probe $features -- -C link-arg=-fuse-ld=lld -C link-arg=-B\$lld \
            -C link-arg=-Wl,--symbol-ordering-file=\$HOME/t-$name/order.txt -C link-arg=-Wl,--no-warn-symbol-ordering \
        && cp target/release/probe ~/bin/$name && echo $name $commit ordered \$(wc -l < order.txt) symbols \$(sha256sum ~/bin/$name)"
done | tee -a "$evidence/binaries.txt"

for cell in $cells; do
    IFS=: read -r connections rate workers micros every <<<"$cell"
    stall="${micros:+$micros:$every}"
    window=0
    for tree in $order; do
        window=$((window + 1))
        name="c$connections-r$rate${micros:+-s${micros}x$every}-w$window-$tree"
        echo "== $name"
        serve "$tree" "$workers" "$stall"
        drive "$connections" "$rate" > "$evidence/$name.client.json" &
        client=$!
        sleep 5
        if [ "$perf" != stat ]; then
            # The user cycles of each symbol, or of each line, of the server, for the attribution
            # of a difference.
            sort=symbol
            [ "$perf" = lines ] && sort=symbol,srcline
            on "sudo taskset -c 14-15 perf record -q -e ${GUARD_SAMPLE:-cycles:u} -F 4999 -o /tmp/$name.data -p \$(cat /tmp/server.pid) -- sleep 8 > /dev/null 2>&1; sudo perf report -q -i /tmp/$name.data --stdio --no-children --sort $sort --percent-limit 0.2 2>/dev/null" > "$evidence/$name.symbols.txt"
        fi
        on "sudo taskset -c 14-15 perf stat -x, -e $events -p \$(cat /tmp/server.pid) -- sleep 8 2>&1" > "$evidence/$name.perf.csv"
        wait "$client" || echo "the client of $name failed" | tee -a "$evidence/skipped.txt"
        on 'kill -TERM $(cat /tmp/server.pid); sleep 2; tail -3 /tmp/server.log' > "$evidence/$name.server.log" || true
        tail -c 300 "$evidence/$name.client.json"; echo
    done
done
echo "windows ended after $(( $(date +%s) - started )) s"
