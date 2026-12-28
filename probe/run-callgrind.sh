#!/usr/bin/env bash
# Counts the user-mode instructions of the probe server for each request, with Callgrind on one node of
# `aws-linux-arm64-ubuntu2604`. Run it on this Mac while the node is live, from a detached worktree of
# the commit:
#
#   CALLGRIND_EVIDENCE=<directory> CALLGRIND_TREES='base:<commit before> cand:<commit>' \
#     ~/dev-machines/dev-machine run rsasync aws-linux-arm64-ubuntu2604 --ephemeral --execute --local \
#     bash probe/run-callgrind.sh
#
# Each tree builds from `git archive` of its commit, with line tables, which change no code. For each
# tree and each cell (`CALLGRIND_CELLS`, connections:rate), the server runs two times, with a short
# and a long window of the same load, so `probe/callgrind.py` gives the difference for each request,
# with no start of the server or of its connections. `CALLGRIND_TARGET` selects another target, because a
# count needs no quiet host. The default cells give the three rates of a fit:
#
#   python3 -I probe/callgrind.py --fit <turns> <evidence>/<tree>/*
#
# Two other cells count one operation of the generic path. `udp-<mode>:<rate>` runs the receiver of
# `probe udp` in `<mode>` under Callgrind, with `<rate>` separate datagrams each second, so each
# receive has its own wake. `file:<rate>` runs `probe file` with `<rate>` reads at depth 1 for each
# second of the window. `SERVER_OPTIONS` applies to the TCP cells only.
# `SERVER_OPTIONS` gives more options of `probe server` (default `--receives multi`; an empty value gives the
# receive into a pool).
# `DUMP_INSTR=yes` keeps the count of each instruction, so `probe/callgrind.py` gives the code lines
# and pages of a request. `CALLGRIND_CACHE=yes` also models first-level instruction and data caches of
# 64 KiB and a last-level cache of 2 MiB, the sizes of one Neoverse V2 core. `CALLGRIND_LINES` names
# source files of the tree: the long window then gives `lines.<file>.txt`, the instructions of each line
# of that file with 20,000 or more.
set -euo pipefail

target="${CALLGRIND_TARGET:-aws-linux-arm64-ubuntu2604}"
evidence="${CALLGRIND_EVIDENCE:?the evidence directory}"
trees="${CALLGRIND_TREES:?the trees, as name:commit}"
cells="${CALLGRIND_CELLS:-1000:1000 1000:2500 1000:5000}"
repo="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
sim=""
[ "${CALLGRIND_CACHE:-no}" != yes ] || sim="--cache-sim=yes --I1=65536,4,64 --D1=65536,4,64 --LL=2097152,8,64"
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
on 'sudo DEBIAN_FRONTEND=noninteractive apt-get install -qq -y valgrind > /dev/null 2>&1; valgrind --version' | tee -a "$evidence/host.txt"
on 'sudo sysctl -q -w net.ipv4.tcp_tw_reuse=1 net.ipv4.ip_local_port_range="1024 65535"'

echo "== builds"
builds=""
for tree in $trees; do
    IFS=: read -r name commit <<<"$tree"
    git -C "$repo" archive "$commit" | on "rm -rf ~/t-$name && mkdir ~/t-$name && tar -C ~/t-$name -xf -"
    on "cd ~/t-$name && CARGO_PROFILE_RELEASE_DEBUG=line-tables-only cargo build --quiet --release --locked -p probe" &
    builds="$builds $!"
done
for build in $builds; do wait "$build"; done
for tree in $trees; do
    IFS=: read -r name commit <<<"$tree"
    on "echo $name $commit \$(sha256sum ~/t-$name/target/release/probe)"
done | tee "$evidence/binaries.txt"
echo "built after $(( $(date +%s) - started )) s"

# `probe/udp.py` starts this file as its probe: the receiver runs under Callgrind, and the sender
# runs as it is.
on 'cat > ~/cg-udp.py' <<'EOF'
#!/usr/bin/env python3
import json, os, runpy, shlex, sys
if sys.argv[1] == "udp":
    under = shlex.split(os.environ["CALLGRIND"]) if sys.argv[2] == "receive" else []
    os.execvp((under + [os.environ["PROBE"]])[0], under + [os.environ["PROBE"], *sys.argv[1:]])
script, mode, rate, window = sys.argv[1:]
row = dict(mode=mode, burst="1", slots=128, slot_bytes=4288, warmup=2, window=int(window), seed=1, rate=int(rate))
runpy.run_path(script)["observe"](row, sys.argv[0])
print(json.dumps(dict(requests=row["result"]["verified"], achieved=row["rate"])))
EOF
on 'chmod +x ~/cg-udp.py; [ -e ~/cg-file ] || fallocate -l 1G ~/cg-file'

for cell in $cells; do
    IFS=: read -r connections rate <<<"$cell"
    for tree in $trees; do
        IFS=: read -r name commit <<<"$tree"
        probe="\$HOME/t-$name/target/release/probe"
        callgrind="valgrind --tool=callgrind --callgrind-out-file=cg.\$window.out --dump-instr=${DUMP_INSTR:-no} $sim"
        case "$connections" in
        udp-*)
            out="cg/$name/$connections-r$rate"
            run="PROBE=$probe CALLGRIND=\"$callgrind\" python3 -I ~/cg-udp.py ~/t-$name/probe/udp.py \
                ${connections#udp-} $rate \$window > client.\$window.json"
            ;;
        file)
            out="cg/$name/file-r$rate"
            run="$callgrind $probe file --path ~/cg-file --block 4096 --size 1073741824 \
                    --count \$(($rate * window)) --seed 1 --depth 1 > file.\$window.json
                echo \"{\\\"requests\\\": \$(($rate * window)), \\\"achieved\\\": $rate}\" > client.\$window.json"
            ;;
        *)
            out="cg/$name/c$connections-r$rate"
            run="$callgrind $probe server --workers 1 --port 7000 --completions 64 \
                    ${SERVER_OPTIONS---receives multi} > server.\$window.log 2>&1 &
                vg=\$!
                for i in \$(seq 1 120); do grep -q listening server.\$window.log && break; sleep 0.5; done
                $probe client --target 127.0.0.1:7000 --connections $connections \
                    --rate $rate --workers 2 --warmup 2 --window \$window --seed 1 > client.\$window.json
                sleep 1
                kill -TERM \$vg
                wait \$vg 2> /dev/null || true"
            ;;
        esac
        echo "== $out"
        on "set -eu; ulimit -n 65536; rm -rf ~/$out; mkdir -p ~/$out; cd ~/$out
            for window in 3 9; do
                $run
                callgrind_annotate --auto=no --threshold=100 cg.\$window.out > self.\$window.txt 2> /dev/null
                callgrind_annotate --auto=no --threshold=100 --inclusive=yes cg.\$window.out > inclusive.\$window.txt 2> /dev/null
                callgrind_annotate --auto=no --threshold=100 --tree=caller cg.\$window.out > callers.\$window.txt 2> /dev/null
                sleep 1
            done
            for file in ${CALLGRIND_LINES:-}; do
                callgrind_annotate --threshold=100 --context=0 cg.9.out ~/t-$name/\$file 2> /dev/null \
                    | awk '/^-- line / { next } { n = \$1; gsub(\",\", \"\", n); if (n ~ /^[0-9]+\$/ && n + 0 >= 20000) print }' \
                    | cut -c1-200 > lines.\$(echo \$file | tr / .).txt
            done
            [ ${DUMP_INSTR:-no} = yes ] || rm -f cg.3.out cg.9.out
            tail -c 300 client.9.json"
        mkdir -p "$evidence/${out#cg/}"
        on "tar -C ~/$out -cf - ." | tar -C "$evidence/${out#cg/}" -xf -
    done
done
echo "windows ended after $(( $(date +%s) - started )) s"
