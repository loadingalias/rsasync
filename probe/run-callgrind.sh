#!/usr/bin/env bash
# Counts the user-mode instructions of the probe server for each request, with Callgrind in the
# Docker image `rsasync-linux` of `probe/Dockerfile`, on this Mac. It runs the server two times,
# with a short and a long window of the same load, and `probe/callgrind.py` gives the difference
# for each request, so the start of the server and of its connections is not in the result.
#
# Usage: run-callgrind.sh <directory of the probe binary> <result directory> <connections> <rate> [cache]
# With `cache`, Callgrind also models first-level instruction and data caches of 64 KiB and a last-level cache of
# 2 MiB, the sizes of one Neoverse V2 core.
set -euo pipefail
bin="$(cd "$1" && pwd)"
mkdir -p "$2"
out="$(cd "$2" && pwd)"
connections="$3"
rate="$4"
cache="${5:-}"
sim=""
[ "$cache" != cache ] || sim="--cache-sim=yes --I1=65536,4,64 --D1=65536,4,64 --LL=2097152,8,64"
# `SERVER_OPTIONS` gives more options of `probe server`, for example `--receives multi`.
# `DUMP_INSTR=yes` keeps the count of each instruction, for `probe/annotate-callgrind.sh`.
docker run --rm --security-opt seccomp=unconfined -v "$bin":/t:ro -v "$out":/out -e SIM="$sim" \
    -e CONNECTIONS="$connections" -e RATE="$rate" -e SERVER="${SERVER_OPTIONS:-}" -e DUMP="${DUMP_INSTR:-no}" rsasync-linux bash -c '
set -eu
ulimit -n 65536
mkdir -p /work && cd /work
for window in 3 9; do
    valgrind --tool=callgrind --callgrind-out-file=/out/cg.$window.out --dump-instr=$DUMP $SIM \
        /t/probe server --workers 1 --port 7000 --completions 64 $SERVER > /out/server.$window.log 2>&1 &
    vg=$!
    for i in $(seq 1 120); do grep -q listening /out/server.$window.log && break; sleep 0.5; done
    /t/probe client --target 127.0.0.1:7000 --connections $CONNECTIONS --rate $RATE --workers 2 \
        --warmup 2 --window $window --seed 1 > /out/client.$window.json
    sleep 1
    kill -TERM $vg
    wait $vg 2>/dev/null || true
    callgrind_annotate --threshold=100 /out/cg.$window.out > /out/self.$window.txt 2>/dev/null
    callgrind_annotate --threshold=100 --inclusive=yes /out/cg.$window.out > /out/inclusive.$window.txt 2>/dev/null
    callgrind_annotate --threshold=100 --tree=caller /out/cg.$window.out > /out/callers.$window.txt 2>/dev/null
    sleep 1
done
cat /out/client.3.json /out/client.9.json'
