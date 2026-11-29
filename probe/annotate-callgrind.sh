#!/usr/bin/env bash
# The instructions of each source line of a file, from the long run of `probe/run-callgrind.sh`.
# The probe needs line tables (`CARGO_PROFILE_RELEASE_DEBUG=line-tables-only`).
#
# Usage: annotate-callgrind.sh <result directory> <checkout> <source file in the checkout> [least count of a line]
set -euo pipefail
out="$(cd "$1" && pwd)"
checkout="$(cd "$2" && pwd)"
file="$3"
least="${4:-20000}"
docker run --rm -v "$out":/out -v "$checkout":"$checkout":ro rsasync-linux bash -c \
    "callgrind_annotate --threshold=100 --context=0 /out/cg.9.out '$checkout/$file' 2>/dev/null" \
    | awk -v least="$least" '
        /^-- line / { split($3, a, " "); line = $3 + 0; next }
        { n = $1; gsub(",", "", n); if (n ~ /^[0-9]+$/ && n + 0 >= least) print }' | cut -c1-200
