#!/usr/bin/env bash
# Compare the benchmarks of a base revision with the working tree, noise-aware.
#
# usage: scripts/bench-compare.sh BASE [ROUNDS]
#
# Builds a test binary for BASE (with the current wal_bench_test.go laid over
# it, so both sides run identical benchmark code) and one for the working
# tree, runs them interleaved (base, head, base, head, ...) for ROUNDS rounds
# and compares the results with benchstat. Interleaving spreads drift (thermal
# state, page cache, other load) evenly over both sides.
#
# The append, truncate and compact benchmarks are bound by fsync latency: only
# compare them within one interleaved run on one machine, and keep the machine
# otherwise idle. The target platform is Linux.
#
# Environment: BENCH (regexp, default "."), BENCHTIME (default "1s"), COUNT
# (runs per binary per round, default 1).
set -euo pipefail

BASE=${1:?usage: bench-compare.sh BASE [ROUNDS]}
ROUNDS=${2:-8}
BENCH=${BENCH:-.}
BENCHTIME=${BENCHTIME:-1s}
COUNT=${COUNT:-1}
BENCHSTAT=golang.org/x/perf/cmd/benchstat@v0.0.0-20261117185222-4febdb082b2c

repo=$(git rev-parse --show-toplevel)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/tinywal-bench.XXXXXX")
base_dir=$tmp/base

cleanup() {
	git -C "$repo" worktree remove --force "$base_dir" >/dev/null 2>&1 || true
	git -C "$repo" worktree prune
	rm -rf "$tmp"
}
trap cleanup EXIT

git -C "$repo" worktree add --detach "$base_dir" "$BASE" >/dev/null
cp "$repo/wal_bench_test.go" "$base_dir/wal_bench_test.go"

echo "building base ($BASE) and head (working tree)..." >&2
(cd "$base_dir" && go test -c -o "$tmp/base.test" .)
(cd "$repo" && go test -c -o "$tmp/head.test" .)

run() { # run NAME DIR
	(cd "$2" && "$tmp/$1.test" -test.run '^$' -test.bench "$BENCH" \
		-test.benchtime "$BENCHTIME" -test.count "$COUNT" -test.benchmem) >>"$tmp/$1.txt"
}

for round in $(seq "$ROUNDS"); do
	echo "round $round/$ROUNDS" >&2
	run base "$base_dir"
	run head "$repo"
done

cd "$tmp"
go run "$BENCHSTAT" base=base.txt head=head.txt
