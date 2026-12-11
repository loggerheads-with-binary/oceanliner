#!/usr/bin/env bash
# Run the comparative benchmarks in Docker and export results + charts into ./benchmarks
#   scripts/bench.sh            full run (~12 min)
#   scripts/bench.sh --quick    smoke run
set -euo pipefail
cd "$(dirname "$0")/.."
NAME=oceanliner-bench
docker rm -f "$NAME" >/dev/null 2>&1 || true
docker compose build bench
ARGS=("sh" "-c" "python -m bench.compare --out /out ${*:-} && python -m bench.charts /out/results.json /out/charts && python -m bench.tables /out/results.json /out/RESULTS.md")
docker compose run --name "$NAME" bench "${ARGS[@]}"
mkdir -p benchmarks
# Stream as tar instead of `docker cp <dir> <dest>`: the latter tries to chmod, which fails on exFAT/NTFS-style volumes.
docker cp "$NAME":/out/. - | tar xf - -C benchmarks -m -o
test -s benchmarks/results.json -a -s benchmarks/RESULTS.md -a -d benchmarks/charts   # only then drop the container
docker rm "$NAME" >/dev/null
docker compose down >/dev/null
echo "exported -> benchmarks/ (results.json, RESULTS.md, charts/)"
