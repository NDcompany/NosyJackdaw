#!/usr/bin/env bash
# Release smoke test: build a frame from a file, query it, and make sure DuckDB
# works from the binary alone (nothing downloaded into the home folder).
# Usage: release-smoke.sh path/to/nosyjackdaw
set -euo pipefail
bin=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
work=$(mktemp -d)
cd "$work"
mkdir home
export HOME="$PWD/home" USERPROFILE="$PWD/home"
if command -v cygpath >/dev/null; then USERPROFILE=$(cygpath -w "$HOME"); fi
printf 'a.example\nb.example\nc.example\n' > hosts.txt
cat > job.toml <<'JOB'
id = "smoke"
owner = "CI"
question = "Does the release work?"
resource_class = "light"
uses_common_crawl = false
retention_days = 1
stages = ["frame", "dns"]
checks = ["spf"]

[frame]
source = "file"
path = "hosts.txt"
limit = 10

[schedule]
every = "monthly"
start = "2027-03-01"

[output]
dir = "results"
formats = ["parquet"]
JOB
"$bin" --version
"$bin" frame build job.toml --data-dir data
out=$("$bin" analyze query --data-dir data --dataset f=smoke/frame --sql "SELECT count(*) AS n FROM f")
echo "$out"
grep -qx '3' <<<"$(tr -d '\r' <<<"$out")" || { echo "FAIL: expected 3 rows"; exit 1; }
if [ -e "$HOME/.duckdb" ]; then echo "FAIL: DuckDB downloaded an extension:"; find "$HOME/.duckdb" -type f; exit 1; fi
echo "smoke test passed"
