#!/bin/sh
set -eu
if [ -z "${REPORT_API_TEST_INGEST_URL:-}" ]; then
    echo "Set REPORT_API_TEST_INGEST_URL to run the HTTP ingest fixture."
    exit 77
fi

query() {
    # The SQL response uses typed JSON columns and preserves UInt64 values.
    python3 - "$1" <<'PYQUERY'
import json
import os
import sys
import urllib.request

endpoint = os.environ["REPORT_API_TEST_INGEST_URL"].rstrip("/")
headers = {"Content-Type": "application/json"}
if token := os.environ.get("REPORT_API_TEST_BEARER_TOKEN"):
    headers["Authorization"] = "Bearer " + token
request = urllib.request.Request(endpoint + "/v1/query", json.dumps({"sql": sys.argv[1]}).encode(), headers)
with urllib.request.urlopen(request, timeout=10) as response:
    result = json.load(response)
assert result["row_count"] == len(result["rows"])
for row in result["rows"]:
    print("\t".join(format(x, "g") if isinstance(x, float) and x.is_integer() else str(x) for x in row))
PYQUERY
}

expect() {
    observed=$(query "$2")
    if [ "$observed" != "$1" ]; then
        printf 'Query %s\nExpected [%s]\nObserved [%s]\n' "$2" "$1" "$observed" >&2
        exit 1
    fi
}

# Distinct arguments keep ClickHouse from sharing one UUID across expressions.
# Server time keeps the fixture inside the 90-day TTL.
run=$(query "SELECT generateUUIDv4(1), generateUUIDv4(2), generateUUIDv4(3),
    intDiv(toUnixTimestamp64Milli(now64(3)), 60000) * 60000")
read -r replay first second minute_ms <<EOF
$run
EOF
namespace="cpp-integration-$replay"
table="metrics.realtime_metric WHERE namespace = '$namespace'"
writer="$table AND service_name = 'cpp-writer'"
"$1" write "$namespace" "$minute_ms" "$replay" "$first" "$second"
expect "7" "SELECT count() FROM $writer"
expect "2" "SELECT count() FROM $writer AND metric_name = 'token-control'"
expect "1" "SELECT count() FROM $writer AND metric_name = 'zero'
    AND (host, env, tag1, tag2, tag3, tag4, tag5) = ('writer-host', 'writer-env', 'succ', 'two', 'three', 'four', 'five')
    AND (sum, count, min, p50, p99, p995, max, histogram_overflow_count) = (0, 1, 0, 1, 1, 1, 0, 0)
    AND toUnixTimestamp64Milli(timestamp) = $minute_ms + 250"
expect "1" "SELECT count() FROM $writer AND metric_name = 'overflow'
    AND (sum, min, p50, p99, p995, max, histogram_overflow_count)
    = (100000001, 100000001, 100139007, 100139007, 100139007, 100000001, 1)"
expect "$(printf 'overflow\nzero')" "SELECT metric_name FROM $writer
    AND metric_name IN ('zero', 'overflow', 'outside')
    AND timestamp >= fromUnixTimestamp64Milli($minute_ms + 200, 'UTC')
    AND timestamp < fromUnixTimestamp64Milli($minute_ms + 500, 'UTC') ORDER BY metric_name"
expect "1" "SELECT count() FROM $writer AND metric_name = 'outside'
    AND toUnixTimestamp64Milli(timestamp) = $minute_ms + 750"
expect "$(printf '200\t0.083333333\t10\t145\t500')" "SELECT sum(sum)/sum(count),
    round(sum(count)/60.0, 9), min(min), avg(p99), max(max)
    FROM $writer AND metric_name = 'request' AND tag1 = 'succ'"

live_minute=$(APP_ENV=cpp-live "$1" report "$namespace")
expect "$(printf '%s\tcpp-live\tlive\tsucc\t\t\t\t\t7\t1\t7\t7\t7\t7\t7\t0\t%s' "$(hostname)" "$live_minute")" \
    "SELECT host, env, metric_name, tag1, tag2, tag3, tag4, tag5, sum, count, min, p50, p99, p995,
    max, histogram_overflow_count, toUnixTimestamp64Milli(timestamp)
    FROM $table AND service_name = 'cpp-reporter' AND metric_name != 'window_probe'"
