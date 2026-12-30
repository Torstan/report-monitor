#!/bin/sh
set -eu
if [ -z "${REPORT_API_TEST_INGEST_URL:-}" ]; then
    echo "Set REPORT_API_TEST_INGEST_URL to run the token bucket E2E test."
    exit 77
fi

binary="$1"
namespace=$(python3 -c 'import uuid; print("cpp-tb-e2e-" + str(uuid.uuid4()))')
summary=$(APP_ENV=cpp-token-bucket-e2e "$binary" "$namespace")

python3 - "$summary" <<'PYVERIFY'
import json
import os
import sys
import urllib.request

summary = json.loads(sys.argv[1])
endpoint = os.environ["REPORT_API_TEST_INGEST_URL"].rstrip("/")
headers = {"Content-Type": "application/json"}
if token := os.environ.get("REPORT_API_TEST_BEARER_TOKEN"):
    headers["Authorization"] = "Bearer " + token


def query(sql, params):
    payload = json.dumps({"sql": sql, "params": params}).encode()
    req = urllib.request.Request(endpoint + "/v1/query", payload, headers)
    with urllib.request.urlopen(req, timeout=15) as resp:
        result = json.load(resp)
    assert result["row_count"] == len(result["rows"]), result
    return result["rows"]


ns = summary["namespace"]
m1 = summary["minute1_ms"]
m2 = summary["minute2_ms"]
target_qps = summary["target_qps"]
pinned_qps = summary["pinned_qps"]
legacy_qps = summary["legacy_qps"]

rows = query(
    """
    SELECT toUnixTimestamp64Milli(timestamp) AS ts,
           metric_name, tag1, tag2, count, sum, min, p50, p99, p995, max,
           histogram_overflow_count, env
    FROM metrics.realtime_metric
    WHERE namespace = @ns
    ORDER BY ts, metric_name, tag1, tag2
    """,
    {"ns": ns},
)
assert rows, f"no rows persisted for namespace {ns}"

timestamps = sorted({r[0] for r in rows})
assert timestamps == [m1, m2], f"expected minutes {[m1, m2]}, got {timestamps}"

# Per-row invariants and strict SDK <-> ClickHouse conservation.
total_persisted = 0
main_by_minute = {m1: {}, m2: {}}
warmup_m1_count = 0
boundary_keys = set()
boundary_count = 0
boundary_sum = 0

for ts, metric, tag1, tag2, count, total, mn, p50, p99, p995, mx, over, env in rows:
    assert env == "cpp-token-bucket-e2e", f"unexpected env {env!r}"
    assert count > 0 and mn >= 100 and over == 0, f"bad row: {metric} count={count} min={mn} over={over}"
    assert mn * count <= total <= mx * count, f"sum bounds violated on {metric}: {total} not in [{mn * count}, {mx * count}]"
    assert mn <= p50 <= p99 <= p995, f"non-monotonic percentiles on {metric}: {[mn, p50, p99, p995]}"
    assert p995 <= mx * 1.02 + 2, f"p995 exceeds HDR upper bound on {metric}: p995={p995} max={mx}"
    total_persisted += count

    if metric in ("tb_pinned", "tb_legacy"):
        main_by_minute[ts][(metric, tag1, tag2)] = (count, total, mn, p50, p99, p995, mx)
    elif metric == "warmup_dyn":
        if ts == m1:
            warmup_m1_count += count
    elif metric.startswith("boundary_dyn_"):
        boundary_keys.add(metric)
        boundary_count += count
        boundary_sum += total

expected_accepted = total_persisted + summary["dropped_partial_window_observations"]
assert summary["accepted_observations"] == expected_accepted, (
    f"conservation mismatch: accepted={summary['accepted_observations']} "
    f"!= persisted({total_persisted}) + partial({summary['dropped_partial_window_observations']})"
)

# Fixed-QPS accuracy checks (±5% tolerance on emitted and both persisted UTC minutes).
def check_within(actual, expected, tol, label):
    err = abs(actual - expected) / expected
    assert err <= tol, f"{label}: actual={actual:.2f}, expected={expected:.2f}, rel_err={err:.2%} > {tol:.0%}"
    return err

emitted_err = check_within(summary["emitted_qps"], target_qps, 0.05, "emitted_qps")

minute_qps = {}
for label, ts in (("M1", m1), ("M2", m2)):
    bucket = main_by_minute[ts]
    pinned_succ = bucket.get(("tb_pinned", "succ", ""), (0,))[0]
    pinned_fail = bucket.get(("tb_pinned", "fail", "timeout"), (0,))[0]
    legacy_succ = bucket.get(("tb_legacy", "succ", ""), (0,))[0]
    legacy_fail = bucket.get(("tb_legacy", "fail", "upstream"), (0,))[0]
    pinned_total = pinned_succ + pinned_fail
    legacy_total = legacy_succ + legacy_fail
    main_total = pinned_total + legacy_total
    qps = main_total / 60.0
    minute_qps[label] = (qps, check_within(qps, target_qps, 0.05, f"{label} persisted_qps"))
    check_within(pinned_total / 60.0, pinned_qps, 0.05, f"{label} tb_pinned_qps")
    check_within(legacy_total / 60.0, legacy_qps, 0.05, f"{label} tb_legacy_qps")
    for name, succ, total in (("tb_pinned", pinned_succ, pinned_total), ("tb_legacy", legacy_succ, legacy_total)):
        ratio = succ / total
        assert 0.88 <= ratio <= 0.92, f"{label} {name} succ ratio={ratio:.4f} outside [0.88, 0.92]"

# Cross-boundary dynamic key checks (zero tolerance).
assert warmup_m1_count > 0, "warmup_dyn missing from M1"
assert boundary_count == summary["boundary_expected_count"], (
    f"boundary_dyn count={boundary_count}, expected={summary['boundary_expected_count']}"
)
assert len(boundary_keys) == summary["boundary_expected_count"], (
    f"boundary_dyn distinct keys={len(boundary_keys)}, expected={summary['boundary_expected_count']}"
)
assert boundary_sum == summary["boundary_expected_sum"], (
    f"boundary_dyn sum={boundary_sum}, expected={summary['boundary_expected_sum']}"
)

# Print human-readable E2E statistics summary.
print("=== Token Bucket E2E Statistics ===")
print(f"namespace         : {ns}")
print(f"target_qps        : {target_qps} (tb_pinned={pinned_qps}, tb_legacy={legacy_qps})")
print(f"emitted_qps       : {summary['emitted_qps']:.1f} (rel_err={emitted_err:.2%}, active={summary['active_seconds']:.2f}s)")
print(f"M1 persisted_qps  : {minute_qps['M1'][0]:.1f} (rel_err={minute_qps['M1'][1]:.2%})")
print(f"M2 persisted_qps  : {minute_qps['M2'][0]:.1f} (rel_err={minute_qps['M2'][1]:.2%})")
print(
    f"conservation      : accepted={summary['accepted_observations']} == "
    f"persisted({total_persisted}) + partial({summary['dropped_partial_window_observations']}) [diff=0]"
)
print(
    f"drops/failures    : queue_full={summary['dropped_queue_full_observations']} "
    f"dropped_obs={summary['dropped_observations']} new_series={summary['dropped_new_series']} "
    f"batches={summary['dropped_batches']} insert_failures={summary['insert_failures']}"
)
print(
    f"cross_boundary    : warmup_dyn_M1={warmup_m1_count}, "
    f"boundary_dyn_keys={len(boundary_keys)}/{summary['boundary_expected_count']}, "
    f"boundary_dyn_sum={boundary_sum}/{summary['boundary_expected_sum']}"
)
for label, ts in (("M1", m1), ("M2", m2)):
    print(f"--- {label} (ts={ts}) ---")
    for (metric, tag1, tag2), (count, total, mn, p50, p99, p995, mx) in sorted(main_by_minute[ts].items()):
        tag_desc = f"{tag1}/{tag2}" if tag2 else tag1
        print(
            f"  {metric:10s} [{tag_desc:13s}] count={count:7d} qps={count/60.0:8.1f} "
            f"avg={total/count:8.1f}us min={mn} p50={p50} p99={p99} p995={p995} max={mx}"
        )
PYVERIFY
