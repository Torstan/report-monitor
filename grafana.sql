-- Weighted average latency for successful requests, milliseconds.
SELECT
    timestamp AS time,
    sum(sum) / nullIf(sum(count), 0) / 1000.0 AS avg_latency_ms
FROM metrics.realtime_metric
WHERE $__timeFilter_ms(timestamp)
  AND namespace = 'service'
  AND service_name = 'test-report-server'
  AND metric_name = 'user_req'
  AND tag1 = 'succ'
GROUP BY timestamp
ORDER BY timestamp;

-- QPS by result; persisted windows use a nominal 60-second denominator.
SELECT
    timestamp AS time,
    tag1 AS result,
    sum(count) / 60.0 AS qps
FROM metrics.realtime_metric
WHERE $__timeFilter_ms(timestamp)
  AND namespace = 'service'
  AND service_name = 'test-report-server'
  AND metric_name = 'user_req'
  AND tag1 IN ('succ', 'fail')
GROUP BY timestamp, tag1
ORDER BY timestamp, tag1;

-- Latency curves. Instance percentile columns are arithmetic means,
-- not percentiles merged from raw observations.
SELECT
    timestamp AS time,
    min(min) / 1000.0 AS min_ms,
    sum(sum) / nullIf(sum(count), 0) / 1000.0 AS avg_ms,
    avg(p50) / 1000.0 AS avg_instance_p50_ms,
    avg(p99) / 1000.0 AS avg_instance_p99_ms,
    avg(p995) / 1000.0 AS avg_instance_p995_ms,
    max(max) / 1000.0 AS max_ms
FROM metrics.realtime_metric
WHERE $__timeFilter_ms(timestamp)
  AND namespace = 'service'
  AND service_name = 'test-report-server'
  AND metric_name = 'user_req'
  AND tag1 = 'succ'
GROUP BY timestamp
ORDER BY timestamp;

-- Failure QPS by the caller-defined error-type tag.
SELECT
    timestamp AS time,
    tag2 AS error_type,
    sum(count) / 60.0 AS failure_qps
FROM metrics.realtime_metric
WHERE $__timeFilter_ms(timestamp)
  AND namespace = 'service'
  AND service_name = 'test-report-server'
  AND metric_name = 'user_req'
  AND tag1 = 'fail'
GROUP BY timestamp, tag2
ORDER BY timestamp, tag2;
