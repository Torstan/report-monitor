CREATE DATABASE IF NOT EXISTS metrics;

CREATE TABLE IF NOT EXISTS metrics.realtime_metric
(
    namespace LowCardinality(String),
    service_name LowCardinality(String),
    metric_name LowCardinality(String),
    host LowCardinality(String),
    env LowCardinality(String),
    tag1 String,
    tag2 String,
    tag3 String,
    tag4 String,
    tag5 String,
    sum Int64,
    count Int64,
    min Int64,
    p50 Int64,
    p99 Int64,
    p995 Int64,
    max Int64,
    histogram_overflow_count Int64,
    timestamp DateTime64(3, 'UTC'),
    inserted_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(timestamp)
ORDER BY
(
    namespace,
    service_name,
    metric_name,
    timestamp,
    tag1,
    tag2,
    tag3,
    tag4,
    tag5
)
TTL timestamp + INTERVAL 90 DAY DELETE
SETTINGS
    index_granularity = 8192,
    non_replicated_deduplication_window = 100000;
