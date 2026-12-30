# API metrics reporter

`report-api` aggregates API latency observations into timer-closed, nominal UTC
minute windows. Each SDK posts the completed rows to `http-server`, which writes
them synchronously to ClickHouse. The repository provides C++ and Rust SDKs.
Stored latency values are microseconds.
The [architecture diagram](architecture.html) shows recording, delivery and queries.

Create `metrics.realtime_metric` with the project schema and deploy the HTTP
service before configuring the HTTP base URL in each SDK. [Table definition](init.sql)
Give every metric a nonempty UTF-8 name. One invalid row rejects the whole batch.

## Performance

Both SDKs isolate application hot threads from HDR aggregation and minute-boundary
rotation using per-thread lock-free SPSC rings (256-byte producer/consumer
separation) and pre-registered `SeriesHandle` IDs (`ThreadRecorder::Record` in
C++17, `ThreadRecorder::record` in `#![forbid(unsafe_code)]` Rust). Recording on
the handle path performs **zero locks, zero heap allocations and zero syscalls**.

### Same-environment C++ vs Safe Rust

Measured strictly alternating inside the same Linux/arm64 container (Apple M5 Max
host, 18 vCPU, `clang++ 14.0.6 -O3` vs `rustc 1.100.1 --release`, unified
`SplitMix64` PRNG and `EmptyDriver` baseline; all 98 runs achieved `0` drops,
100% accepted counts and exact sum conservation):

| Benchmark | C++ (`D015`) | Safe Rust (`D016`) | Notes |
| --- | :---: | :---: | --- |
| Hot-path amortized latency (`Handle`, 1.6M calls) | **5.48 ns** | **5.88 ns** | `+0.40 ns` (`1.07×`), zero timer floor |
| 4-thread net hot-path latency (`Handle`, minus timer floor) | **5.0 ns** | **4.9 ns** | Virtually tied |
| 8-thread tail latency (`Handle`, 2M ops/s, 50 ms rotation) | P99 **167 ns**, P999 **250 ns**, P9999 **583 ns** | P99 **291 ns**, P999 **583 ns**, P9999 **1,000 ns** | Long tags; net mean `9.0 ns` vs `12.4 ns` |
| 1M QPS pure SDK net CPU — `Handle` (20 threads × 10 ms) | **2.74%** (`6.07%` total) | **3.67%** (`7.00%` total) | Of 1 core, minus `~3.3%` `EmptyDriver` (paired diff `+0.47%`) |
| 1M QPS pure SDK net CPU — `Legacy` (`Report()` / `report()`) | **7.47%** (`10.80%` total) | **9.53%** (`12.73%` total) | Reuses SPSC via thread-local key cache |
| 1M QPS core peak RSS (ingress + window + HDR) | **6.95–7.38 MiB** | **6.51–7.60 MiB** | Excludes HTTP client libraries |

### Platform highlights

- **C++ (native Apple M5 Max)**: 8-thread 2M ops/s with 50 ms rotation achieves
  **`6.0–6.2 ns`** mean, **`125 ns`** P99, **`250 ns`** P999, **`333–334 ns`**
  P9999 and **`0`** hot-path heap allocations; 4-thread same-cluster (`mlock`)
  reaches **`1.6 ns`** mean, **`42 ns`** P99 and **`542 ns`** P9999.
- **Rust (`cargo bench`, Linux/arm64 container, `#![forbid(unsafe_code)]`)**:
  `active_series_2000` **`4.4 ns/op`** (**`225.6M` ops/s**), `handle_single`
  **`5.7 ns/op`** (**`115.3M` accepted/s**), `handle_uniform` (2,000 series)
  **`7.5 ns/op`** (**`87.9M` accepted/s**) and `window_rotation_2000_series`
  **`4.93 ms`** per minute rotation (`< 0.01%` of a 60 s window).

These benchmarks measure the in-process recording, background HDR aggregation and
window-rotation pipeline (excluding HTTP and ClickHouse network I/O). See the full
methodology, hardware specs and per-round data in the
[2026-12-29 benchmark report](test/load-test-report-2026-12-29.md).

## Local load test with Grafana

Run the commands below from the `report-api` directory. The demo exposes the
HTTP service on `localhost:18180` and Grafana on `localhost:3001`.

### Start the demo services

```sh
docker compose -f test/compose.yaml up -d --build --wait
curl -fsS http://localhost:18180/readyz
```

The readiness check returns `{"status":"ok"}`. Then start a generator on the host.

<details>
<summary>Grafana reports UNKNOWN_TABLE on a reused demo volume</summary>

Check which table the demo database contains.

```sh
docker compose -f test/compose.yaml exec -T clickhouse clickhouse-client \
  --user reporter --password reporter_demo --query 'SHOW TABLES FROM metrics'
```

If `api_metrics_1m` exists and `realtime_metric` is absent, rename the old table
once to keep its rows. Run this after building the current HTTP service and
before starting a generator, with any older writers stopped.

```sh
docker compose -f test/compose.yaml exec -T clickhouse clickhouse-client \
  --user reporter --password reporter_demo \
  --query 'RENAME TABLE metrics.api_metrics_1m TO metrics.realtime_metric'
```

</details>

### Run a generator on the host

Choose one of the following commands. Each example targets 20,000 SDK calls
per second. Replace `20000` with `1000000` to target one million. Both
generators default to `http://localhost:18180` and print `actual_qps` every
10 seconds. If you configured `HTTP_AUTH_TOKEN` when starting Compose, use the
same value in the generator's shell.

**C++**. Build the Release target with CMake, a C++17 compiler, libcurl and
hdrhistogram_c installed. [C++ build requirements](#cpp)

```sh
cmake -S cpp -B cpp/build -DCMAKE_BUILD_TYPE=Release -DREPORT_API_BUILD_TESTS=ON
cmake --build cpp/build --target report_api_traffic
APP_ENV=dev-cpp ./cpp/build/report_api_traffic --qps 20000
```

**Rust**. Build the traffic example in Release mode.

```sh
(cd rust && APP_ENV=dev-rust cargo run --locked --release --example traffic -- --qps 20000)
```

### View the results

1. Keep the generator running through a complete UTC minute. The first batch
   can take up to two minutes because recording starts at the next minute boundary.
2. Open **Report API Metrics** and sign in with the local credentials
   `admin` / `admin`. Select **Last 15 minutes**. [Demo dashboard](http://localhost:3001/d/report-api)
3. Select `namespace=service`, `service_name=test-report-server` and
   `metric_name=user_req`. Set `env` to `dev-cpp` or `dev-rust`
   for the run you want to inspect. In **QPS**, add the `succ` and `fail`
   rates to get total stored QPS for that minute.

Press **Ctrl+C** in the generator terminal when finished. Stop the demo services
with the following command to keep the stored metrics and dashboards.

```sh
docker compose -f test/compose.yaml down
```

<a id="cpp"></a>
## C++

The C++17 SDK builds as the CMake static library target `report_api`. It needs
CMake 3.16+, libcurl 7.68.0 or newer, hdrhistogram_c and POSIX threads.
Set `CMAKE_PREFIX_PATH` if CMake needs the installation prefix.

With libcurl 7.68–7.83 or a build without `CURL_VERSION_THREADSAFE`, create
the first reporter while the process is single-threaded. Close all reporters
and join application threads before process exit so libcurl can perform global
cleanup safely. [libcurl initialization](https://curl.se/libcurl/c/curl_global_init.html) · [libcurl cleanup](https://curl.se/libcurl/c/curl_global_cleanup.html)

```sh
cmake -S cpp -B cpp/build
cmake --build cpp/build -j
ctest --test-dir cpp/build --output-on-failure
```

In a consuming CMake project, use `add_subdirectory(path/to/report-api/cpp report-api)`
and `target_link_libraries(my_service PRIVATE report_api)`. Set the cache option
`REPORT_API_BUILD_TESTS=OFF` for a library-only build.

To run the C++ load generator, explicitly build the `report_api_traffic` target and pass `--qps` when starting it. [Load test commands](#local-load-test-with-grafana)

```cpp
#include "report_api/reporter.h"

// At service startup, after forking and setting APP_ENV.
report_api::Config config{"service", "test-report-server",
                          {"http://localhost:18080", ""}};
std::unique_ptr<report_api::Reporter> reporter;
auto status = report_api::Reporter::Create(config, &reporter);
if (!status.ok()) return status;

// Low-latency path (zero locks, zero heap allocations, zero syscalls on hot thread):
report_api::SeriesHandle req_handle{};
status = reporter->RegisterSeries("user_req", {"succ"}, &req_handle);
if (!status.ok()) return status;

std::unique_ptr<report_api::ThreadRecorder> recorder;
status = reporter->CreateThreadRecorder(&recorder);  // Call on the producing thread.
if (!status.ok()) return status;
recorder->Record(req_handle, 12);  // Any nonnegative integer value (unit-agnostic).

// Legacy convenience path (reuses per-thread SPSC via thread-local key cache):
reporter->Report(10, "user_req", {"succ"});
auto stats = reporter->Stats();

// At service shutdown.
return reporter->Close(std::chrono::seconds(5));
```

Each reporter owns two threads. Rotation polls per-thread lock-free SPSC rings
(default `500 µs` via `Config::collector_poll_interval`, ring capacity default
`16,384` slots via `Config::spsc_ring_capacity`, 256-byte producer/consumer
cache-line separation), closes UTC windows without locking producers and hands
completed batches to the sender, which owns the libcurl connection. Application
threads can call `RegisterSeries`, `CreateThreadRecorder`, `Report`, `Stats`
and `Close` concurrently while they hold a live reporter; each `ThreadRecorder`
instance is owned by a single producing thread and retires its ring safely on
destruction.

For low-latency deployments (sub-microsecond tail targets), set
`Config::lock_ring_memory = true` (pins page-aligned ring storage with `mlock`;
fails `CreateThreadRecorder` explicitly if `RLIMIT_MEMLOCK` is insufficient, and
counts drops in `dropped_observations` without repeated allocation retries on
legacy `Report()`) and use `Config::worker_thread_init` to bind
`WorkerRole::kCollector` and `WorkerRole::kSender` onto dedicated housekeeping
CPU cores separate from isolated application cores (on Linux: `isolcpus`,
`nohz_full`, `rcu_nocbs`, IRQ migration off application cores, and `mlockall`).
Avoid placing the collector on throttled/background QoS classes, which increase
cross-cluster coherence stalls. Legacy `Report()` thread-local ring bindings are
reclaimed when the thread attaches to a newer reporter or exits; explicit
`ThreadRecorder` instances retire their rings immediately on destruction.
The HTTP base URL can include a path prefix. HTTPS verifies the server
certificate and hostname. Dial and request budgets default to five seconds.

The first `Close` stops admission and drains completed batches. A negative
timeout waits indefinitely. When its budget expires, it wakes libcurl and any
retry delay, joins both threads and returns the outstanding batch count in its
`Status`. Subsequent calls return the same result. Timed waits use elapsed time
across wall-clock corrections. With a synchronous libcurl resolver, an OS DNS
lookup can delay the join. Destruction calls `Close` with the default budget.

## Rust

Add the local crate to the application's `Cargo.toml`. The path is relative to that manifest.

```toml
[dependencies]
report-api = { path = "../report-api/rust" }
```

```rust
use report_api::{Config, HttpConfig, Reporter};
use std::{sync::Arc, time::Duration};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let reporter = Arc::new(Reporter::new(Config {
        namespace: "service".into(),
        service_name: "test-report-server".into(),
        http: HttpConfig {
            endpoint: "http://localhost:18080".into(),
            bearer_token: std::env::var("HTTP_AUTH_TOKEN").unwrap_or_default(),
            ..Default::default()
        },
        ..Default::default()
    })?);

    // Low-latency path (zero locks, zero heap allocations, zero syscalls on hot thread):
    let req_handle = reporter.register_series("user_req", ["succ"])?;
    let recorder = reporter.create_thread_recorder()?; // Call on the producing thread.
    recorder.record(req_handle, 12); // Any nonnegative integer value (unit-agnostic).

    // Legacy convenience path (reuses per-thread SPSC ring via thread-local key cache):
    reporter.report(10, "user_req", ["succ"]);
    reporter.report(300, "user_req", ["fail", "timeout"]);

    // At service shutdown, after producers stop submitting observations.
    reporter.close(Some(Duration::from_secs(5)))?;
    Ok(())
}
```

Share one reporter across the process. For low-latency hot threads, pre-register
handles once via `register_series` (`Copy + Send + Sync`) and create one
`ThreadRecorder` (`Send + !Sync`) per producing thread via
`create_thread_recorder`, then call `recorder.record(handle, value)` with zero
locks, zero heap allocations and zero syscalls. The legacy `report` method
accepts zero to five borrowed tags (or `Tags::try_from(slice)?` for dynamic
slices) and reuses the same per-thread SPSC ring through a thread-local key
cache. `stats()` includes all 18 observation and delivery fields.

The endpoint accepts an HTTP(S) base URL with an optional path prefix. IPv6 literals
use brackets, for example `http://[::1]:18080`. Rust rejects IPv6 zone identifiers
such as `[fe80::1%25eth0]` at construction. Use an address routable without a zone.
HTTPS uses the system trust store and TLS 1.2 or newer. The sender connects directly
to loopback endpoints. In `NO_PROXY`, a bare domain matches itself and its subdomains.
A leading `.` or `*.` matches subdomains only. A port restricts a rule to that port.
Set `APP_ENV` before construction.
An unset value gives an empty environment. Non-UTF-8 `APP_ENV` returns a construction
error. Zero selects the defaults of five seconds for each HTTP timeout, 2,000 active
series, ten queued batches plus one in flight, `16,384` SPSC ring slots and `500 µs`
collector polling. Use `Config::worker_thread_init` (`WorkerThreadInit::new`) to
pin `WorkerRole::Collector` and `WorkerRole::Sender` onto dedicated housekeeping
cores in low-latency deployments. The crate keeps `#![forbid(unsafe_code)]` and
pre-faults ring pages on attachment; Linux deployments needing page pinning can
call `mlockall` at process startup.

The collector and sender run on dedicated threads. Synchronous and async callers
use the same API. The first `close` sets the drain budget and joins both workers.
Pass `None` to wait indefinitely. A timeout interrupts HTTP or retry backoff,
and the error and pending gauges identify outstanding work. Concurrent and later
calls receive the first close result. Dropping an open reporter uses a five-second
budget. Call `close` explicitly to observe delivery errors. [Crate](rust/Cargo.toml) · [Delivery decision](DECISIONS.md#d013-add-a-synchronous-rust-sdk-with-a-private-delivery-runtime) · [Rust SPSC decision](DECISIONS.md#d016-adopt-per-thread-safe-rust-spsc-rings-and-series-handles)

## Runtime metadata

Each reporter snapshots the current hostname and `APP_ENV` once during
initialization. Every ClickHouse row written by that reporter includes the same
`host` and `env`. Set `APP_ENV` before constructing the reporter; when it is
unset, `env` is stored as an empty string. If hostname lookup fails, the
reporter logs the error, stores an empty `host`, and continues initialization.

`Tags` is an opaque positional array: its five values are stored as `tag1`
through `tag5`; callers define their meaning. The traffic demo uses `tag1`
for `succ`/`fail` and `tag2` for the failure type. The four fixed queries
for that workload are in [grafana.sql](grafana.sql).

## Window and aggregation semantics

Warm-up lasts until the timer opens the first UTC minute window. During warm-up
the SDK skips valid observations, leaving the accepted and partial-window drop
counters at zero. Once the first window opens, `dropped_partial_window_observations`
counts observations discarded after a missed minute, valid calls skipped while
waiting for the next window, and
observations discarded from the final partial minute at shutdown.

Both SDKs enqueue each observation into a per-thread lock-free SPSC ring bounded by
sample count. The collector polls rings periodically (default `500 µs`), admits
series up to the configured limit and updates HDR and exact totals. At a UTC
boundary, it drains each ring lock-free and rotates the completed window without
stalling producers. Both SDKs preserve enqueue order within each thread's ring.
Sum overflow counts follow each collector's addition order.

The background timer owns nominal UTC minute windows. Recording a sample
does no wall-clock read. A small timer scheduling delay can therefore place an
observation at a boundary in the neighboring minute. If the timer misses a
whole minute, the reporter discards that contaminated window rather than
persisting an ambiguous duration.

QPS queries use the nominal 60-second denominator. `sum/count` is weighted
across rows, while `p50`, `p99`, and `p995` columns are per-instance
percentiles; averaging them is an arithmetic approximation, not a percentile
merged from raw observations.

Zero-microsecond observations remain exact in `sum`, `min`, and `max`. The HDR
percentile columns use a 1-microsecond lower bound, so a zero-microsecond
observation contributes 1 microsecond to `p50`, `p99`, and `p995`.

## Stats and buffering

C++ `Stats()` and Rust `stats()` return a point-in-time `ReporterStats` snapshot. It
includes accepted/dropped observations, overflow and invalid-value counters,
active-series and write-queue state, insert attempts/failures/successes, and
the last successful insert time and current insert error. A successful insert
clears `last_insert_error`.

Both C++ and Rust give each producing thread a 256-byte-separated lock-free SPSC
ring (default 16,384 slots × 16-byte samples, pre-faulted at attachment; C++ also
supports optional `mlock` pinning) and poll rings in batches (default `500 µs`)
without locking producers at minute cuts. When a ring is full, the caller drops
the new sample, increments its producer-local drop counter and returns; `Stats()`
/ `stats()` folds all active and retired ring counters so
`dropped_queue_full_observations` and `invalid_intervals` are visible immediately.
Accepted observations, active series and overflows reflect completed collector work. A stats read leaves
queued work with the collector. Rebuild C++ clients and the static library
together when upgrading to this `ReporterStats` layout.

`max_pending_batches` limits queued batches. The sender can hold one additional
batch in flight. `pending_rows` counts ClickHouse rows across all pending batches,
including the batch in flight. `dropped_rows` also counts ClickHouse rows.
`dropped_batches` and `dropped_rows` include queue-capacity eviction, permanent
rejection and retry exhaustion.

Each batch carries one flush ID across at most seven attempts. Network errors,
timeouts, HTTP 408, 429 and 5xx use exponential backoff. A permanent 4xx ends
that batch after the failed attempt. The sender then moves to the next batch.
HTTP 200 acknowledges delivery. Redirects are disabled. If close cancellation
interrupts a retry, the returned error includes the most recent writer error.

## HTTP service

Run `go run ./cmd/http-server` from `http-server/` or start the Compose fixture
below. The public POST endpoints accept UTF-8 JSON with
`Content-Type: application/json`. When `HTTP_AUTH_TOKEN` is configured, send
`Authorization: Bearer <token>` on both endpoints. Use HTTPS on the deployment's
ingress for bearer-authenticated traffic. Both endpoints use the privileges of
their configured database accounts.

### Submit a minute batch

```http
POST /v1/metrics/batches HTTP/1.1
Content-Type: application/json

{"flush_id":"550e8400-e29b-41d4-a716-446655440000","namespace":"service","service_name":"test-report-server","host":"worker-01","env":"prod","rows":[{"metric_name":"user_req","tags":["succ"],"sum":10,"count":1,"min":10,"p50":10,"p99":10,"p995":10,"max":10,"histogram_overflow_count":0,"timestamp_ms_utc":1796688000250}]}
```

The flush ID, namespace, service and metric names must be nonempty. The service
pads up to five positional tags with empty strings. Supply integer aggregates,
a positive count, nonnegative latency and overflow fields, `max >= min`, and a
nonnegative Unix timestamp in milliseconds through `9223372036854`
(`2262-04-11T23:47:16.854Z`). Rows must be nonempty. A successful
insert or token replay returns HTTP 200 and `{"accepted_rows":1}` for this
example. The server passes the ID to ClickHouse as the deduplication token.
Use a fresh ID for each distinct batch. Deduplication follows the table's
configured window. [Table definition](init.sql)

Ingestion timestamps are bounded to upstream `ch-go`'s `int64` nanosecond range
so out-of-range dates return HTTP 400 rather than wrapping. Queries reading
`DateTime64` columns outside `1677–2262` should project integer epoch values
such as `toUnixTimestamp64Milli(timestamp)`.
[Timestamp bound decision](DECISIONS.md#d008-bound-ingestion-timestamps-instead-of-vendoring-ch-go)

### Query stored rows

```sh
curl -sS http://localhost:18080/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT metric_name, sum(count) AS observations FROM metrics.realtime_metric WHERE namespace = @ns GROUP BY metric_name","params":{"ns":"service"}}'
```

The response contains ordered column metadata, row arrays in that order and the
row count. An empty result has `"rows":[]`. Times are UTC RFC3339Nano strings.
Nullable values, NaN and infinities map to JSON `null`.
ClickHouse maps become JSON objects. When keys repeat, the last value is
returned. Select `arrayZip(mapKeys(m), mapValues(m))` to retain every pair
and its order. [ClickHouse Map](https://clickhouse.com/docs/reference/data-types/map)

```json
{"columns":[{"name":"metric_name","type":"LowCardinality(String)"},{"name":"observations","type":"Int64"}],"rows":[["user_req",42]],"row_count":1}
```

Use one SELECT, WITH, SHOW, DESCRIBE, DESC, EXISTS or EXPLAIN statement.
A single trailing semicolon is allowed. Use `@name` for string, signed 64-bit
integer, float or boolean values in the optional `params` object. The service
keeps integers exact, binds values separately from SQL and enforces ClickHouse
`readonly=1`, execution time and result row limits. The query body limit is
1 MiB. Replace Grafana's time macros with explicit bounds when running the
[example SQL](grafana.sql) outside Grafana.

Both routes return `{"error":"..."}` on failure. Invalid data, SQL and result
overflow return 400. Authentication, method, body size and media type failures
return 401, 405, 413 and 415 respectively. Database unavailability returns 503
and database request timeouts return 504. `GET /healthz` checks process
liveness. `GET /readyz` pings the configured pools with a short deadline.

### Service configuration

| Variable | Default or meaning |
| --- | --- |
| `LISTEN_ADDR` | `:8080` |
| `HTTP_AUTH_TOKEN` | Empty disables bearer authentication |
| `CLICKHOUSE_ADDR` | Required Native TCP address, e.g. `clickhouse:9000` |
| `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` | Write credentials, driver default user and empty password when omitted |
| `CLICKHOUSE_READ_USER`, `CLICKHOUSE_READ_PASSWORD` | Optional separate query account. Omit both to reuse the write pool with per-query read-only settings |
| `CLICKHOUSE_SECURE` | `false`. Set to `true` for verified Native TLS |
| `CLICKHOUSE_DIAL_TIMEOUT`, `CLICKHOUSE_WRITE_TIMEOUT` | `5s` each |
| `CLICKHOUSE_READ_TIMEOUT` | `15s` |
| `CLICKHOUSE_MAX_OPEN_CONNS` | `16` per pool |
| `MAX_BODY_BYTES`, `MAX_BATCH_ROWS` | `16777216` bytes and `10000` rows per ingestion request |
| `MAX_QUERY_ROWS` | `10000` result rows per query |
| `SHUTDOWN_TIMEOUT` | `10s` to drain in-flight HTTP requests |

Grant the optional reader SELECT on the data it should expose. Its settings
profile must permit the service's `readonly`, `max_result_rows`,
`result_overflow_mode` and `max_execution_time` values. The optional token
grants access to both HTTP routes. Grafana has a separate reader for direct queries.

## Grafana

From the project directory, start ClickHouse, the HTTP service and Grafana together.

```sh
docker compose up -d --build --wait
```

Open **Report API Metrics** and sign in with `admin` / `admin` for this local
demo. The dashboard refreshes every 10 seconds and opens on the last 15 minutes.
Send a completed minute batch to populate it, or use the traffic demo on port
3001 for generated observations. [Root dashboard](http://localhost:3000/d/report-api) · [Traffic demo](#local-load-test-with-grafana)

Select one or more values for `namespace`, `service_name`, `metric_name`,
`env` and `host`, in that order. Each list reflects the time range and the
selections to its left. **All** includes rows with an empty environment or
host. The individual options show only named environments and hosts.
Grafana displays the original names and uses hexadecimal UTF-8 values in
dashboard URLs and queries. Use **Share** after selecting filters to copy
a link with those selections.

**Average latency** and **QPS** show each metric with its optional first tag.
**Latency curves** shows six statistics per metric for rows where `tag1`
differs from `fail`. Percentile lines average the stored per-instance
percentiles. **Failure QPS** groups `fail` rows by `tag2`, with `unknown`
for an empty failure type.

Open a panel's **Edit → SQL Editor** code view to change its SQL, then choose
**Run Query**. Under **More save options**, choose **Save as copy** to keep
a separate dashboard across restarts. Grafana stores it in its own volume.
To change the dashboard provisioned by both stacks, edit the shared file.
The provisioned data source connects directly to ClickHouse as
`grafana_reader` with `readonly=1`. [Dashboard](grafana/dashboards/report-api.json) · [Reader permissions](grafana/clickhouse-reader.sql)

**Adding the Grafana reader to an existing volume.** ClickHouse runs the
initialization SQL on a fresh volume. If the root volume already contains
`metrics.realtime_metric` and needs the reader account, apply the script once.

```sh
docker compose exec -T clickhouse clickhouse-client --user reporter --password reporter_demo --multiquery < grafana/clickhouse-reader.sql
```

For a fresh local demo, `docker compose down -v` deletes this project's stored
metrics and saved dashboards. The startup command above recreates both volumes.

## Local verification

Run these commands from the project directory. The fixture publishes the HTTP
service on `localhost:18080`, ClickHouse Native TCP on `localhost:19000` and
Grafana on `localhost:3000`. Its local ClickHouse
credentials are `reporter` / `reporter_demo`. To exercise authentication, set
`HTTP_AUTH_TOKEN` before starting Compose and pass the same value to the SDK
test processes in `REPORT_API_TEST_BEARER_TOKEN`.

```sh
docker compose up -d --build --wait
python3 test/test_grafana_filters.py
export REPORT_API_TEST_INGEST_URL=http://localhost:18080
(cd http-server && CLICKHOUSE_TEST_ADDR=localhost:19000 go test -race -tags integration ./...)

cmake -S cpp -B cpp/build
cmake --build cpp/build -j
ctest --test-dir cpp/build --output-on-failure
docker compose down -v
```

### Rust checks in Docker

With the root Compose stack running, mount the crate and use the stack's network.
The command below assumes the default Compose project name `report-api`. Set the
network name to match if you started Compose with `-p`. Named volumes reuse Cargo's
registry and build products. The integration case waits for a complete UTC minute,
returns a synthetic 503 after the first committed insert, then checks the retried
batch and stored rows through the real HTTP service.

```sh
docker compose up -d --build --wait
docker run --rm --network report-api_default -w /src \
  -v "$PWD/rust:/src" -v report-api-rust-registry:/usr/local/cargo/registry \
  -v report-api-rust-target:/target -e CARGO_TARGET_DIR=/target \
  -e REPORT_API_TEST_INGEST_URL=http://http-server:8080 \
  -e REPORT_API_TEST_BEARER_TOKEN="${HTTP_AUTH_TOKEN:-}" rust:bookworm sh -ec '
    rustup component add rustfmt clippy
    cargo fmt --check
    cargo clippy --locked --all-targets -- -D warnings
    cargo test --locked --lib --examples
    cargo test --locked --doc
    cargo test --locked --test ingest_integration -- --ignored --nocapture
    cargo bench --locked --bench reporter_bench
  '
```

The benchmark prints time per operation, accepted observations per second and
ingress drops per operation. Its three producer workloads start in an open window.
For `window_rotation_2000_series`, one operation fills and snapshots all 2,000 series.
The traffic example measures sustained, paced calls through the public API.
[Rust benchmark](rust/benches/reporter_bench.rs) · [Traffic commands](#local-load-test-with-grafana)

### Other fixture checks

The Grafana filter check uses the local Grafana login and inline ClickHouse
rows. It checks the displayed names, encoded values and QPS results for each
filter, including a literal `__all__` and a backslash. [Filter regression](test/test_grafana_filters.py)

The SDK integration cases wait for complete UTC minutes (`ingest_integration`
takes up to two minutes; `token_bucket_e2e` drives fixed-QPS `ThreadRecorder`
and `Report` traffic through a token bucket for two complete UTC minutes,
default `10000` QPS via `REPORT_API_E2E_QPS`, and reconciles QPS accuracy,
exact ClickHouse totals and cross-boundary dynamic keys). Both skip when
`REPORT_API_TEST_INGEST_URL` is unset. Use separate CMake build directories with
`-DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer"`
or `-DCMAKE_CXX_FLAGS="-fsanitize=thread -fno-omit-frame-pointer"` to repeat
CTest under the sanitizers. The traffic demo uses the shared dashboard with
its own database and Grafana volume. [Demo instructions](test/README.md)
