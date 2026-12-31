# Report API decisions

## D002. End batch production by closing the sender queue

Accepted 2026-11-29. Rotation is the sole producer of completed batches. Shutdown finishes rotation, including any final boundary flush, before closing the bounded queue. The sender drains buffered batches. The drain deadline can interrupt a write or retry. The sender reports outstanding work and propagates writer errors.

One queue close signals the end of production. With one producer and positive capacity, evicting the oldest queued batch guarantees room to enqueue the new batch. A consumer can only free more space. Revisit the close order and admission rule before introducing another producer. [C++ sender](cpp/src/sender.cpp) · [Rust sender](rust/src/sender.rs) · [Buffering semantics](README.md#stats-and-buffering)

## D003. Restore per-series locking for Report

[D012](#d012-collect-c-observations-off-the-caller-thread) supersedes caller-side aggregation in C++.

Accepted 2026-11-29. Release the shard mutex after finding or inserting a series. Use the accumulator mutex for its observation and snapshot methods. The window read lock covers the entire report, so detaching a window waits for old reports to finish and discard can read its final counts directly. The shorter shard lock lets another caller look up a series during a histogram update. [Historical C++ use](#d005-run-c-rotation-and-native-delivery-on-one-libco-thread)

## D005. Run C++ rotation and native delivery on one libco thread

[D006](#d006-serve-completed-batches-and-read-only-queries-over-http) supersedes the libco scheduler and Native TCP writer as of the HTTP SDK migration. The public observation, statistics and close contracts carry forward.

[D010](#d010-exclude-warm-up-from-partial-window-loss) revises the statistics contract for observations made during warm-up.

Accepted 2026-12-08 for the C++17 SDK. Each reporter owns one worker thread. Rotation and delivery cooperate on that thread through two libco coroutines. Separate control pipes wake rotation on shutdown and interrupt delivery when the drain budget expires. This gives the bounded queue, connection and coroutine objects a single thread owner while application threads record under the window and series locks from [D003](#d003-restore-per-series-locking-for-report). The rotation coroutine closes the queue after its final boundary check, following [D002](#d002-end-batch-production-by-closing-the-sender-queue).

The writer speaks uncompressed Native TCP revision 54429 with optional verified TLS. It implements the INSERT exchange and the column types in the existing table. This preserves per-batch deduplication and lets network waits yield to rotation. A blocking client would need another thread. Compression would add framing, checksums and a codec to deliver at most 2,000 rows per default window. Revisit the transport if schema or server revisions require more types, or measured network cost warrants compression.

Use hdrhistogram_c to share the histogram parameters and bucket semantics of the existing producers. The public factory and close operation return Status so callers can handle initialization and delivery failures explicitly. Replacing these public contracts would require caller changes. Replacing the private scheduler or wire codec would require repeating the shutdown, protocol and database checks, with no stored-data migration.

The original implementation used the reporter, sender and `cpp/src/clickhouse_native.cpp`. All six CTest suites passed on macOS arm64 in ordinary, ASan/UBSan and TSan builds. Each ran the original Native database test against ClickHouse 26.7.5.10 and checked all input columns, token replay, distinct tokens for identical contents, UTC range filters, Grafana arithmetic and a real minute from the public API.

Independent review on 2026-12-08 by `independent_review` covered lock ownership, shutdown, libco lifecycle and Native TCP/TLS. The review identified control descriptors retained after close and premature coroutine release on an event-loop error. Both fixes passed [lifecycle regressions](cpp/tests/test_sender_and_reporter.cpp) under normal, ASan/UBSan and TSan builds and were rechecked by the reviewer.

The D005 review concluded with Request Changes for one timing guarantee. The selected libco timeout wheel reads wall time. With a simulated 60-second backward step, its five-second timer remained pending after five elapsed seconds and the wheel rejected a new timer. The SDK checks monotonic deadlines when poll returns. Providing a monotonic wakeup inside a suspended poll requires a change to the selected wait mechanism. D006 subsequently replaced the wait mechanism. See the [current timeout contract](README.md#cpp).

## D006. Serve completed batches and read-only queries over HTTP

Pre-release revision, 2026-12-08. New installations use `metrics.realtime_metric`.

Accepted 2026-12-08. C++ applications keep UTC minute aggregation, bounded queues and the shutdown ordering in [D002](#d002-end-batch-production-by-closing-the-sender-queue). Deploy the independent `report-api/http-server` before switching the application to HTTP ingestion. Existing native producers can coexist with HTTP producers against the same table, deduplication window and Grafana queries.

The stateless service owns database credentials, Native connection pools and the 19-column insert. Each SDK posts a completed batch and keeps its flush ID across attempts. The server acknowledges after ClickHouse accepts the insert, including a deduplicated replay. A permanent HTTP client error drops that batch immediately. Network failures, 408, 429 and server failures use the existing bounded retry budget. Keeping aggregation in each SDK avoids a new shared window or durable queue in the service.

The query endpoint accepts a single read-only statement and typed scalar parameters. The service checks SQL at entry and enforces read-only execution, time and result limits in ClickHouse. A dedicated read account can restrict which data callers may see. The optional shared bearer token grants access to both endpoints. Grafana retains its own database reader.

C++ uses separate rotation and sender threads, elapsed-time waits and a wakeable libcurl multi handle. This replaces the private scheduler and wire protocol in [D005](#d005-run-c-rotation-and-native-delivery-on-one-libco-thread), and addresses its wall-clock rollback finding. Reversal requires redeploying compatible SDK configurations and repeating lifecycle and transport checks. No schema or data rewrite is required. Revisit if synchronous acknowledgments or the bounded in-process delivery budget cease to meet deployment requirements.

Implemented in the [HTTP service](http-server/handler.go) and [C++ SDK](cpp/src/http_writer.cpp). The [real database suite](http-server/clickhouse_integration_test.go) exercised token replay, distinct tokens, all four Grafana queries and read-only execution, with both shared credentials and a separate SELECT-only reader. [Verification commands](README.md#local-verification)

On 2026-12-08 the independent reviewer `research` checked the final SDK and service changes, SQL isolation, shutdown and migration. The reviewer reproduced and then verified repairs for escaped Native string parameters, unpaired Unicode surrogates at HTTP ingress and libcurl cleanup with a static reporter.

The initial review requested changes for `DateTime64`. On ClickHouse 26.7.5.10, submitting `2263-04-01T00:00:00.123Z` returned HTTP 200. One run showed stored Unix milliseconds of `-9192785673586` in place of `9253958400123`. The erroneous date is subject to the table TTL. Selecting a valid 2263 date also returned 1678 over HTTP. The [database regression](http-server/clickhouse_integration_test.go) caught both failures. The reviewer approved the completed changes after independently verifying [D007](#d007-preserve-datetime64-precision-in-the-native-codec).

With the final service image, the C++ ordinary, ASan/UBSan and TSan builds each passed all six CTest suites.

## D007. Preserve DateTime64 precision in the Native codec

Superseded by [D008](#d008-bound-ingestion-timestamps-instead-of-vendoring-ch-go). The local `http-server/third_party/ch-go` copy was removed in favor of bounding `timestamp_ms_utc` at HTTP ingress.

Accepted 2026-12-08. The service will retain a local copy of its locked transitive dependency `github.com/ClickHouse/ch-go v0.74.0` and correct the two conversions between Native ticks and Go time. Compute seconds and the fractional second at the column's precision. Converting the whole timestamp to signed 64-bit nanoseconds first loses valid dates even when the column stores milliseconds. This applies to both batch insertion and the generic query path, including nested dates. [Original codec](https://github.com/ClickHouse/ch-go/blob/v0.74.0/proto/datetime64.go#L50-L62)

The service keeps the pinned `clickhouse-go/v2 v2.48.0`, its Native connection pools, `PrepareBatch`, the HTTP contracts and the existing ClickHouse table. Maintaining the local copy is the cost of retaining those interfaces. Remove the replacement when a compatible upstream release passes the stored-millisecond and readback assertions in the [real database suite](http-server/clickhouse_integration_test.go). Reverting to the original codec reintroduces both overflow paths.

The local module retained the `proto` and `compress` build files selected by Go for this driver, the upstream module metadata, authors and license. Its source archive had Go checksum `h1:uYs2m4wIt0ZHSM1E72rg0maCfzhR2V3xWb/vZEgpeWE=`. A byte comparison with v0.74.0 identified one modified upstream file, `proto/datetime64.go`. The local regression covered pre-epoch microseconds, future milliseconds, the signed nanosecond boundary and the existing fractional-tick rounding rule. The real database tests passed with shared and dedicated read credentials after both 2263 assertions failed on the original codec.

Independent review by `research` on 2026-12-08 concluded Approve. The reviewer matched the retained files to the locked module archive and checked all ten precisions against an independent integer calculation. On ClickHouse 26.7.5.10 the final service stored `9253958400123` milliseconds, returned `2263-04-01T00:00:00.123Z` and retained exactly two rows after an initial write, a replay and a new token. Readback also preserved a 1650 microsecond timestamp, a year-9999 millisecond timestamp, both signed nanosecond limits, nullable date arrays and conversion from Asia/Shanghai to UTC.

## D008. Bound ingestion timestamps instead of vendoring ch-go

Accepted 2026-12-08. Supersedes [D007](#d007-preserve-datetime64-precision-in-the-native-codec). Remove `http-server/third_party/ch-go` and use upstream `github.com/ClickHouse/ch-go` through `clickhouse-go/v2`. Reject `POST /v1/metrics/batches` rows with `timestamp_ms_utc > 9223372036854` (`2262-04-11T23:47:16.854Z`, the highest whole millisecond representable without `int64` `UnixNano` overflow) with HTTP 400 instead of silently wrapping them.

Vendoring 192 upstream files (18,917 lines of Go) to carry a 15-line patch made the vendored copy 3.5 times larger than the entire authored repository, added a second module graph and Dockerfile license step, and pinned an exact-version `replace` directive that would silently stop taking effect when `clickhouse-go/v2` advances past `ch-go v0.74.0`. Because the metrics table stores real-time latency observations with a 90-day TTL ([table schema](init.sql)), rejecting post-2262 ingestion timestamps prevents silent corruption at the HTTP boundary with minimal maintenance cost.

This accepts that `POST /v1/query` inherits upstream `ch-go`'s `1677–2262` `DateTime64` range when decoding `DateTime64` columns directly; callers needing dates outside that range can project them as integer epoch values (for example `toUnixTimestamp64Milli`) until upstream `ch-go` fixes precision conversion. Reversal requires restoring a patched driver or upgrading to an upstream release that fixes `DateTime64` conversion, with no stored-data migration. Revisit if `/v1/query` needs direct `DateTime64` readback outside `1677–2262` before an upstream fix ships. See [batch validation](http-server/handler.go) and [integration checks](http-server/clickhouse_integration_test.go).

## D009. Share the provisioned Grafana dashboard across local stacks

Accepted 2026-12-08. The root stack and the traffic demo provision one dashboard, data source and reader definition from [grafana/](grafana/). Both use the direct ClickHouse reader from [D006](#d006-serve-completed-batches-and-read-only-queries-over-http). Sharing the files keeps the filters and panel SQL in sync while each stack retains its own ClickHouse and Grafana volumes. The four fixed [SQL examples](grafana.sql) retain their existing integration contract.

Each stack mounts the provisioned dashboard read-only. Operators can edit SQL and save a separate dashboard in Grafana's database. Reverting the provisioning files restores the versioned definitions. Revisit this arrangement if edits made in one stack need to be distributed to the other.

The initial filter design used raw names as option values. Selecting a real name of `__all__` also selected unrelated rows, and ClickHouse interpreted backslashes in names as SQL escapes. The approved revision keeps original labels and uses hexadecimal UTF-8 bytes for option values in shared URLs and SQL. Queries decode selected values for comparison with the stored columns. Existing rows and SDKs need no migration. A dashboard link containing filters must use the new option values.

Independent review by `grafana_review` on 2026-12-08 approved the reader permissions and final filter queries. The reviewer checked all five fields against the running data source, including literal `__all__`, backslashes and multi-selection. Both reported filter defects were closed. [Filter regression](test/test_grafana_filters.py)

**Shared Compose service base (revised 2026-12-31).** Following environment/healthcheck drift between `compose.yaml` and `test/compose.yaml`, extract the port-less ClickHouse, HTTP service and Grafana definitions into [compose.base.yaml](compose.base.yaml). Both [compose.yaml](compose.yaml) and [test/compose.yaml](test/compose.yaml) `extends` those services and declare only their stack identity, loopback host ports, `depends_on` ordering and isolated named volumes, preserving separate data volumes and both existing CLI commands.

## D010. Exclude warm-up from partial-window loss

Accepted 2026-12-08 for C++ and later adopted by Rust in [D013](#d013-add-a-synchronous-rust-sdk-with-a-private-delivery-runtime). Warm-up lasts until the reporter opens its first UTC minute window. Valid calls during warm-up contribute to neither accepted observations nor partial-window drops. After the first window opens, the counter includes observations discarded on a missed minute, calls made while waiting to resume, and observations discarded at shutdown.

Counting initial alignment as loss made a healthy process report millions of dropped samples at startup. Each SDK owns this distinction so every consumer of its statistics sees the same result. Traffic generators still count all calls. Deploying or rolling back an SDK changes the local counter for new reporters. The HTTP batches and stored minute aggregates are identical across versions. Revisit if callers need a separate measure of warm-up volume. [Window semantics](README.md#window-and-aggregation-semantics) · [Previous C++ statistics contract](#d005-run-c-rotation-and-native-delivery-on-one-libco-thread)

Independent reviewer `stats_review` approved the C++ implementation. Its integration suite passed against ClickHouse. The C++ traffic run made 118,500,000 calls. Of those, 20,930,000 fell in warm-up, 60,000,000 appeared in the stored minute, and 37,570,000 counted as partial-window drops at shutdown. [Verification commands](README.md#local-verification)

## D012. Collect C++ observations off the caller thread

Accepted 2026-12-08. Partially superseded for C++ ingress on 2026-12-29 by [D015](#d015-replace-c-sharded-mutex-ingress-with-per-thread-spsc-rings-and-series-handles); the Rust SDK's 32-shard ingress in [D013](#d013-add-a-synchronous-rust-sdk-with-a-private-delivery-runtime) was subsequently superseded by [D016](#d016-adopt-per-thread-safe-rust-spsc-rings-and-series-handles). A valid call in an open window queues one owned observation or counts an ingress-capacity drop. The caller supplies the latency, and the SDK takes ownership of the strings it needs. The background collector owns series admission and HDR updates. It cuts input at UTC minute boundaries and retains the warm-up, missed-minute and final-partial rules in [D010](#d010-exclude-warm-up-from-partial-window-loss).

This supersedes caller-side locking in [D003](#d003-restore-per-series-locking-for-report). Rolling back the SDK requires rebuilding C++ clients with the matching statistics layout. The HTTP protocol and stored rows are compatible across the change. Revisit the ingress budget if sustained workloads exceed the measured capacity.

The old SDK ran HDR on the submitting thread. With twenty aligned producers it delivered 1,000,000 samples/s at 341.21% process CPU.

On an Apple M5 Max, the final entry points used one reporter, twenty shared-deadline producers, three series and individual calls. The table uses ClickHouse `sum(count)` over complete UTC minutes. CPU includes traffic generation, SDK collection and delivery, with one fully occupied core at 100%. Every row had zero ingress-capacity drops, series rejections, write failures and dropped batches. [Traffic commands and counters](test/README.md)

| SDK and target calls/s | Observations in each complete minute | Delivered/s | Mean process CPU | Peak 1 s CPU |
| --- | --- | ---: | ---: | ---: |
| C++ Release, 1,000,000 | 59,998,654 and 60,000,000 | 999,989 | 14.22% | 19.00% |

At the one-million-call target, persisted observations plus the 420,000 samples discarded in the final partial window equaled the accepted count. Independent reviewer `ingress_review` approved the C++ SDK and driver after verifying blocked collection, saturation, cut and shutdown ownership, and partial thread-start failure. The six CTest suites passed against HTTP and ClickHouse. The concurrency suites also passed TSan and ASan/UBSan.

**C++ recording CPU budget, 2026-12-08.** The initial target was less than 15% of one core in each of two complete UTC minutes with the existing 20-producer, million-call workload. Consecutive observations with equal metric name and five tags can share one owned key within a shard buffer. The collector can resolve that key once and apply each original latency in order to its HDR accumulator. Capacity and drops count individual observations. Each minute cut still detaches every shard before the collector processes the old data. The original host samples measured 21.80% and 21.38%. [Load test and host measurements](test/load-test-report-2026-12-08.md)

Keep the original 64-call shard selection. A trial with 256 calls per selection changed the order of saturating additions across shards when two reporters shared a producer. With 64 calls, both SDK versions produced identical aggregate rows and overflow counters for 24,006 observations. On 64-bit hosts the run offsets add 512 KiB of reserved capacity per reporter, plus vector headers. Only the first producer to set the shared input flag needs the notification mutex. It takes the mutex before signaling so the collector can safely enter its condition wait. The collector clears the flag before scanning the shards. Rolling back the SDK changes local recording costs and requires no storage migration. [Ingress](cpp/src/observation_ingress.cpp) · [Wake-up and shutdown](cpp/src/reporter.cpp)

**C++ acceptance revised 2026-12-08.** The operator accepted the candidate at 15.55% and 15.08%, with a limit of strictly less than 16% of one core in each complete minute. The final SDK measured 13.78% and 13.02%. ClickHouse stored 119,975,384 observations in two batches. All accepted observations reconcile with the stored rows and the final partial window. Both runs reported zero queue-full drops, failed writes and dropped batches. All six Release CTest suites passed, including real HTTP ingestion and ClickHouse deduplication. The two concurrency suites passed TSan and ASan/UBSan. Independent reviewer `research` verified the notification handoff, shard selection, key ownership, HDR and both runs against the raw samples and stored counts. [C++ measurements](test/load-test-report-2026-12-08.md#c-优化前后对照)

## D013. Add a synchronous Rust SDK with a private delivery runtime

[D016](#d016-adopt-per-thread-safe-rust-spsc-rings-and-series-handles) supersedes the 32-shard mutex ingress, `Condvar` notification, lock-all-shards cut and `HashMap` window manager in Rust as of 2026-12-29. The synchronous API, private Tokio/reqwest delivery runtime and HTTP contracts carry forward.

Accepted 2026-12-08 for the new Rust crate. Rust callers share a reporter across threads and submit borrowed metric names and positional tags. The SDK takes ownership of admitted strings. The collector alone owns series admission, HDR aggregation and completed UTC windows. It switches all 32 bounded input shards at one cut. This extends the recording and warm-up contracts from [D012](#d012-collect-c-observations-off-the-caller-thread) and [D010](#d010-exclude-warm-up-from-partial-window-loss) to Rust.

Use a dedicated sender thread with a private current-thread Tokio runtime, reqwest and rustls. A synchronous caller needs no runtime. An expired drain budget can cancel an active request or retry sleep. Rotation finishes its final boundary check before closing the bounded batch queue, as specified in [D002](#d002-end-batch-production-by-closing-the-sender-queue). A stable flush ID and the existing JSON protocol let all SDKs share the HTTP service and stored rows. [HTTP protocol](README.md#submit-a-minute-batch)

Running delivery on the application's executor would add a lifecycle dependency for every caller. A blocking transport would complicate prompt cancellation. The chosen design costs two worker threads per reporter and bounded double buffers. Removing the crate or rolling back a Rust application needs no storage migration. Revisit the buffer budget and shard selection if aligned producer bursts cause loss at the target rate. [Rust reporter](rust/src/reporter.rs) · [Ingress](rust/src/ingress.rs) · [Sender](rust/src/sender.rs)

**Scoped IPv6 endpoints (deferred, 2026-12-08).** Keep reqwest and the URL parser. Ordinary bracketed IPv6 literals are supported. The Rust constructor rejects addresses with a zone identifier such as `http://[fe80::1%25eth0]:8080`. Removing the zone would lose the outbound interface required by a link-local destination. Rust callers can use a DNS name or IP address routable without a zone. Revisit when the transport can preserve the scope through connection setup or a deployment requires scoped link-local ingestion. [Endpoint contract](README.md#rust) · [Validation](rust/src/types.rs)

Verified on Linux/arm64 in the official Rust 1.100.1 Bookworm image. Seven input sets matched the expected HDR bucket values. The Rust adapter rounds percentile ranks to the nearest integer. HTTP tests covered certificate trust, integer precision, retry classification and cancellation on both sides of the HTTP 200 acknowledgement. The authenticated integration case committed a real minute to ClickHouse, hid its first acknowledgement behind HTTP 503 and verified that the SDK retry produced a single copy. A fresh token for the same payload produced a second copy. [Contract tests](rust/src/contract_tests.rs) · [HTTP tests](rust/src/http_writer_tests.rs) · [Integration case](rust/tests/ingest_integration.rs)

The Release traffic example used one reporter and twenty aligned producers at the default one-million-call target. ClickHouse stored 59,998,590 observations in the 11:26 UTC minute and 59,999,910 in the 11:27 UTC minute, in three series each. During the latter minute process CPU averaged 40.59% of one core and peaked at 45.86% over one-second samples. Of 139,866,500 calls, 130,412,500 were accepted, including 10,414,000 in the final partial window. The remaining accepted observations equal the two stored minutes. The run reported zero queue-full drops, series rejections, write failures and dropped batches. A separate 20,000 QPS run averaged 19,994.7 calls/s and drained on SIGTERM. [Traffic workload](rust/examples/traffic.rs) · [Verification commands](README.md#rust-checks-in-docker)

In a separate unpaced benchmark with 20 producers and 500,000 calls per distribution, the default buffers saturated. Elapsed time includes draining the accepted work. The direct window cases exercise the collector at 2,000 active series. [Benchmark](rust/benches/reporter_bench.rs)

| Workload | ns/op | Accepted observations/s | Ingress drops/op |
| --- | ---: | ---: | ---: |
| Single key | 40.3 | 5,002,017 | 0.79830 |
| Uniform | 41.2 | 3,845,024 | 0.84154 |
| 90% hot | 30.6 | 5,308,086 | 0.83783 |
| 2,000 active series | 64.4 | 15,533,317 | 0 |
| Fill and rotate 2,000 series (one window/op) | 1,086,541.7 | 1,840,703 | 0 |

Independent reviewer `research` approved the final implementation on 2026-12-08. The review covered cross-SDK recording, window cuts, retries, cancellation, pending counters and persisted observations. The reviewer verified that a cancelled batch reports its own failure and that 36 requests under four proxy configurations matched the expected routing for loopback, host ports and domain exclusions. All review findings were closed. [Sender regressions](rust/src/sender_tests.rs) · [HTTP regressions](rust/src/http_writer_tests.rs)

**Rust recording CPU budget, 2026-12-08.** The target is at most 20% of one core in each of two complete UTC minutes at the same million-call workload. The original path copied and hashed an owned metric name and five tags for every sample. Reuse owned keys inside each bounded input buffer and resolve repeated keys together in the collector. Capacity is measured in observations. Admission order, every latency value, HDR precision, the minute cut and the public API remain part of the contract. Revisit this representation if sustained traffic with mostly distinct keys exposes a regression. [Recording path](rust/src/ingress.rs) · `rust/src/window.rs` (later unified into [Collector](rust/src/collector.rs))

Each run stores one key and the end offset of its values. The collector looks up the series once, feeds each value to the same HDR accumulator and publishes the counters for that run. With a different key on every call, each run holds one value. Preallocating those offsets adds 512 KiB per reporter on 64-bit targets, plus vector headers and alignment. The original implementation used 37.95% and 36.70% of one core in this comparison. Sharing keys alone brought a full minute to 21.52%. Align the independently locked shards to 128 bytes. Isolate the queue-full counter on the same alignment so saturated producers can count drops independently of the collector's accepted counter. In seven alternating runs, sharing a cache line there reduced accepted throughput for uniform, unpaced traffic over 2,000 keys.

The Release traffic generator ran in the same Linux/arm64 Rust 1.100.1 image with twenty producers making 500 calls each on shared 10 ms deadlines. CPU is the change in process user and system ticks from `/proc/<pid>/stat`, divided by clock ticks per second and elapsed time at the UTC minute boundaries. ClickHouse stored three series per minute. The 119,985,500 stored observations plus the 2,001,500 in the final partial minute account for all 121,987,000 accepted observations. Queue-full drops, series rejections, write failures and dropped batches were zero. [Traffic generator](rust/examples/traffic.rs) · [Measurement procedure](test/README.md#在本机指定-qps)

| Complete minute (UTC) | Mean process CPU, one core = 100% | Peak 1 s CPU | Observations in ClickHouse |
| --- | ---: | ---: | ---: |
| 12:19 | 17.151% | 21.999% | 59,994,000 |
| 12:20 | 18.183% | 23.002% | 59,991,500 |

The unpaced benchmark submitted 500,000 calls per distribution with 20 producers after seeding 2,000 series. The baseline and final SDKs used separate Cargo target directories. The drivers alternated in the same open minute. Median accepted observations/s and ingress drops/call across seven pairs were as follows. [Benchmark workloads](rust/benches/reporter_bench.rs)

| Distribution | Baseline accepted/s | Final accepted/s | Baseline drops/call | Final drops/call |
| --- | ---: | ---: | ---: | ---: |
| Single key | 8,798,648 | 83,515,120 | 0.76955 | 0.31946 |
| Uniform over 2,000 keys | 6,027,938 | 10,078,635 | 0.81811 | 0.78555 |
| 90% hot | 7,798,146 | 26,844,626 | 0.78211 | 0.62692 |

Independent reviewer `research` approved the CPU revision after checking key ownership, observation capacity, minute cuts, shutdown, per-value HDR and counter accuracy. The reviewer reconciled both stored minutes with the final process counters and checked all 42 paired measurements. The final crate passed format and Clippy checks, 23 library tests, two example tests, two documentation tests, authenticated ClickHouse retry and deduplication, and all five benchmark workloads.

## D014. Use the C++ and Rust SDKs for the traffic demo

Accepted 2026-12-08. The repository ships the C++ and Rust SDKs. The demo stack runs ClickHouse, the HTTP service and Grafana. Start either existing traffic generator on the host and send batches to the demo's published HTTP port. [Demo commands](test/README.md)

The previous traffic image depended on an SDK module absent from this checkout. Running the existing generators on the host keeps their workload reproducible and requires users to have the selected SDK's toolchain. A new traffic image would require its own build configuration. Revisit packaging if the demo needs to generate traffic on a host with only Docker installed. The generators use the existing batch endpoint, table and dashboard. [HTTP contract](README.md#submit-a-minute-batch)

## D015. Replace C++ sharded mutex ingress with per-thread SPSC rings and series handles

Accepted 2026-12-29 for the C++ SDK (supersedes the C++ 32-shard mutex ingress and lock-all-shards cut in [D012](#d012-collect-c-observations-off-the-caller-thread); preserves [D002](#d002-end-batch-production-by-closing-the-sender-queue), [D010](#d010-exclude-warm-up-from-partial-window-loss), the HTTP wire protocol and ClickHouse schema unchanged).

**Context and boundary.** Low-latency workloads cannot tolerate caller-thread tail spikes caused by per-shard mutexes, string copies/heap allocations on key switches, `condvar::notify_one` kernel transitions, or full-shard locking during minute cuts. On an Apple M5 Max (8 producers at ~2M ops/s, 50 ms rotations, 5 alternating rounds, zero drops), the legacy ingress measured p9999 = 30.3 µs (long tags, 2.88M hot-path heap allocations) and p9999 = 250.1 µs / max = 1.96 ms (short SSO tags, dominated by `state_mu` + `condvar::notify_one` contention).

**Choice.**
- Add cold-path `Reporter::RegisterSeries(metric_name, tags, &handle)` returning a 4-byte `SeriesHandle` and `Reporter::CreateThreadRecorder(&recorder)` returning a single-thread-owned `ThreadRecorder` backed by a pre-faulted, page-aligned, 256-byte-separated lock-free SPSC ring buffer (default `16,384` slots × 16-byte POD `Sample`).
- Provide unit-agnostic wait-free `ThreadRecorder::Record(SeriesHandle handle, int64_t value) noexcept` (zero locks, zero heap allocations, zero syscalls, zero Acquire barriers and zero atomic RMW).
- Unify the legacy `Reporter::Report(interval_us, metric_name, tags)` onto the same per-thread SPSC ring and `SeriesRegistry` via a thread-local key-to-handle cache, removing the old 32-shard mutex buffers. Inactive dynamic (`!pinned`) IDs are reclaimed into a free list after window rotation with generation-tagged samples and epoch-invalidated thread-local caches so long-lived services with rotating keys do not exhaust the registry; pre-registered (`pinned`) handles reserve their quota within `max_active_series` against dynamic `Report()` traffic.
- Switch the C++ collector to lock-free background rotation (periodic batch polling, default `500 µs` via `Config::collector_poll_interval`) instead of locking all producer shards at minute cuts. Draining rings in batches avoids cross-core cache-line ping-pong on `write_idx` (measured 15.6 ns at 100 µs and 6.4 ns at 500 µs vs 171.9 ns mean for tight spinning) while keeping boundary skew within ~500 µs of the nominal 60 s window.
- Retire thread rings in two phases (`retired` release flag on recorder/thread exit; collector drains remaining samples and folds local counters into global stats before freeing).

**Alternatives considered.** Keeping the 32-shard mutex path alongside SPSC was rejected to avoid dual ingress maintenance and because legacy callers also benefit from eliminating lock/notify/cut pauses. Epoch-stamped samples (read-only atomic epoch per call) were deferred in favor of simpler zero-shared-read background rotation; revisit if sub-millisecond minute-boundary attribution is required. Extending this architecture to the Rust SDK was subsequently implemented in [D016](#d016-adopt-per-thread-safe-rust-spsc-rings-and-series-handles).

**Reversal cost.** Rebuilding C++ consumers is required when changing `Config` / header APIs; HTTP ingestion, ClickHouse storage and Grafana require no migration. Revisit `spsc_ring_capacity`, `collector_poll_interval`, or epoch-tagged rotation if workloads exhibit ring saturation, tighter boundary accuracy requirements, or background core budget constraints. [C++ header](cpp/include/report_api/reporter.h) · [C++ ingress](cpp/src/observation_ingress.cpp) · [C++ reporter](cpp/src/reporter.cpp)

**C++ verification and measurements, 2026-12-29.** Measured on the same Apple M5 Max (18 cores, Apple Clang 21 `-O3 -DNDEBUG`, identical libc allocator and `libhdr_histogram_static.a`), alternating the pre-D015 baseline (`345a5ae`) static library against the final post-refinement / post-review D015 workspace library (`256 B` single-line hot layout, relaxed `closed` check, `500 µs` default polling, page-aligned `mlock`, and cross-minute dynamic ID reclamation). All measured rounds had zero queue-full drops and reconciled 100% of accepted observations and sums. Docker daemon was unavailable during this run, so the 1,000,000 QPS steady-state test used an in-memory batch writer rather than live ClickHouse delivery. [Detailed benchmark report](test/load-test-report-2026-12-29.md)

| Workload and metric | Baseline `345a5ae` (D012) | `D015` Legacy `Report()` | `D015` `ThreadRecorder::Record()` |
| --- | ---: | ---: | ---: |
| 1M QPS (20 workers, 10 ms tick, 3×15 s, `500 µs` default) CPU (1 core = 100%) | 14.39% `[13.48–14.56%]` | 12.61% `[12.60–13.21%]` (-12.4%) | 8.60% `[8.07–8.77%]` (-40.2%; 6.29% at `100 µs`) |
| 1M QPS Peak RSS (MiB) | 9.78 `[9.75–9.81]` | 13.55 `[13.53–13.59]` | 13.31 `[13.31–13.33]` |
| 2M ops/s long tags (>22B, 8t, 5 rounds) mean / p9999 / max | 370.5 ns / 24.6 µs / 567.2 µs | 97.2 ns / 1.83 µs / 42.9 µs | 6.2 ns / 0.33 µs / 11.6 µs |
| 2M ops/s short SSO tags (8t, 5 rounds) mean / p9999 / max | 475.1 ns / 178.4 µs / 1.89 ms | 47.3 ns / 1.54 µs / 25.4 µs | 6.0 ns / 0.33 µs / 17.2 µs |
| Hot-path heap allocations (long tags, 960k calls) | 2,879,997 (92.16 MB) | 0 (0 B) | 0 (0 B) |

The non-socket CTest suites (`types_and_config`, `accumulator_and_window`, `sender_and_reporter`, `curl_lifetime`) passed in Release, ASan+UBSan and TSan, including dynamic registration during active draining, cross-minute dynamic ID reclamation, `pinned` quota reservation, retired-ring counter folding and late `ThreadRecorder` destruction after `Reporter` teardown. `test_http_writer` (loopback bind) and `ingest_integration` (Docker) were not run in the sandbox.

**Tail-latency refinement, 2026-12-29.** Follow-up ARM64 disassembly and spike attribution showed three remaining tail contributors in the initial `128 B / 100 µs` D015 build: (1) OS interrupts and cross-cluster preemption (`EmptyCal` empty callback alone hit `11–31 µs` max on unisolated macOS), (2) `256 B` adjacent-line spatial prefetching between `ProducerState` and `ConsumerState` plus an `ldaprb` acquire load through `shared_ptr<atomic<bool>>` on every `Record()` call, and (3) `100 µs` polling causing `5×` more frequent cross-core `write_idx` `S->M` upgrades than `500 µs`. Packing all hot producer metadata into a single `alignas(256)` cache line, relaxing the hot-path `closed` check (eliminating `ldaprb`), raising default `collector_poll_interval` to `500 µs`, and adding page-aligned `Config::lock_ring_memory` (`mlock`) and `Config::worker_thread_init` (background core-affinity hook) improved 8-thread oversubscribed `ThreadRecorder::Record` from `15.5 -> 6.0–6.4 ns` mean (`2.4×`), `250 -> 125 ns` p99 (`2.0×`), and `792 [542–5,625] -> 333–500 ns` p9999 (eliminating all `>1 µs` p9999 spikes across rounds); in 5 within-cluster rounds (4 threads on the 6-core Super cluster, QoS-UI + page-aligned `mlock`), `Record()` reached `1.6 ns [1.0–2.2]` mean, `42 ns` p99, `125 ns` p999, `542 ns` p9999, and `1.88 µs` best-round max (`0` spikes `>=10 µs`). At 1M QPS (20 workers, 10 ms ticks), `100 µs` polling runs at `6.29%` CPU while the `500 µs` default runs at `8.60%` CPU due to macOS DVFS downclocking during longer sleeps (still 40% below D012's `14.39%`). Remaining `10–36 µs` max spikes on unisolated macOS match OS preemption noise and require OS core isolation (`isolcpus`/`nohz_full` on Linux) for sub-microsecond hard max bounds.

## D016. Adopt per-thread safe-Rust SPSC rings and series handles

Accepted 2026-12-29 for the Rust SDK (supersedes the Rust 32-shard mutex ingress, `Condvar` notification, lock-all-shards cut and `HashMap` window manager in [D013](#d013-add-a-synchronous-rust-sdk-with-a-private-delivery-runtime); preserves `#![forbid(unsafe_code)]`, zero new crate dependencies, [D002](#d002-end-batch-production-by-closing-the-sender-queue), [D010](#d010-exclude-warm-up-from-partial-window-loss), the private Tokio/reqwest delivery runtime, HTTP wire protocol and ClickHouse schema unchanged).

**Context and boundary.** Low-latency Rust callers experienced the same caller-thread tail bottlenecks measured before [D015](#d015-replace-c-sharded-mutex-ingress-with-per-thread-spsc-rings-and-series-handles): per-shard `Mutex` contention, `has_input` + `Condvar::notify_one()` kernel transitions, heap allocations on tags exceeding `CompactString`'s 24-byte inline limit, and lock-all-32-shards pauses during minute cuts. In `rust:bookworm` (Linux/arm64, 8 producers at ~2M ops/s, 50 ms rotations, 5 alternating rounds), the D013 ingress measured 789.1 ns mean / 24.0 µs p9999 / 440.8 µs max (long tags) and 674.5 ns mean / 85.6 µs p9999 / 254.7 µs max (short inline tags, 180 ms sys CPU).

**Choice.**
- Keep `#![forbid(unsafe_code)]` and zero new dependencies (`Cargo.lock` unchanged). Represent each SPSC slot as `#[repr(C, align(16))] struct SampleSlot { meta: AtomicU64, value: AtomicI64 }` with `Relaxed` slot stores/loads paired with `Release`/`Acquire` on 256-byte-separated `ProducerState::write_idx` and `ConsumerState::read_idx`, compiling to wait-free plain loads/stores plus `stlr`/`ldar` on ARM64 and x86-64.
- Add cold-path `Reporter::register_series(metric_name, tags) -> Result<SeriesHandle, Error>`, `Reporter::create_thread_recorder() -> Result<ThreadRecorder, Error>`, unit-agnostic `ThreadRecorder::record(handle, value) -> bool`, and `Config` options `spsc_ring_capacity` (default `16_384`, power-of-two `>= 2`), `collector_poll_interval` (default `500 µs`), and `worker_thread_init` (`Option<WorkerThreadInit>`). `ThreadRecorder` holds producer-local `Cell<u64>` cursors, making it `Send + !Sync` so Rust enforces single-thread hot-path ownership at compile time.
- Unify legacy `Reporter::report()` onto the same per-thread SPSC ring via a monomorphized thread-local zero-allocation-on-hit `LocalKeyCache` (using `try_with` for TLS teardown safety) and remove the 32-shard mutex buffers.
- Switch `WindowManager` to O(1) `Vec<Option<WindowSlot>>` indexing by `series_id`, reserving `pinned` handle quota inside `max_active_series` and reconciling mid-window dynamic-to-pinned promotions eagerly via `WindowManager::mark_pinned` during `sync_meta`.
- Switch the collector to lock-free periodic polling (`500 µs` default) with collector-exclusive `CollectorState` (no mutex on steady-state drain) and a two-recording-rotation grace period (`FLAG_INACTIVE_ONCE`) before reclaiming inactive dynamic (`!pinned`) IDs so warm-up keys and newly registered keys never lose in-flight samples across rotations; any stale-generation sample is counted in `dropped_observations`.

**Alternatives considered.** Relaxing `#![forbid(unsafe_code)]` to add per-ring `mlock`/`munlock` FFI (matching C++ `Config::lock_ring_memory`) was rejected to preserve the crate's zero-`unsafe`, zero-new-dependency guarantee; eager slot initialization pre-faults every ring page at attachment, and Linux deployments needing page pinning can call `mlockall` at process startup. Replacing the monomorphized `LocalKeyCache` with stdlib `HashMap + Borrow<dyn SeriesKeyRef>` was A/B benchmarked and rejected because trait-object indirect dispatch regressed legacy `report()` 1M QPS CPU from `20.60%` to `23.20%` (+12.6%) and added `+4.0 ns` on short-tag hits.

**Reversal cost.** Recompiling Rust consumers is required if they construct `Config` without `..Default::default()`; existing `..Default::default()` callers and `Reporter::report()` call sites remain source-compatible, and HTTP/ClickHouse/Grafana require no migration. [Rust lib](rust/src/lib.rs) · [Rust ingress](rust/src/ingress.rs) · [Rust collector](rust/src/collector.rs) · [Rust reporter](rust/src/reporter.rs)

**Rust verification and measurements, 2026-12-29.** Measured inside `rust:bookworm` (`Linux 6.12.76-linuxkit aarch64`, 18 vCPU on Apple M5 Max, `rustc 1.100.1 --release`), strictly alternating baseline `f59c05a` (D013) against the final post-review/post-simplification D016 crate. All 46 measured rounds had zero queue-full drops and reconciled 100% of accepted observations and sums (in-memory collector harness; live ClickHouse integration was not run in this pass). `Instant::now()` Linux vDSO empty calibration measured `28.4 ns` (8t) / `29.2 ns` (4t) mean. [Detailed benchmark report](test/load-test-report-2026-12-29.md#六rust-sdkd016-safe-rust-per-thread-spsc性能测试报告)

| Workload and metric | Baseline `f59c05a` (D013) | `D016` Legacy `report()` | `D016` `ThreadRecorder::record()` |
| --- | ---: | ---: | ---: |
| 1M QPS (20 workers, 10 ms tick, 3×15 s) CPU (1 core = 100%) | 23.33% `[22.60–23.46%]` | 20.86% `[20.60–21.39%]` (-10.6%) | 13.27% `[13.27–13.32%]` (-43.1%; 12.70% at `100 µs`) |
| 1M QPS Peak RSS (MiB) | 3.79 `[3.77–3.82]` | 7.34 `[7.33–7.86]` | 7.52 `[6.00–7.78]` |
| 2M ops/s long tags (>24B, 8t, 5 rounds) mean (net) / p999 / p9999 / max | 789.1 (760.7) ns / 12.3 µs / 24.0 µs / 440.8 µs | 245.4 (217.0) ns / 0.83 µs / 5.21 µs / 53.5 µs | 41.6 (13.2) ns / 0.63 µs / 1.17 µs / 20.8 µs |
| 2M ops/s short inline tags (8t, 5 rounds) mean (net) / p999 / p9999 / max | 674.5 (646.1) ns / 13.6 µs / 85.6 µs / 254.7 µs | 66.8 (38.4) ns / 0.71 µs / 1.33 µs / 33.3 µs | 42.1 (13.7) ns / 0.63 µs / 1.08 µs / 14.3 µs |
| 4t low-contention (5 rounds) mean (net) / p99 / p999 / max | — | — | 34.2 (5.0) ns / 42 ns / 250 ns / 15.1 µs |
| `reporter_bench` `active_series_2000` / `handle_uniform` | 64.4 ns (15.5M/s) / — | — (16.7M/s uniform) | 4.4 ns (225.6M/s) / 7.5 ns (87.9M/s) |

Two independent read-only `research` reviews (`Rust SPSC Reviewer` and `Rust Simplification Auditor`) audited memory ordering, `#![forbid(unsafe_code)]` safety, lifecycle edge cases and complexity; all P1/P2/P3 findings (two-rotation dynamic reclamation grace period, eager `mark_pinned` quota reconciliation, dead `attach_failed` / `BatchWriter::close` / `WorkerOptions` / `active_bitmap` / duplicated `RingProducer` fields) were fixed with regression tests. The final crate passed `cargo fmt --check`, `cargo clippy --locked --all-targets -- -D warnings`, 29 library tests, 2 example tests, 2 doc tests and `cargo bench --locked --bench reporter_bench` in `rust:bookworm`.
