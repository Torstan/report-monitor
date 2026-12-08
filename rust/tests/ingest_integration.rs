use report_api::{Config, HttpConfig, Reporter};
use serde_json::{json, Value};
use std::env;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use uuid::Uuid;

// Simulate losing the first acknowledgement AFTER ClickHouse committed the insert.
// Return 503 on that attempt and pass through the next acknowledgement.
async fn replay_after_commit(listener: TcpListener, url: String) -> Value {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let mut first = None;
    for attempt in 0..2 {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut input = BufReader::new(&mut stream);
        let mut line = String::new();
        input.read_line(&mut line).await.unwrap();
        assert_eq!(line, "POST /v1/metrics/batches HTTP/1.1\r\n");
        let mut request = client.post(&url).header("Content-Type", "application/json");
        let mut length = None;
        loop {
            line.clear();
            assert_ne!(input.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            if name.eq_ignore_ascii_case("content-length") {
                length = Some(value.trim().parse::<usize>().unwrap());
            }
            if name.eq_ignore_ascii_case("authorization") {
                request = request.header("Authorization", value.trim());
            }
        }
        let mut body = vec![0; length.unwrap()];
        input.read_exact(&mut body).await.unwrap();
        let payload: Value = serde_json::from_slice(&body).unwrap();
        if let Some(first) = &first {
            assert_eq!(first, &payload);
        } else {
            first = Some(payload);
        }
        assert_eq!(request.body(body).send().await.unwrap().status(), 200);
        let status = if attempt == 0 { "503 Retry" } else { "200 OK" };
        stream
            .write_all(
                format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
    }
    first.unwrap()
}

#[tokio::test]
#[ignore = "requires the Report API HTTP service and ClickHouse"]
async fn complete_minute_and_deduplication_over_http() {
    let base = env::var("REPORT_API_TEST_INGEST_URL").expect("set REPORT_API_TEST_INGEST_URL");
    let base = base.trim_end_matches('/');
    let token = env::var("REPORT_API_TEST_BEARER_TOKEN").unwrap_or_default();
    let namespace = format!("rust-integration-{}", Uuid::new_v4());
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let reporter = Reporter::new(Config {
        namespace: namespace.clone(),
        service_name: "ingest".into(),
        http: HttpConfig {
            endpoint: format!("http://{}", proxy.local_addr().unwrap()),
            bearer_token: token.clone(),
            ..Default::default()
        },
        ..Default::default()
    })
    .unwrap();
    let forwarded = tokio::spawn(replay_after_commit(
        proxy,
        format!("{base}/v1/metrics/batches"),
    ));
    let deadline = Instant::now() + Duration::from_secs(130);
    while reporter.stats().accepted_observations == 0 {
        assert!(Instant::now() < deadline, "window did not open");
        reporter.report(0, "window_probe", []);
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    reporter.report(0, "request", ["succ"]);
    reporter.report(100_000_001, "request", ["succ"]);
    let mut batch = tokio::time::timeout_at(deadline.into(), forwarded)
        .await
        .unwrap()
        .unwrap();
    // The final 200 has been sent. Drain the worker and inspect both attempts.
    reporter.close(Some(Duration::from_secs(5))).unwrap();
    let s = reporter.stats();
    assert_eq!(
        (
            s.insert_attempts,
            s.insert_failures,
            s.insert_successes,
            s.pending_rows
        ),
        (2, 1, 1, 0)
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let post = |path: &str| {
        let req = client.post(format!("{base}{path}"));
        if token.is_empty() {
            req
        } else {
            req.bearer_auth(&token)
        }
    };
    let query =
        |sql: &str| post("/v1/query").json(&json!({"sql": sql, "params": {"ns": namespace}}));
    let rows: Value = query("SELECT service_name, host, env, tag1, tag2, tag3, tag4, tag5, count, sum, min, max, p50, p99, p995, histogram_overflow_count, toUnixTimestamp64Milli(timestamp) FROM metrics.realtime_metric WHERE namespace=@ns AND metric_name='request'")
        .send().await.unwrap().error_for_status().unwrap().json().await.unwrap();
    let at = batch["rows"][0]["timestamp_ms_utc"].as_i64().unwrap();
    assert_eq!(at % 60000, 0);
    assert_eq!(
        rows["rows"],
        json!([[
            "ingest",
            hostname::get().unwrap().to_str().unwrap(),
            env::var("APP_ENV").unwrap_or_default(),
            "succ",
            "",
            "",
            "",
            "",
            2,
            100000001,
            0,
            100000001,
            1,
            100139007,
            100139007,
            1,
            at
        ]])
    );

    if !token.is_empty() {
        for (path, body) in [
            ("/v1/metrics/batches", batch.clone()),
            ("/v1/query", json!({"sql":"SELECT 1"})),
        ] {
            assert_eq!(
                client
                    .post(format!("{base}{path}"))
                    .json(&body)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                401
            );
        }
    }
    batch["flush_id"] = Uuid::new_v4().to_string().into();
    assert_eq!(
        post("/v1/metrics/batches")
            .json(&batch)
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let copies: Value = query(
        "SELECT count() FROM metrics.realtime_metric WHERE namespace=@ns AND metric_name='request'",
    )
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(copies["rows"], json!([[2]]));
}
