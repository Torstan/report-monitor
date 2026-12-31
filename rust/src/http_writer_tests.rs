use super::*;
use crate::accumulator::SeriesKey;
use crate::contract_tests::config;
use crate::sender::tests::batch;
use crate::Tags;
use rcgen::generate_simple_self_signed;
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio_rustls::rustls::pki_types::PrivatePkcs8KeyDer;
use tokio_rustls::{rustls, TlsAcceptor};

async fn read_request(socket: &mut (impl AsyncRead + Unpin)) -> (String, Value) {
    let mut reader = BufReader::new(socket);
    let mut headers = String::new();
    loop {
        let mut line = String::new();
        assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        headers.push_str(&line);
    }
    let len = headers
        .lines()
        .find_map(|l| {
            l.to_ascii_lowercase()
                .strip_prefix("content-length: ")
                .map(|s| s.parse::<usize>().unwrap())
        })
        .unwrap();
    let mut body = vec![0; len];
    reader.read_exact(&mut body).await.unwrap();
    (headers, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn tls_trust_prefix_headers_and_exact_json() {
    let rcgen::CertifiedKey { cert, key_pair } =
        generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let tls = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            PrivatePkcs8KeyDer::from(key_pair.serialize_der()).into(),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(tls));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = config();
    cfg.http.endpoint = format!(
        "https://localhost:{}/prefix/",
        listener.local_addr().unwrap().port()
    );
    cfg.http.bearer_token = "demo-token".into();
    let cfg = cfg.normalize().unwrap();
    let server = tokio::spawn(async move {
        let (first, _) = listener.accept().await.unwrap();
        assert!(acceptor.accept(first).await.is_err());
        let (next, _) = listener.accept().await.unwrap();
        let mut connection = acceptor.accept(next).await.unwrap();
        let req = read_request(&mut connection).await;
        connection
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK")
            .await
            .unwrap();
        req
    });
    let mut batch = batch("batch-1", 1);
    let row = &mut batch.rows[0];
    row.key = SeriesKey::new("请求", Tags::from(["succ", "a\"b"]));
    row.sum = 9007199254740993;
    row.count = 2;
    row.min = 0;
    row.p50 = 1;
    row.p99 = 8;
    row.p995 = 9;
    row.max = row.sum;
    row.histogram_overflow_count = 1;
    row.timestamp_ms_utc = 1700000000123;
    let mut w = HttpWriter::new(&cfg, "host".into(), "prod".into()).unwrap();
    assert!(matches!(
        w.write(&batch, &Abort::default()).await,
        Err(WriteError::Retry(_))
    ));
    w.client = client_builder(&cfg.http, &w.url)
        .add_root_certificate(reqwest::Certificate::from_der(cert.der()).unwrap())
        .build()
        .unwrap();
    w.write(&batch, &Abort::default()).await.unwrap();
    let (headers, payload) = server.await.unwrap();
    assert!(headers.starts_with("POST /prefix/v1/metrics/batches HTTP/1.1\r\n"));
    assert!(headers
        .to_ascii_lowercase()
        .contains("content-type: application/json\r\n"));
    assert!(headers
        .to_ascii_lowercase()
        .contains("authorization: bearer demo-token\r\n"));
    assert_eq!(
        payload,
        json!({"flush_id":"batch-1","namespace":"service","service_name":"test-report-server",
        "host":"host","env":"prod","rows":[{"metric_name":"请求","tags":["succ","a\"b","","",""],
        "sum":9007199254740993i64,"count":2,"min":0,"p50":1,"p99":8,"p995":9,"max":9007199254740993i64,
        "histogram_overflow_count":1,"timestamp_ms_utc":1700000000123i64}]})
    );
}

#[tokio::test]
async fn classifies_http_status_without_following_redirects_or_waiting_for_error_body() {
    for code in [307, 400, 401, 403, 404, 408, 413, 415, 429, 500, 503] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = config();
        cfg.http.endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            read_request(&mut stream).await;
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 {code} status\r\nLocation: /wrong\r\nContent-Length: 20\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            // Only the client can finish this exchange.
            assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
        });
        let mut w =
            HttpWriter::new(&cfg.normalize().unwrap(), String::new(), String::new()).unwrap();
        let err = tokio::time::timeout(
            Duration::from_secs(2),
            w.write(&batch("id", 1), &Abort::default()),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(
            matches!(err, WriteError::Retry(_)),
            matches!(code, 408 | 429 | 500..=599)
        );
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn request_timeout_releases_stalled_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = config();
    cfg.http.endpoint = format!("http://{}", listener.local_addr().unwrap());
    cfg.http.request_timeout = Duration::from_millis(250);
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        read_request(&mut stream).await;
        assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
    });
    let mut w = HttpWriter::new(&cfg.normalize().unwrap(), String::new(), String::new()).unwrap();
    assert!(matches!(
        w.write(&batch("stalled", 1), &Abort::default()).await,
        Err(WriteError::Retry(_))
    ));
    tokio::time::timeout(Duration::from_secs(2), server)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn cancellation_while_draining_a_small_200_body_keeps_the_acknowledgement() {
    use crate::sender::Sender;
    use crate::stats::StatsCounters;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = config();
    cfg.http.endpoint = format!("http://{}", listener.local_addr().unwrap());
    let writer = HttpWriter::new(&cfg.normalize().unwrap(), String::new(), String::new()).unwrap();
    let stats = Arc::new(StatsCounters::default());
    let sender = Sender::new(1, stats.clone());
    sender.enqueue(batch("accepted", 1));
    sender.close_queue();
    let stall = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        read_request(&mut stream).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nx")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        sender.abort();
    };
    let (_, ()) = tokio::join!(sender.run(writer), stall);
    let s = stats.snapshot_shared();
    assert_eq!(
        (s.insert_successes, s.pending_rows, s.insert_failures),
        (1, 0, 0)
    );
}

#[tokio::test]
async fn sends_loopback_direct_and_remote_through_the_environment_proxy() {
    const CHILD_PORT: &str = "REPORT_API_PROXY_FIXTURE_PORT";
    let cases = |port| {
        [
            ("127.0.0.1", port, true),
            ("localhost", port, true),
            ("service.invalid", port, true),
            ("service.invalid", 8081, false),
            ("child.wild.invalid", port, true),
            ("sub.invalid", port, false),
            ("child.sub.invalid", port, true),
            ("bare.invalid", port, true),
            ("child.bare.invalid", port, true),
        ]
    };
    if let Ok(port) = std::env::var(CHILD_PORT) {
        let origin = format!("127.0.0.1:{port}").parse().unwrap();
        for (host, dest_port, _) in cases(port.parse().unwrap()) {
            let mut cfg = config();
            cfg.http.endpoint = format!("http://{host}:{dest_port}");
            let cfg = cfg.normalize().unwrap();
            let mut writer = HttpWriter::new(&cfg, String::new(), String::new()).unwrap();
            writer.client = client_builder(&cfg.http, &writer.url)
                .resolve(host, origin)
                .build()
                .unwrap();
            writer
                .write(&batch("proxy", 1), &Abort::default())
                .await
                .unwrap();
        }
        return;
    }
    // Isolate process-wide proxy variables. The fixture is both origin and proxy:
    // direct requests have an origin-form target, proxied requests an absolute URI.
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = server.local_addr().unwrap().port();
    let proxy = format!("http://127.0.0.1:{port}");
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "http_writer::tests::sends_loopback_direct_and_remote_through_the_environment_proxy",
        ])
        .env(CHILD_PORT, port.to_string())
        .env("HTTP_PROXY", &proxy)
        .env("http_proxy", &proxy)
        .env(
            "NO_PROXY",
            format!("service.invalid:{port},*.wild.invalid,.sub.invalid,bare.invalid"),
        )
        .env_remove("no_proxy")
        .spawn()
        .unwrap();
    let mut targets = Vec::new();
    let mut expected = Vec::new();
    for (host, dest_port, direct) in cases(port) {
        let (mut socket, _) = tokio::time::timeout(Duration::from_secs(8), server.accept())
            .await
            .unwrap()
            .unwrap();
        let (headers, _) = read_request(&mut socket).await;
        targets.push(headers.lines().next().unwrap().to_owned());
        let path = "/v1/metrics/batches";
        let target = if direct {
            path.to_owned()
        } else {
            format!("http://{host}:{dest_port}{path}")
        };
        expected.push(format!("POST {target} HTTP/1.1"));
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
    }
    assert!(child.wait().unwrap().success());
    assert_eq!(targets, expected);
}
