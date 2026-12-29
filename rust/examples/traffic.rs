use report_api::{Config, HttpConfig, Reporter};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    mpsc, Arc,
};
use std::thread;
use std::time::{Duration, Instant};

#[inline(always)]
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn parse_qps(mut args: impl Iterator<Item = String>) -> Result<u64, &'static str> {
    const USAGE: &str = "use --qps or -qps with a positive integer";
    let Some(arg) = args.next() else {
        return Ok(1_000_000);
    };
    let (flag, inline) = arg
        .split_once('=')
        .map_or((arg.as_str(), None), |(f, v)| (f, Some(v)));
    if !matches!(flag, "--qps" | "-qps") {
        return Err(USAGE);
    }
    let value = inline
        .map(str::to_owned)
        .or_else(|| args.next())
        .ok_or(USAGE)?;
    let qps: u64 = value.parse().map_err(|_| USAGE)?;
    if qps == 0 || qps > i64::MAX as u64 || args.next().is_some() {
        return Err(USAGE);
    }
    Ok(qps)
}

#[derive(Clone, Copy)]
struct Schedule {
    qps: u64,
    workers: u64,
    ticks: u64,
}

impl Schedule {
    fn new(qps: u64) -> Self {
        Self {
            qps,
            workers: (qps / 100).clamp(1, 20),
            ticks: qps.min(100),
        }
    }

    fn batch(self, worker: u64, remainder: &mut u64) -> u64 {
        *remainder += self.qps / self.workers + u64::from(worker < self.qps % self.workers);
        let batch = *remainder / self.ticks;
        *remainder %= self.ticks;
        batch
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let schedule = Schedule::new(parse_qps(std::env::args().skip(1))?);
    let reporter = Reporter::new(Config {
        namespace: "service".into(),
        service_name: "test-report-server".into(),
        http: HttpConfig {
            endpoint: std::env::var("INGEST_ENDPOINT")
                .ok()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "http://localhost:18180".into()),
            bearer_token: std::env::var("HTTP_AUTH_TOKEN").unwrap_or_default(),
            ..Default::default()
        },
        ..Default::default()
    })?;
    let stopped = Arc::new(AtomicBool::new(false));
    let (stop, signal) = mpsc::channel();
    let stop_flag = stopped.clone();
    ctrlc::set_handler(move || {
        stop_flag.store(true, Relaxed);
        let _ = stop.send(());
    })?;
    let started = Instant::now();
    let total = AtomicU64::new(0);
    let period = Duration::from_nanos(1_000_000_000 / schedule.ticks);
    println!(
        "traffic started: namespace=service service=test-report-server metric=user_req rate={}/s",
        schedule.qps
    );
    thread::scope(|scope| {
        for worker in 0..schedule.workers {
            let (reporter, total, stopped) = (&reporter, &total, &stopped);
            scope.spawn(move || {
                let mut rng = worker + 1;
                let mut remainder = 0;
                let mut due = started + period;
                while !stopped.load(Relaxed) {
                    thread::sleep(due.saturating_duration_since(Instant::now()));
                    // Skip elapsed ticks after a scheduling delay. All workers stay on the same grid.
                    let now = Instant::now();
                    let phase = (now - started).as_nanos() % period.as_nanos();
                    due = now + period - Duration::from_nanos(phase as u64);
                    let mut made = 0;
                    for _ in 0..schedule.batch(worker, &mut remainder) {
                        if stopped.load(Relaxed) {
                            break;
                        }
                        let result = splitmix64(&mut rng) % 20;
                        if result < 18 {
                            let val = (5_000 + (splitmix64(&mut rng) % 245_001)) as i64;
                            reporter.report(val, "user_req", ["succ"]);
                        } else {
                            let reason = if result == 18 { "timeout" } else { "upstream" };
                            let val = (100_000 + (splitmix64(&mut rng) % 900_001)) as i64;
                            reporter.report(val, "user_req", ["fail", reason]);
                        }
                        made += 1;
                    }
                    total.fetch_add(made, Relaxed);
                }
            });
        }
        let mut last = (started, 0);
        while let Err(mpsc::RecvTimeoutError::Timeout) =
            signal.recv_timeout(Duration::from_secs(10))
        {
            let now = Instant::now();
            let count = total.load(Relaxed);
            println!(
                "traffic stats: target_qps={} actual_qps={:.1} total_reports={count}",
                schedule.qps,
                (count - last.1) as f64 / (now - last.0).as_secs_f64()
            );
            println!("reporter stats: {:?}", reporter.stats());
            last = (now, count);
        }
    });
    let count = total.load(Relaxed);
    println!(
        "traffic stopped: total_reports={count} average_qps={:.1}",
        count as f64 / started.elapsed().as_secs_f64()
    );
    let result = reporter.close(Some(Duration::from_secs(10)));
    println!("final stats: {:?}", reporter.stats());
    Ok(result?)
}

fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1);
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_both_flag_forms_and_rejects_invalid_rates() {
        let parse = |args: &[&str]| parse_qps(args.iter().map(|s| s.to_string()));
        assert_eq!(parse(&[]), Ok(1_000_000));
        for flag in ["--qps", "-qps"] {
            assert_eq!(parse(&[flag, "20000"]), Ok(20000));
            assert_eq!(parse(&[&format!("{flag}=7")]), Ok(7));
        }
        for args in [
            &["--qps", "0"][..],
            &["-qps", "-1"],
            &["3"],
            &["-qps"],
            &["-qps", "1", "2"],
        ] {
            assert!(parse(args).is_err());
        }
    }

    #[test]
    fn workers_share_exact_rate_including_remainders() {
        for qps in [1, 99, 100, 199, 1001, 2003, 1_000_000] {
            let schedule = Schedule::new(qps);
            assert_eq!(schedule.workers, (qps / 100).clamp(1, 20));
            let mut calls = 0;
            for worker in 0..schedule.workers {
                let mut remainder = 0;
                for _ in 0..schedule.ticks {
                    let n = schedule.batch(worker, &mut remainder);
                    if qps == 1_000_000 {
                        assert_eq!(n, 500);
                    }
                    calls += n;
                }
            }
            assert_eq!(calls, qps);
        }
    }
}
