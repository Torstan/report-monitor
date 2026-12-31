#![forbid(unsafe_code)]
//! Bounded, asynchronous aggregation of nonnegative observations into UTC minute batches.
//! Share a [Reporter] across callers and call [Reporter::close] at service shutdown.
//!
//! ```no_run
//! use report_api::{Config, HttpConfig, Reporter};
//! use std::time::Duration;
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let reporter = Reporter::new(Config {
//!     namespace: "service".into(),
//!     service_name: "web".into(),
//!     http: HttpConfig { endpoint: "http://localhost:18080".into(), ..Default::default() },
//!     ..Default::default()
//! })?;
//! // Ultra-low-latency path (lock-free, zero-allocation hot thread):
//! let handle = reporter.register_series("user_req", ["succ"])?;
//! let recorder = reporter.create_thread_recorder()?;
//! recorder.record(handle, 10);
//! // Legacy convenience path (reuses per-thread SPSC ring via thread-local cache):
//! reporter.report(10, "user_req", ["succ"]);
//! reporter.close(Some(Duration::from_secs(5)))?;
//! # Ok(()) }
//! ```

mod accumulator;
mod collector;
mod http_writer;
mod ingress;
mod reporter;
mod sender;
mod stats;
mod types;

pub use reporter::{Reporter, ThreadRecorder};
pub use types::{
    CloseError, Config, Error, HttpConfig, ReporterStats, SeriesHandle, Tags, WorkerRole,
    WorkerThreadInit,
};

#[cfg(test)]
mod collector_tests;
#[cfg(test)]
mod contract_tests;
