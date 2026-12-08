#![forbid(unsafe_code)]
//! Bounded, asynchronous aggregation of request latency into UTC minute batches.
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
//! reporter.report(10, "user_req", ["succ"]);
//! reporter.close(Some(Duration::from_secs(5)))?;
//! # Ok(()) }
//! ```

mod accumulator;
mod http_writer;
mod ingress;
mod reporter;
mod sender;
mod types;
mod window;

pub use reporter::Reporter;
pub use types::{CloseError, Config, Error, HttpConfig, ReporterStats, Tags};

#[cfg(test)]
mod contract_tests;
