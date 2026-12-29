use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use url::Url;

pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const DEFAULT_MAX_ACTIVE_SERIES: usize = 2000;
pub(crate) const DEFAULT_MAX_PENDING_BATCHES: usize = 10;
pub(crate) const DEFAULT_SPSC_RING_CAPACITY: usize = 16_384;
pub(crate) const DEFAULT_COLLECTOR_POLL_INTERVAL: Duration = Duration::from_micros(500);

/// Background worker identity passed to [`WorkerThreadInit`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerRole {
    Collector,
    Sender,
}

/// Optional callback invoked once on each background worker thread at startup
/// (for example to pin housekeeping threads onto dedicated CPU cores).
#[derive(Clone)]
pub struct WorkerThreadInit(pub(crate) Arc<dyn Fn(WorkerRole) + Send + Sync>);

impl WorkerThreadInit {
    pub fn new(f: impl Fn(WorkerRole) + Send + Sync + 'static) -> Self {
        Self(Arc::new(f))
    }

    pub(crate) fn invoke(&self, role: WorkerRole) {
        (self.0)(role);
    }
}

impl PartialEq for WorkerThreadInit {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for WorkerThreadInit {}

impl fmt::Debug for WorkerThreadInit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WorkerThreadInit(..)")
    }
}

/// Opaque handle returned by [`Reporter::register_series`](crate::Reporter::register_series)
/// for lock-free, zero-allocation hot-path recording.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SeriesHandle {
    pub(crate) id: u32,
}

impl SeriesHandle {
    pub const INVALID: Self = Self { id: u32::MAX };

    #[inline]
    pub const fn is_valid(self) -> bool {
        self.id != u32::MAX
    }
}

impl Default for SeriesHandle {
    fn default() -> Self {
        Self::INVALID
    }
}

#[derive(Clone, Default, PartialEq, Eq)]
pub struct HttpConfig {
    pub endpoint: String,
    pub bearer_token: String,
    pub dial_timeout: Duration,
    pub request_timeout: Duration,
}

#[derive(Clone, Default, PartialEq, Eq)]
pub struct Config {
    pub namespace: String,
    pub service_name: String,
    pub http: HttpConfig,
    pub max_active_series: usize,
    pub max_pending_batches: usize,
    pub spsc_ring_capacity: usize,
    pub collector_poll_interval: Duration,
    pub worker_thread_init: Option<WorkerThreadInit>,
}

impl Config {
    pub(crate) fn normalize(mut self) -> Result<Self, Error> {
        if self.namespace.is_empty() || self.service_name.is_empty() {
            return Err(Error("namespace and service name are required".into()));
        }
        if !valid_endpoint(&self.http.endpoint) {
            return Err(Error(
                "expected an absolute HTTP(S) base URL without credentials, query, fragment or IPv6 zone identifier"
                    .into(),
            ));
        }
        if self.http.bearer_token.bytes().any(|b| b.is_ascii_control()) {
            return Err(Error(
                "HTTP bearer token contains a control character".into(),
            ));
        }
        if self.spsc_ring_capacity != 0
            && (self.spsc_ring_capacity < 2 || !self.spsc_ring_capacity.is_power_of_two())
        {
            return Err(Error(
                "spsc_ring_capacity must be a power of two at least 2".into(),
            ));
        }
        if self.http.dial_timeout.is_zero() {
            self.http.dial_timeout = DEFAULT_TIMEOUT;
        }
        if self.http.request_timeout.is_zero() {
            self.http.request_timeout = DEFAULT_TIMEOUT;
        }
        if self.max_active_series == 0 {
            self.max_active_series = DEFAULT_MAX_ACTIVE_SERIES;
        }
        if self.max_pending_batches == 0 {
            self.max_pending_batches = DEFAULT_MAX_PENDING_BATCHES;
        }
        if self.spsc_ring_capacity == 0 {
            self.spsc_ring_capacity = DEFAULT_SPSC_RING_CAPACITY;
        }
        if self.collector_poll_interval.is_zero() {
            self.collector_poll_interval = DEFAULT_COLLECTOR_POLL_INTERVAL;
        }
        Ok(self)
    }
}

fn valid_endpoint(raw: &str) -> bool {
    // URL's browser-style parser otherwise repairs empty authorities, ports and bad escapes.
    let Some((scheme, rest)) = raw.split_once("://") else {
        return false;
    };
    let authority = rest.split('/').next().unwrap_or_default();
    if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
        || authority.is_empty()
        || authority.contains('@')
        || authority.ends_with(':')
        || raw
            .bytes()
            .any(|b| b.is_ascii_control() || matches!(b, b' ' | b'?' | b'#' | b'\\'))
    {
        return false;
    }
    let bytes = raw.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if b == b'%'
            && !bytes
                .get(i + 1..i + 3)
                .is_some_and(|digits| digits.iter().all(u8::is_ascii_hexdigit))
        {
            return false;
        }
    }
    Url::parse(raw).is_ok_and(|url| url.has_host() && url.port() != Some(0))
}

/// Five positional tags. Missing positions are stored as empty strings.
///
/// ```compile_fail
/// let tags = report_api::Tags::from(["1", "2", "3", "4", "5", "6"]);
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tags<'a>(pub(crate) [&'a str; 5]);

macro_rules! tags_from_array {
    ($($n:literal),*) => {$(
        impl<'a> From<[&'a str; $n]> for Tags<'a> {
            fn from(tags: [&'a str; $n]) -> Self {
                let mut result = Self::default();
                result.0[..$n].copy_from_slice(&tags);
                result
            }
        }
    )*};
}
tags_from_array!(0, 1, 2, 3, 4, 5);

impl<'a> TryFrom<&'a [&'a str]> for Tags<'a> {
    type Error = Error;
    fn try_from(tags: &'a [&'a str]) -> Result<Self, Error> {
        let mut result = Self::default();
        result
            .0
            .get_mut(..tags.len())
            .ok_or_else(|| Error("at most five tags are supported".into()))?
            .copy_from_slice(tags);
        Ok(result)
    }
}

/// Counters include collector work completed so far. Pending rows include the batch in flight.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReporterStats {
    pub dropped_queue_full_observations: u64,
    pub accepted_observations: u64,
    pub dropped_partial_window_observations: u64,
    pub invalid_intervals: u64,
    pub dropped_new_series: u64,
    pub dropped_observations: u64,
    pub histogram_overflows: u64,
    pub sum_overflows: u64,
    pub active_series: i64,
    pub pending_batches: i64,
    pub pending_rows: i64,
    pub dropped_batches: u64,
    pub dropped_rows: u64,
    pub insert_attempts: u64,
    pub insert_failures: u64,
    pub insert_successes: u64,
    pub last_insert_success_at: Option<SystemTime>,
    pub last_insert_error: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error(pub(crate) String);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Error {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CloseError(pub(crate) String);

impl fmt::Display for CloseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for CloseError {}
