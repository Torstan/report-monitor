use crate::types::Tags;
use compact_str::CompactString;
use hdrhistogram::Histogram;
use serde::Serialize;

const MAX_TRACKABLE_US: i64 = 100_000_000;

#[derive(Clone, Default, Hash, Eq, PartialEq, Ord, PartialOrd, Serialize)]
pub(crate) struct SeriesKey {
    pub metric_name: CompactString,
    pub tags: [CompactString; 5],
}

impl SeriesKey {
    pub fn new(name: &str, tags: Tags<'_>) -> Self {
        Self {
            metric_name: name.into(),
            tags: tags.0.map(CompactString::from),
        }
    }

    #[inline]
    pub fn matches(&self, name: &str, tags: Tags<'_>) -> bool {
        self.metric_name == name && self.tags == tags.0
    }
}

#[derive(Serialize)]
pub(crate) struct MetricRow {
    #[serde(flatten)]
    pub key: SeriesKey,
    pub sum: i64,
    pub count: i64,
    pub min: i64,
    pub p50: i64,
    pub p99: i64,
    pub p995: i64,
    pub max: i64,
    pub histogram_overflow_count: i64,
    pub timestamp_ms_utc: i64,
}

pub(crate) struct Accumulator {
    histogram: Histogram<u64>,
    sum: i64,
    min: i64,
    max: i64,
    overflows: i64,
}

impl Accumulator {
    pub fn new() -> Self {
        Self {
            histogram: Histogram::new_with_bounds(1, MAX_TRACKABLE_US as u64, 2).unwrap(),
            sum: 0,
            min: i64::MAX,
            max: 0,
            overflows: 0,
        }
    }

    /// Returns (histogram overflow, exact sum overflow). Negative values are rejected at intake.
    pub fn observe(&mut self, value: i64) -> (bool, bool) {
        self.histogram
            .record(value.clamp(1, MAX_TRACKABLE_US) as u64)
            .expect("clamped HDR input");
        self.min = self.min.min(value);
        self.max = self.max.max(value);
        let overflow = value > MAX_TRACKABLE_US;
        self.overflows += i64::from(overflow);
        let sum_overflow = value > i64::MAX - self.sum;
        self.sum = self.sum.saturating_add(value);
        (overflow, sum_overflow)
    }

    pub fn count(&self) -> u64 {
        self.histogram.len()
    }

    fn percentile(&self, percentile: f64) -> i64 {
        // The reporting contract rounds the rank to nearest. Rust HDR rounds up.
        // Use the middle of the rank's interval to avoid floating-point rounding into the next bucket.
        let count = self.count() as f64;
        let rank = ((percentile / 100.0 * count) + 0.5).floor().max(1.0);
        self.histogram
            .value_at_percentile(100.0 * (rank - 0.5) / count) as i64
    }

    pub fn row(&self, key: SeriesKey, timestamp_ms_utc: i64) -> MetricRow {
        MetricRow {
            key,
            sum: self.sum,
            count: self.count() as i64,
            min: self.min,
            p50: self.percentile(50.0),
            p99: self.percentile(99.0),
            p995: self.percentile(99.5),
            max: self.max,
            histogram_overflow_count: self.overflows,
            timestamp_ms_utc,
        }
    }
}
