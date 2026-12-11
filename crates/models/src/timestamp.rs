//! A timestamp whose complete value space is exactly signed Unix nanoseconds.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The validated internal timestamp and its boundary conversions.
//! - **Depends on.** Chrono and serialization primitives.
//! - **Must not know.** Domain clocks, scheduling, runtime state or transport behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{
    fmt,
    str::FromStr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use chrono::{DateTime, SecondsFormat, Utc};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::sync::atomic::{AtomicI64, Ordering};
use rkyv::{
    Archive, Archived, Deserialize as RkyvDeserialize, Place, Serialize as RkyvSerialize,
    rancor::Fallible,
    with::{ArchiveWith, DeserializeWith, SerializeWith},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer, ser::Error as _};
use thiserror::Error;

#[derive(Debug, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "timestamp parsing and arithmetic return pure conversion refusals"
    )
)]
pub enum TimestampError {
    #[error("invalid RFC 3339 timestamp: {0}")]
    InvalidRfc3339(#[source] chrono::ParseError),
    #[error("timestamp '{timestamp}' is outside the signed Unix-nanosecond range")]
    OutsideUnixNanosecondRange { timestamp: DateTime<Utc> },
    #[error("system time {time:?} is outside the signed Unix-nanosecond range")]
    SystemTimeOutsideUnixNanosecondRange { time: SystemTime },
    #[error("timestamp arithmetic leaves the signed Unix-nanosecond range")]
    ArithmeticOverflow,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct Timestamp(#[rkyv(with = UnixNanoseconds)] DateTime<Utc>);

impl Timestamp {
    pub fn now() -> Self {
        Self::try_from(Utc::now()).assured(
            "supported Nervix hosts keep their system clock inside the signed Unix-nanosecond \
             range",
        )
    }

    pub const fn as_datetime(&self) -> &DateTime<Utc> {
        &self.0
    }

    pub const fn into_datetime(self) -> DateTime<Utc> {
        self.0
    }

    pub fn from_unix_nanos(unix_nanos: i64) -> Self {
        Self(DateTime::from_timestamp_nanos(unix_nanos))
    }

    pub fn unix_nanos(self) -> i64 {
        self.0.timestamp_nanos_opt().assured(
            "Timestamp construction proves the value is inside the signed Unix-nanosecond range",
        )
    }

    /// The Unix millisecond that contains this instant, the floor of its nanoseconds. A protocol
    /// that counts whole milliseconds carries this instant as that millisecond.
    pub fn unix_millis(self) -> i64 {
        self.0.timestamp_millis()
    }

    pub fn checked_add(self, duration: Duration) -> Result<Self, Report<TimestampError>> {
        let available = i128::from(i64::MAX)
            .checked_sub(i128::from(self.unix_nanos()))
            .assured("subtracting two i64 values cannot overflow i128");
        let duration_nanos = duration.as_nanos();
        if duration_nanos
            > u128::try_from(available)
                .assured("i64::MAX is not below a valid signed Unix-nanosecond timestamp")
        {
            return Err(Report::new(TimestampError::ArithmeticOverflow));
        }
        let duration_nanos = i128::try_from(duration_nanos)
            .assured("the comparison above bounded the duration by u64::MAX");
        let unix_nanos = i128::from(self.unix_nanos())
            .checked_add(duration_nanos)
            .assured("the available-range comparison above proved the addition fits");
        let unix_nanos = i64::try_from(unix_nanos)
            .verified("the available-range comparison above bounded the sum by i64::MAX");
        Ok(Self::from_unix_nanos(unix_nanos))
    }

    pub fn checked_sub(self, duration: Duration) -> Result<Self, Report<TimestampError>> {
        let available = i128::from(self.unix_nanos())
            .checked_sub(i128::from(i64::MIN))
            .assured("subtracting two i64 values cannot overflow i128");
        let duration_nanos = duration.as_nanos();
        if duration_nanos
            > u128::try_from(available)
                .assured("a valid signed Unix-nanosecond timestamp is not below i64::MIN")
        {
            return Err(Report::new(TimestampError::ArithmeticOverflow));
        }
        let duration_nanos = i128::try_from(duration_nanos)
            .assured("the comparison above bounded the duration by u64::MAX");
        let unix_nanos = i128::from(self.unix_nanos())
            .checked_sub(duration_nanos)
            .assured("the available-range comparison above proved the subtraction fits");
        let unix_nanos = i64::try_from(unix_nanos)
            .verified("the available-range comparison above bounded the difference by i64::MIN");
        Ok(Self::from_unix_nanos(unix_nanos))
    }

    pub fn duration_since(self, earlier: Self) -> Option<Duration> {
        let nanos = i128::from(self.unix_nanos())
            .checked_sub(i128::from(earlier.unix_nanos()))
            .assured("subtracting two i64 values cannot overflow i128");
        if nanos < 0 {
            return None;
        }
        Some(Duration::from_nanos(u64::try_from(nanos).assured(
            "the difference between two i64 values is at most u64::MAX",
        )))
    }

    /// The RFC 3339 text of the instant in UTC, with as many fractional digits as it needs and a
    /// `Z` offset, which [`Timestamp::from_str`] parses back to the same instant.
    pub fn to_rfc3339(self) -> String {
        self.0.to_rfc3339_opts(SecondsFormat::AutoSi, true)
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A `DateTime` becomes a timestamp through its count of Unix nanoseconds, which is what keeps the
/// value space exactly those counts. chrono can represent a leap second as a second instant sharing
/// a count with the one after it; Unix time has no leap seconds, so that instant becomes the
/// ordinary one it counts as, and every representation of the timestamp agrees on it.
impl TryFrom<DateTime<Utc>> for Timestamp {
    type Error = TimestampError;

    fn try_from(value: DateTime<Utc>) -> Result<Self, Self::Error> {
        let Some(unix_nanos) = value.timestamp_nanos_opt() else {
            return Err(TimestampError::OutsideUnixNanosecondRange { timestamp: value });
        };
        Ok(Self::from_unix_nanos(unix_nanos))
    }
}

impl TryFrom<SystemTime> for Timestamp {
    type Error = TimestampError;

    fn try_from(value: SystemTime) -> Result<Self, Self::Error> {
        let signed = match value.duration_since(UNIX_EPOCH) {
            Ok(elapsed) => i64::try_from(elapsed.as_nanos()),
            Err(before_epoch) => {
                let elapsed = i128::try_from(before_epoch.duration().as_nanos())
                    .assured("even u64::MAX seconds fit in signed 128-bit nanoseconds");
                i64::try_from(-elapsed)
            }
        };
        let nanos = signed
            .map_err(|_| TimestampError::SystemTimeOutsideUnixNanosecondRange { time: value })?;
        Ok(Self::from_unix_nanos(nanos))
    }
}

/// Reads RFC 3339 text, converting its offset to UTC. Fractional digits past the ninth are
/// truncated, and a leap second, which RFC 3339 writes as `:60`, reads as the instant one second
/// past the second before it.
impl FromStr for Timestamp {
    type Err = TimestampError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let parsed = DateTime::parse_from_rfc3339(value)
            .map_err(TimestampError::InvalidRfc3339)?
            .to_utc();
        Self::try_from(parsed)
    }
}

impl From<Timestamp> for DateTime<Utc> {
    fn from(value: Timestamp) -> Self {
        value.into_datetime()
    }
}

impl Serialize for Timestamp {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_i64(self.0.timestamp_nanos_opt().ok_or_else(|| {
            S::Error::custom("Timestamp construction guarantees the signed Unix-nanosecond range")
        })?)
    }
}

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(Self::from_unix_nanos(i64::deserialize(deserializer)?))
    }
}

struct UnixNanoseconds;

impl ArchiveWith<DateTime<Utc>> for UnixNanoseconds {
    type Archived = Archived<i64>;
    type Resolver = <i64 as Archive>::Resolver;

    fn resolve_with(field: &DateTime<Utc>, resolver: Self::Resolver, out: Place<Self::Archived>) {
        field
            .timestamp_nanos_opt()
            .assured(
                "Timestamp construction proves the value is inside the signed Unix-nanosecond \
                 range",
            )
            .resolve(resolver, out);
    }
}

impl<S> SerializeWith<DateTime<Utc>, S> for UnixNanoseconds
where
    S: Fallible + ?Sized,
    i64: RkyvSerialize<S>,
{
    fn serialize_with(
        field: &DateTime<Utc>,
        serializer: &mut S,
    ) -> Result<Self::Resolver, S::Error> {
        let nanos = field.timestamp_nanos_opt().assured(
            "Timestamp construction proves the value is inside the signed Unix-nanosecond range",
        );
        RkyvSerialize::serialize(&nanos, serializer)
    }
}

impl<D> DeserializeWith<Archived<i64>, DateTime<Utc>, D> for UnixNanoseconds
where
    D: Fallible + ?Sized,
    Archived<i64>: RkyvDeserialize<i64, D>,
{
    fn deserialize_with(
        field: &Archived<i64>,
        deserializer: &mut D,
    ) -> Result<DateTime<Utc>, D::Error> {
        Ok(DateTime::from_timestamp_nanos(
            field.deserialize(deserializer)?,
        ))
    }
}

/// A [`Timestamp`] cell that is replaced and read without a lock.
///
/// A timestamp's complete value space is exactly the signed Unix nanoseconds it is defined by, so
/// one `AtomicI64` holds it without narrowing. The integer is an internal representation and never
/// escapes: every method takes and returns `Timestamp`, keeping the raw nanoseconds a boundary
/// form the way serialization and Arrow carriage use it.
///
/// The cell publishes nothing but itself. A reader learns the last value stored and orders no
/// other memory against it, which is what `Relaxed` means, so a marker such as a last-seen time
/// needs no stronger ordering.
#[derive(Debug)]
pub struct AtomicTimestamp(AtomicI64);

impl AtomicTimestamp {
    pub fn new(timestamp: Timestamp) -> Self {
        Self(AtomicI64::new(timestamp.unix_nanos()))
    }

    pub fn load(&self) -> Timestamp {
        Timestamp::from_unix_nanos(self.0.load(Ordering::Relaxed))
    }

    pub fn store(&self, timestamp: Timestamp) {
        self.0.store(timestamp.unix_nanos(), Ordering::Relaxed);
    }
}

impl From<Timestamp> for AtomicTimestamp {
    fn from(timestamp: Timestamp) -> Self {
        Self::new(timestamp)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use chrono::{DateTime, TimeZone, Utc};
    use meticulous::{OptionExt as _, ResultExt as _};
    use rkyv::{from_bytes, rancor::Error, to_bytes};
    use rstest::rstest;

    use super::{Timestamp, TimestampError};

    /// A timestamp's millisecond is the floor of its nanoseconds, on both sides of the Unix epoch.
    #[rstest]
    #[case(0, 0)]
    #[case(999_999, 0)]
    #[case(1_000_000, 1)]
    #[case(1_999_999, 1)]
    #[case(-1, -1)]
    #[case(-1_000_000, -1)]
    #[case(-1_000_001, -2)]
    #[case(i64::MAX, 9_223_372_036_854)]
    #[case(i64::MIN, -9_223_372_036_855)]
    fn unix_millis_is_the_millisecond_that_contains_the_instant(
        #[case] unix_nanos: i64,
        #[case] unix_millis: i64,
    ) {
        assert_eq!(
            Timestamp::from_unix_nanos(unix_nanos).unix_millis(),
            unix_millis
        );
    }

    #[test]
    fn serde_roundtrips_as_unix_nanoseconds() {
        let timestamp = Timestamp::try_from(Utc.with_ymd_and_hms(2026, 4, 21, 12, 34, 56).unwrap())
            .expect("fixture is inside the signed Unix-nanosecond range");

        let encoded = serde_json::to_string(&timestamp).expect("timestamp must serialize");
        let decoded: Timestamp =
            serde_json::from_str(&encoded).expect("timestamp must deserialize");

        assert_eq!(decoded, timestamp);
        assert_eq!(encoded, timestamp.unix_nanos().to_string());
    }

    #[test]
    fn rkyv_roundtrips_as_unix_nanoseconds() {
        let timestamp = Timestamp::try_from(Utc.with_ymd_and_hms(2026, 4, 21, 12, 34, 56).unwrap())
            .expect("fixture is inside the signed Unix-nanosecond range");

        let bytes = to_bytes::<Error>(&timestamp).expect("timestamp must archive");
        let decoded: Timestamp =
            from_bytes::<Timestamp, Error>(&bytes[..]).expect("timestamp must deserialize");

        assert_eq!(decoded, timestamp);
    }

    #[test]
    fn a_leap_second_reads_as_the_instant_after_the_second_before_it() {
        let leap = "2016-12-31T23:59:60.5Z"
            .parse::<Timestamp>()
            .expect("RFC 3339 names a leap second with :60");
        let next = "2017-01-01T00:00:00.5Z"
            .parse::<Timestamp>()
            .expect("the instant after the leap second is ordinary");

        assert_eq!(leap, next);
        assert_eq!(Timestamp::from_unix_nanos(leap.unix_nanos()), leap);
        assert_eq!(leap.to_rfc3339(), "2017-01-01T00:00:00.500Z");
    }

    #[test]
    fn accepts_both_signed_unix_nanosecond_endpoints() {
        for (text, unix_nanos) in [
            ("1677-09-21T00:12:43.145224192Z", i64::MIN),
            ("2262-04-11T23:47:16.854775807Z", i64::MAX),
        ] {
            assert_eq!(
                Timestamp::from_unix_nanos(unix_nanos).unix_nanos(),
                unix_nanos
            );
            assert_eq!(
                text.parse::<Timestamp>()
                    .expect("endpoint is valid RFC 3339 and signed Unix nanoseconds")
                    .unix_nanos(),
                unix_nanos
            );
        }
    }

    #[test]
    fn rfc3339_text_uses_utc_and_only_the_fractional_digits_it_needs() {
        for (unix_nanos, text) in [
            (0, "1970-01-01T00:00:00Z"),
            (1_500_000_000, "1970-01-01T00:00:01.500Z"),
            (-1, "1969-12-31T23:59:59.999999999Z"),
            (i64::MAX, "2262-04-11T23:47:16.854775807Z"),
        ] {
            let timestamp = Timestamp::from_unix_nanos(unix_nanos);
            assert_eq!(timestamp.to_rfc3339(), text);
            assert_eq!(
                text.parse::<Timestamp>()
                    .expect("the rendered text is RFC 3339"),
                timestamp
            );
        }
    }

    #[test]
    fn rejects_datetime_immediately_outside_each_endpoint() {
        for value in [
            "1677-09-21T00:12:43.145224191Z",
            "2262-04-11T23:47:16.854775808Z",
        ] {
            let parsed = DateTime::parse_from_rfc3339(value)
                .expect("fixture is valid RFC 3339")
                .to_utc();
            assert!(matches!(
                Timestamp::try_from(parsed),
                Err(TimestampError::OutsideUnixNanosecondRange { .. })
            ));
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn refuses_a_system_time_beyond_the_calendar_range() {
        let beyond_calendar = Duration::from_secs(10_000_000_000_000);
        let clock = UNIX_EPOCH
            .checked_add(beyond_calendar)
            .assured("Linux SystemTime represents this number of seconds from the epoch");
        assert!(matches!(
            Timestamp::try_from(clock),
            Err(TimestampError::SystemTimeOutsideUnixNanosecondRange { time }) if time == clock
        ));
    }

    #[rstest]
    #[case(i64::MIN)]
    #[case(-1)]
    #[case(0)]
    #[case(1)]
    #[case(i64::MAX)]
    fn system_time_preserves_signed_unix_nanoseconds(#[case] nanos: i64) {
        let elapsed = Duration::from_nanos(nanos.unsigned_abs());
        let clock = if nanos < 0 {
            UNIX_EPOCH.checked_sub(elapsed)
        } else {
            UNIX_EPOCH.checked_add(elapsed)
        }
        .assured("system time represents the signed Unix-nanosecond range");
        let timestamp = Timestamp::try_from(clock).assured("the clock fixture is in range");
        assert_eq!(timestamp.unix_nanos(), nanos);
    }

    #[test]
    fn checked_arithmetic_rejects_both_range_overflows() {
        assert!(
            Timestamp::from_unix_nanos(i64::MAX)
                .checked_add(Duration::from_nanos(1))
                .is_err()
        );
        assert!(
            Timestamp::from_unix_nanos(i64::MIN)
                .checked_sub(Duration::from_nanos(1))
                .is_err()
        );
    }
}
