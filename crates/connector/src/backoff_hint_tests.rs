#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use reqwest::header::HeaderValue;
use strum::IntoEnumIterator as _;

use super::*;

/// The RFC 9110 example instant, `Sun, 06 Nov 1994 08:49:37 GMT`.
const EXAMPLE_DATE_SECONDS: i64 = 784_111_777;

fn unix_seconds(seconds: i64) -> Timestamp {
    Timestamp::from_unix_nanos(seconds * 1_000_000_000)
}

/// A header map stating `values`, each as one `Retry-After` field, in order.
fn retry_after_fields(values: &[&[u8]]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for value in values {
        headers.append(
            RETRY_AFTER,
            HeaderValue::from_bytes(value).expect("the test field value is valid"),
        );
    }
    headers
}

fn retry_after(value: &str, received_at: Timestamp) -> Option<Duration> {
    let hint = BackoffHint::retry_after(&retry_after_fields(&[value.as_bytes()]), received_at)?;
    assert_eq!(hint.source(), BackoffHintSource::RetryAfter);
    Some(hint.delay())
}

#[test]
fn retry_after_states_whole_seconds_or_one_http_date_in_any_of_its_forms() {
    let received_at = unix_seconds(EXAMPLE_DATE_SECONDS - 30);
    assert_eq!(
        retry_after("120", received_at),
        Some(Duration::from_secs(120))
    );
    assert_eq!(
        retry_after("007", received_at),
        Some(Duration::from_secs(7))
    );
    assert_eq!(
        retry_after(" \t120\t ", received_at),
        Some(Duration::from_secs(120)),
        "whitespace around the value is not part of it"
    );
    for date in [
        "Sun, 06 Nov 1994 08:49:37 GMT",
        "Sunday, 06-Nov-94 08:49:37 GMT",
        "Sun Nov  6 08:49:37 1994",
    ] {
        assert_eq!(
            retry_after(date, received_at),
            Some(Duration::from_secs(30)),
            "{date}"
        );
    }
}

#[test]
fn a_retry_after_that_asks_for_no_wait_states_no_hint() {
    let received_at = unix_seconds(EXAMPLE_DATE_SECONDS);
    assert_eq!(
        retry_after("0", received_at),
        None,
        "zero seconds ask for none"
    );
    assert_eq!(
        retry_after("Sun, 06 Nov 1994 08:49:37 GMT", received_at),
        None,
        "a date that is the arrival asks for none"
    );
    let later = unix_seconds(EXAMPLE_DATE_SECONDS + 5);
    assert_eq!(
        retry_after("Sun, 06 Nov 1994 08:49:37 GMT", later),
        None,
        "a date already past asks for none"
    );
}

#[test]
fn a_repeated_malformed_or_unrepresentable_retry_after_states_no_hint() {
    let received_at = unix_seconds(EXAMPLE_DATE_SECONDS);
    for malformed in [
        "",
        " ",
        "3600.5",
        "-1",
        "+5",
        "5 s",
        "1e3",
        "0x10",
        "Sun, 06 Nov 1994 08:49:37 UTC",
        "Mon, 06 Nov 1994 08:49:37 GMT",
        "Sun, 06 Nov 1994 08:49:37 GMT, 5",
        "Sun, 06 Nov 1994 08:49:37 +0000",
    ] {
        assert_eq!(retry_after(malformed, received_at), None, "{malformed:?}");
    }
    for unrepresentable in [
        "99999999999999999999999",
        "18446744073709551615",
        "Fri, 31 Dec 9999 23:59:59 GMT",
    ] {
        assert_eq!(
            retry_after(unrepresentable, received_at),
            None,
            "{unrepresentable}"
        );
    }
    let repeated = retry_after_fields(&[b"5", b"5"]);
    assert_eq!(BackoffHint::retry_after(&repeated, received_at), None);
    let mixed = retry_after_fields(&[b"5", b"Sun, 06 Nov 1994 08:49:37 GMT"]);
    assert_eq!(BackoffHint::retry_after(&mixed, received_at), None);
    assert_eq!(
        BackoffHint::retry_after(&HeaderMap::new(), received_at),
        None
    );
    let non_utf8 = retry_after_fields(&[b"\xff5"]);
    assert_eq!(BackoffHint::retry_after(&non_utf8, received_at), None);
}

#[test]
fn only_an_answer_asking_to_slow_down_states_its_retry_after() {
    let received_at = unix_seconds(EXAMPLE_DATE_SECONDS);
    let headers = retry_after_fields(&[b"30"]);
    for status in [
        StatusCode::TOO_MANY_REQUESTS,
        StatusCode::SERVICE_UNAVAILABLE,
    ] {
        let hint = BackoffHint::slow_down(status, &headers, received_at)
            .expect("an answer asking to slow down states its Retry-After");
        assert_eq!(hint.delay(), Duration::from_secs(30), "{status}");
        assert_eq!(hint.source(), BackoffHintSource::RetryAfter);
    }
    for status in [
        StatusCode::OK,
        StatusCode::FOUND,
        StatusCode::BAD_REQUEST,
        StatusCode::UNPROCESSABLE_ENTITY,
        StatusCode::INTERNAL_SERVER_ERROR,
        StatusCode::BAD_GATEWAY,
        StatusCode::GATEWAY_TIMEOUT,
    ] {
        assert_eq!(
            BackoffHint::slow_down(status, &headers, received_at),
            None,
            "{status} does not ask to slow down"
        );
    }
    assert_eq!(
        BackoffHint::slow_down(
            StatusCode::TOO_MANY_REQUESTS,
            &HeaderMap::new(),
            received_at
        ),
        None,
        "a 429 without Retry-After states no hint"
    );
}

#[test]
fn a_hint_a_transport_states_itself_keeps_its_delay_and_source_unless_it_asks_for_no_wait() {
    for source in BackoffHintSource::iter() {
        let hint = BackoffHint::new(Duration::from_millis(1_500), source)
            .expect("a positive delay is a hint");
        assert_eq!(hint.delay(), Duration::from_millis(1_500));
        assert_eq!(hint.source(), source);
        assert_eq!(BackoffHint::new(Duration::ZERO, source), None, "{source}");
    }
}

#[test]
fn every_source_is_named_by_the_field_it_is_stated_in() {
    let names: Vec<String> = BackoffHintSource::iter()
        .map(|source| source.to_string())
        .collect();
    assert_eq!(
        names,
        ["Retry-After", "gRPC RetryInfo", "X-Sentry-Rate-Limits"]
    );
}

/// The forms RFC 9110 section 5.6.7 gives an `HTTP-date`.
#[derive(Debug, Clone, Copy)]
enum DateForm {
    ImfFixdate,
    Rfc850,
    Asctime,
}

/// One valid `Retry-After` field a property states, and the delay it asks for.
#[derive(Debug)]
struct ValidField {
    value: Vec<u8>,
    received_at: Timestamp,
    delay: Option<Duration>,
}

/// The arrival every generated field is measured from: a whole second, so a date's seconds and the
/// field's seconds compare exactly.
const PROPERTY_RECEIVED_AT_SECONDS: i64 = 1_800_000_000;

/// The largest delay a generated field asks for: about 31 years, inside what a timestamp
/// represents from the arrival above.
const PROPERTY_MAX_DELAY_SECONDS: u64 = 1_000_000_000;

/// Reads `input` as one valid field: its first byte chooses `delay-seconds` or one of the three
/// date forms and the whitespace around the value, and the next eight bytes the delay or, for a
/// date, how far it lies before or after the arrival.
fn valid_field(input: &[u8]) -> ValidField {
    let mut bytes = [0_u8; 9];
    for (target, byte) in bytes.iter_mut().zip(input) {
        *target = *byte;
    }
    let [choice, offset @ ..] = bytes;
    let offset = u64::from_le_bytes(offset) % (PROPERTY_MAX_DELAY_SECONDS + 1);
    let received_at = unix_seconds(PROPERTY_RECEIVED_AT_SECONDS);
    let leading: &[u8] = match (choice >> 2) & 0b11 {
        0 => b"",
        1 => b" ",
        2 => b"\t",
        _ => b" \t ",
    };
    let trailing: &[u8] = match (choice >> 4) & 0b11 {
        0 => b"",
        1 => b" ",
        2 => b"\t",
        _ => b"\t \t",
    };
    let (text, delay) = match choice & 0b11 {
        0 => (offset.to_string(), Duration::from_secs(offset)),
        form => {
            let form = match form {
                1 => DateForm::ImfFixdate,
                2 => DateForm::Rfc850,
                _ => DateForm::Asctime,
            };
            // A date as far before the arrival as after it, so past dates are covered too.
            let signed = i64::try_from(offset).expect("the offset is at most a billion seconds");
            let past = (choice >> 6) & 1 == 1;
            let date_seconds = if past {
                PROPERTY_RECEIVED_AT_SECONDS - signed
            } else {
                PROPERTY_RECEIVED_AT_SECONDS + signed
            };
            let delay = if past {
                Duration::ZERO
            } else {
                Duration::from_secs(offset)
            };
            (http_date(date_seconds, form), delay)
        }
    };
    let mut value = Vec::with_capacity(leading.len() + text.len() + trailing.len());
    value.extend_from_slice(leading);
    value.extend_from_slice(text.as_bytes());
    value.extend_from_slice(trailing);
    let delay = if delay.is_zero() { None } else { Some(delay) };
    ValidField {
        value,
        received_at,
        delay,
    }
}

/// The `HTTP-date` of `unix_seconds` in `form`. The RFC 850 form names a two-digit year, which
/// `httpdate` reads within 1970 through 2069, as every generated date lies.
fn http_date(unix_seconds: i64, form: DateForm) -> String {
    let seconds = u64::try_from(unix_seconds).expect("every generated date is after 1970");
    let time = UNIX_EPOCH + Duration::from_secs(seconds);
    let imf_fixdate = httpdate::fmt_http_date(time);
    match form {
        DateForm::ImfFixdate => imf_fixdate,
        DateForm::Rfc850 | DateForm::Asctime => {
            // `Sun, 06 Nov 1994 08:49:37 GMT`: the weekday, day, month, year and time.
            let fields: Vec<&str> = imf_fixdate.split([' ', ',']).collect();
            let [weekday, _, day, month, year, clock, _] = fields[..] else {
                panic!("httpdate formats an IMF-fixdate of seven fields: {imf_fixdate}");
            };
            let long_weekday = match weekday {
                "Mon" => "Monday",
                "Tue" => "Tuesday",
                "Wed" => "Wednesday",
                "Thu" => "Thursday",
                "Fri" => "Friday",
                "Sat" => "Saturday",
                _ => "Sunday",
            };
            match form {
                DateForm::Rfc850 => {
                    format!("{long_weekday}, {day}-{month}-{} {clock} GMT", &year[2..])
                }
                _ => {
                    let day = day.trim_start_matches('0');
                    format!("{weekday} {month} {day:>2} {clock} {year}")
                }
            }
        }
    }
}

#[test]
fn bolero_retry_after_reads_the_delay_every_valid_field_states() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(16)
        .for_each(|input: &[u8]| {
            let field = valid_field(input);
            let headers = retry_after_fields(&[field.value.as_slice()]);
            let hint = BackoffHint::retry_after(&headers, field.received_at);
            assert_eq!(
                hint.map(|hint| hint.delay()),
                field.delay,
                "field {:?}",
                String::from_utf8_lossy(&field.value)
            );
            if let Some(hint) = hint {
                assert_eq!(hint.source(), BackoffHintSource::RetryAfter);
            }
            let repeated = retry_after_fields(&[field.value.as_slice(), field.value.as_slice()]);
            assert_eq!(
                BackoffHint::retry_after(&repeated, field.received_at),
                None,
                "a repeated field states no hint"
            );
        });
}

#[test]
fn bolero_retry_after_states_no_hint_for_a_value_of_neither_form() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .for_each(|value: &[u8]| {
            let Ok(header) = HeaderValue::from_bytes(value) else {
                return;
            };
            let received_at = unix_seconds(PROPERTY_RECEIVED_AT_SECONDS);
            let mut headers = HeaderMap::new();
            headers.append(RETRY_AFTER, header.clone());
            let hint = BackoffHint::retry_after(&headers, received_at);
            let trimmed = std::str::from_utf8(value)
                .map(|text| text.trim_matches([' ', '\t']))
                .ok();
            let seconds = match trimmed {
                Some(text)
                    if !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()) =>
                {
                    text.parse::<u64>().ok()
                }
                _ => None,
            };
            let date = match trimmed {
                Some(text) if seconds.is_none() => httpdate::parse_http_date(text).ok(),
                _ => None,
            };
            match hint {
                Some(hint) => {
                    assert!(
                        seconds.is_some() || date.is_some(),
                        "{value:?} is neither form but states {hint:?}"
                    );
                    if let Some(seconds) = seconds {
                        assert_eq!(hint.delay(), Duration::from_secs(seconds), "{value:?}");
                    }
                    if let Some(date) = date {
                        let received = UNIX_EPOCH
                            + Duration::from_secs(
                                u64::try_from(PROPERTY_RECEIVED_AT_SECONDS)
                                    .expect("the arrival is after 1970"),
                            );
                        let stated = date
                            .duration_since(received)
                            .expect("a date that states a hint lies after the arrival");
                        assert_eq!(hint.delay(), stated, "{value:?}");
                    }
                }
                None => {
                    if let Some(seconds) = seconds {
                        assert!(
                            seconds == 0
                                || received_at
                                    .checked_add(Duration::from_secs(seconds))
                                    .is_err(),
                            "{value:?} states {seconds} representable seconds but no hint"
                        );
                    }
                }
            }
            headers.append(RETRY_AFTER, header);
            assert_eq!(
                BackoffHint::retry_after(&headers, received_at),
                None,
                "a repeated field states no hint"
            );
        });
}
