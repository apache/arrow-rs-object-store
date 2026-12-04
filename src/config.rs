// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
use std::fmt::{Debug, Display, Formatter};
use std::str::FromStr;
use std::time::Duration;

use http::header::HeaderValue;

use crate::{Error, Result};

mod humantime;
use humantime::{format_duration, parse_duration};

/// Provides deferred parsing of a value
///
/// This allows builders to defer fallibility to build
#[derive(Debug, Clone)]
pub(crate) enum ConfigValue<T> {
    Parsed(T),
    Deferred(String),
}

impl<T: Display> Display for ConfigValue<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Parsed(v) => write!(f, "{v}"),
            Self::Deferred(v) => write!(f, "{v}"),
        }
    }
}

impl<T> From<T> for ConfigValue<T> {
    fn from(value: T) -> Self {
        Self::Parsed(value)
    }
}

impl<T: Parse + Clone> ConfigValue<T> {
    pub(crate) fn parse(&mut self, v: impl Into<String>) {
        *self = Self::Deferred(v.into())
    }

    pub(crate) fn get(&self) -> Result<T> {
        match self {
            Self::Parsed(v) => Ok(v.clone()),
            Self::Deferred(v) => T::parse(v),
        }
    }
}

impl<T: Default> Default for ConfigValue<T> {
    fn default() -> Self {
        Self::Parsed(T::default())
    }
}

/// A value that can be stored in [`ConfigValue`]
pub(crate) trait Parse: Sized {
    fn parse(v: &str) -> Result<Self>;
}

impl Parse for bool {
    fn parse(v: &str) -> Result<Self> {
        let lower = v.to_ascii_lowercase();
        match lower.as_str() {
            "1" | "true" | "on" | "yes" | "y" => Ok(true),
            "0" | "false" | "off" | "no" | "n" => Ok(false),
            _ => Err(Error::Generic {
                store: "Config",
                source: format!("failed to parse \"{v}\" as boolean").into(),
            }),
        }
    }
}

impl Parse for Duration {
    fn parse(v: &str) -> Result<Self> {
        parse_duration(v).map_err(|_| Error::Generic {
            store: "Config",
            source: format!("failed to parse \"{v}\" as Duration").into(),
        })
    }
}

impl Parse for usize {
    fn parse(v: &str) -> Result<Self> {
        Self::from_str(v).map_err(|_| Error::Generic {
            store: "Config",
            source: format!("failed to parse \"{v}\" as usize").into(),
        })
    }
}

impl Parse for u32 {
    fn parse(v: &str) -> Result<Self> {
        Self::from_str(v).map_err(|_| Error::Generic {
            store: "Config",
            source: format!("failed to parse \"{v}\" as u32").into(),
        })
    }
}

impl Parse for HeaderValue {
    fn parse(v: &str) -> Result<Self> {
        Self::from_str(v).map_err(|_| Error::Generic {
            store: "Config",
            source: format!("failed to parse \"{v}\" as HeaderValue").into(),
        })
    }
}

pub(crate) fn fmt_duration(duration: &ConfigValue<Duration>) -> String {
    match duration {
        ConfigValue::Parsed(v) => format_duration(*v).to_string(),
        ConfigValue::Deferred(v) => v.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn test_parse_duration() {
        // (input, parsed value, value formatted by `fmt_duration`)
        let cases = [
            ("0", Duration::ZERO, "0s"),
            ("0s", Duration::ZERO, "0s"),
            ("5ns", Duration::from_nanos(5), "5ns"),
            ("10us", Duration::from_micros(10), "10us"),
            ("10µs", Duration::from_micros(10), "10us"),
            ("500ms", Duration::from_millis(500), "500ms"),
            ("500msec", Duration::from_millis(500), "500ms"),
            (
                "1s 2ms 3us 4ns",
                Duration::new(1, 2_003_004),
                "1s 2ms 3us 4ns",
            ),
            ("1.5s", Duration::from_millis(1500), "1s 500ms"),
            ("  5s\n", Duration::from_secs(5), "5s"),
            ("30s", Duration::from_secs(30), "30s"),
            ("60s", Duration::from_secs(60), "1m"),
            ("60 s", Duration::from_secs(60), "1m"),
            ("60 seconds", Duration::from_secs(60), "1m"),
            ("90s", Duration::from_secs(90), "1m 30s"),
            ("1.5m", Duration::from_secs(90), "1m 30s"),
            ("2 mins", Duration::from_secs(120), "2m"),
            ("5m", Duration::from_secs(300), "5m"),
            ("1h 30m", Duration::from_secs(5400), "1h 30m"),
            ("1h30m", Duration::from_secs(5400), "1h 30m"),
            ("1.5h", Duration::from_secs(5400), "1h 30m"),
            ("1.5h 30m", Duration::from_secs(7200), "2h"),
            // units may be out of order or repeated
            ("1s 1h", Duration::from_secs(3601), "1h 1s"),
            ("30m 1h", Duration::from_secs(5400), "1h 30m"),
            ("1h 1h", Duration::from_secs(7200), "2h"),
            ("3 hrs", Duration::from_secs(10_800), "3h"),
            ("0.5d", Duration::from_secs(43_200), "12h"),
            ("24h", Duration::from_secs(86_400), "1day"),
            ("1d", Duration::from_secs(86_400), "1day"),
            ("1day", Duration::from_secs(86_400), "1day"),
            ("1.0d", Duration::from_secs(86_400), "1day"),
            ("25h 1m 1s", Duration::from_secs(90_061), "1day 1h 1m 1s"),
            ("1 day 2 hours", Duration::from_secs(93_600), "1day 2h"),
            ("2 days", Duration::from_secs(172_800), "2days"),
            ("1w", Duration::from_secs(604_800), "7days"),
            ("2 weeks 1.5d", Duration::from_secs(1_339_200), "15days 12h"),
            ("3 weeks", Duration::from_secs(1_814_400), "21days"),
            ("1M", Duration::from_secs(2_630_016), "1month"),
            ("1month", Duration::from_secs(2_630_016), "1month"),
            (
                "1.5months",
                Duration::from_secs(3_945_024),
                "1month 15days 5h 16m 48s",
            ),
            (
                "960h",
                Duration::from_secs(3_456_000),
                "1month 9days 13h 26m 24s",
            ),
            ("2months", Duration::from_secs(5_260_032), "2months"),
            ("1y", Duration::from_secs(31_557_600), "1year"),
            ("1y 1M", Duration::from_secs(34_187_616), "1year 1month"),
            (
                "1y 2months 3w 4d 5h 6m 7s 8ms",
                Duration::new(38_995_999, 8_000_000),
                "1year 2months 25days 5h 6m 7s 8ms",
            ),
            ("2years", Duration::from_secs(63_115_200), "2years"),
            (
                "100000000y",
                Duration::from_secs(3_155_760_000_000_000),
                "100000000years",
            ),
            // whitespace is permitted within a number
            ("1 0s", Duration::from_secs(10), "10s"),
            ("1 .5s", Duration::from_millis(1500), "1s 500ms"),
            ("1. 5s", Duration::from_millis(1500), "1s 500ms"),
            ("1.5 5s", Duration::from_millis(1550), "1s 550ms"),
            ("0 0h", Duration::ZERO, "0s"),
            ("1 h 30 m", Duration::from_secs(5400), "1h 30m"),
            ("1h\t30m", Duration::from_secs(5400), "1h 30m"),
            ("007s", Duration::from_secs(7), "7s"),
            ("500ms 500ms", Duration::from_secs(1), "1s"),
            // fractions
            ("1.0us", Duration::from_micros(1), "1us"),
            ("0.0000000001m", Duration::from_nanos(6), "6ns"),
            (
                "0.5y",
                Duration::from_secs(15_778_800),
                "5months 30days 10h 12m",
            ),
            // longest fractions accepted
            ("1.5000000000s", Duration::from_millis(1500), "1s 500ms"),
            ("1.0000000000000000000s", Duration::from_secs(1), "1s"),
            // largest values of small units accepted
            (
                "18446744073709ms",
                Duration::new(18_446_744_073, 709_000_000),
                "584years 6months 15days 8h 12m 57s 709ms",
            ),
            (
                "18446744073709551us",
                Duration::new(18_446_744_073, 709_551_000),
                "584years 6months 15days 8h 12m 57s 709ms 551us",
            ),
            (
                "18446744073709551615ns",
                Duration::new(18_446_744_073, 709_551_615),
                "584years 6months 15days 8h 12m 57s 709ms 551us 615ns",
            ),
            (
                "18446744073709551615ns 1ns",
                Duration::new(18_446_744_073, 709_551_616),
                "584years 6months 15days 8h 12m 57s 709ms 551us 616ns",
            ),
            (
                "18446744073709551615s 999ms",
                Duration::new(u64::MAX, 999_000_000),
                "584542046090years 7months 15days 17h 5m 3s 999ms",
            ),
            (
                "18446744073709551615s",
                Duration::from_secs(u64::MAX),
                "584542046090years 7months 15days 17h 5m 3s",
            ),
        ];
        for (input, expected, expected_formatted) in cases {
            let parsed = Duration::parse(input).unwrap();
            assert_eq!(parsed, expected, "{input}");

            // format the parsed value, and ensure it parses to the same value
            let formatted = fmt_duration(&ConfigValue::Parsed(parsed));
            assert_eq!(formatted, expected_formatted, "{input}");
            assert_eq!(Duration::parse(&formatted).unwrap(), expected, "{input}");

            // values that were not parsed are returned as provided
            let deferred = ConfigValue::Deferred(input.to_string());
            assert_eq!(fmt_duration(&deferred), input);
        }
    }

    #[test]
    fn test_parse_duration_invalid() {
        for input in [
            "",
            "5",
            "s",
            "-5s",
            "-1d",
            "5 S",
            "PT5S",
            "1d -1h",
            "1.s",
            ".5s",
            "1.5ns",
            "1h,30m",
            "1h, 30m",
            "1mo",
            "+5s",
            // "0" is only accepted without a unit when it is the entire input
            "0 ",
            " 0",
            "0\n",
            "5 s 5",
            // Greek mu (U+03BC) rather than the micro sign (U+00B5)
            "1μs",
            // nanoseconds can not have a fraction
            "1.0ns",
            // fractions that are too long
            "1.50000000000s",
            "0.5000000000000y",
            "1.00000000000000000000s",
            // values of small units that are too large
            "18446744073710ms",
            "18446744073709552us",
            "18446744073709551616ns",
            "1ns 18446744073709551615ns",
            // overflow (the `humantime` crate panicked on these)
            "18446744073709551615s 1000ms",
            "18446744073709551615s 500ms 500ms",
            // fractions that are not a whole number of seconds
            "0.1M",
            "0.0001h",
            "18446744073709551616s",
        ] {
            assert!(Duration::parse(input).is_err(), "{input}");
        }
    }
}
