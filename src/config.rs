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
use humantime::{format_duration, parse_duration};

use crate::{Error, Result};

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
        let duration = Duration::from_secs(60);
        assert_eq!(Duration::parse("60 seconds").unwrap(), duration);
        assert_eq!(Duration::parse("60 s").unwrap(), duration);
        assert_eq!(Duration::parse("60s").unwrap(), duration)
    }

    #[test]
    fn test_parse_duration_formats() {
        let cases = [
            ("0", Duration::ZERO),
            ("0s", Duration::ZERO),
            ("  5s\n", Duration::from_secs(5)),
            ("1.5s", Duration::from_millis(1500)),
            ("500ms", Duration::from_millis(500)),
            ("500msec", Duration::from_millis(500)),
            ("10us", Duration::from_micros(10)),
            ("10µs", Duration::from_micros(10)),
            ("5ns", Duration::from_nanos(5)),
            ("2 mins", Duration::from_secs(120)),
            ("1h 30m", Duration::from_secs(5400)),
            ("1h30m", Duration::from_secs(5400)),
            ("1.5h", Duration::from_secs(5400)),
            ("3 hrs", Duration::from_secs(10800)),
            ("1d", Duration::from_secs(86_400)),
            ("2 days", Duration::from_secs(172_800)),
            ("1 day 2 hours", Duration::from_secs(93_600)),
            ("3 weeks", Duration::from_secs(1_814_400)),
            ("1month", Duration::from_secs(2_630_016)),
            ("1y", Duration::from_secs(31_557_600)),
            (
                "1y 2months 3w 4d 5h 6m 7s 8ms",
                Duration::new(38_995_999, 8_000_000),
            ),
            ("18446744073709551615s", Duration::from_secs(u64::MAX)),
            ("1M", Duration::from_secs(2_630_016)),
            ("1y 1M", Duration::from_secs(34_187_616)),
            ("0.5d", Duration::from_secs(43_200)),
            ("1.5months", Duration::from_secs(3_945_024)),
            ("2 weeks 1.5d", Duration::from_secs(1_339_200)),
            ("1.5h 30m", Duration::from_secs(7_200)),
            ("1s 1h", Duration::from_secs(3_601)),
        ];
        for (input, expected) in cases {
            assert_eq!(Duration::parse(input).unwrap(), expected, "{input}");
        }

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
            "18446744073709551616s",
        ] {
            assert!(Duration::parse(input).is_err(), "{input}");
        }
    }

    #[test]
    fn test_fmt_duration_roundtrip() {
        let cases = [
            (Duration::ZERO, "0s"),
            (Duration::from_nanos(5), "5ns"),
            (Duration::from_micros(10), "10us"),
            (Duration::from_millis(500), "500ms"),
            (Duration::new(1, 2_003_004), "1s 2ms 3us 4ns"),
            (Duration::from_millis(1500), "1s 500ms"),
            (Duration::from_secs(30), "30s"),
            (Duration::from_secs(90), "1m 30s"),
            (Duration::from_secs(300), "5m"),
            (Duration::from_secs(5400), "1h 30m"),
            (Duration::from_secs(86_400), "1day"),
            (Duration::from_secs(90_061), "1day 1h 1m 1s"),
            (Duration::from_secs(172_800), "2days"),
            (Duration::from_secs(604_800), "7days"),
            (Duration::from_secs(2_630_016), "1month"),
            (Duration::from_secs(5_260_032), "2months"),
            (Duration::from_secs(31_557_600), "1year"),
            (Duration::from_secs(34_187_616), "1year 1month"),
            (Duration::from_secs(63_115_200), "2years"),
            (
                Duration::from_secs(u64::MAX),
                "584542046090years 7months 15days 17h 5m 3s",
            ),
        ];
        for (duration, expected) in cases {
            let formatted = fmt_duration(&ConfigValue::Parsed(duration));
            assert_eq!(formatted, expected);
            assert_eq!(Duration::parse(&formatted).unwrap(), duration);
        }

        // Unparsed values are returned as provided
        let deferred = ConfigValue::Deferred("1 day".to_string());
        assert_eq!(fmt_duration(&deferred), "1 day");
    }
}
