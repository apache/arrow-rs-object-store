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

//! Common logic for interacting with remote object stores
use std::{
    fmt::Display,
    ops::{Range, RangeBounds},
};

use super::Result;
use bytes::Bytes;
use futures_util::{Stream, TryStreamExt, stream::StreamExt};

#[cfg(any(feature = "azure-base", feature = "http-base"))]
pub(crate) static RFC1123_FMT: &str = "%a, %d %h %Y %T GMT";

/// Fast fixed-offset parser for canonical 29-byte RFC 1123 GMT timestamps
/// (`"Day, DD Mon YYYY HH:MM:SS GMT"`), returning `None` for any non-canonical
/// or invalid input so callers can fall back to `chrono` for identical
/// compatibility and error reporting.
#[cfg(feature = "cloud-base")]
pub(crate) fn parse_rfc1123_fast(s: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    use chrono::{Datelike, NaiveDate, NaiveTime, TimeZone, Utc, Weekday};

    let b = s.as_bytes();
    if b.len() != 29
        || b[3] != b','
        || b[4] != b' '
        || b[7] != b' '
        || b[11] != b' '
        || b[16] != b' '
        || b[19] != b':'
        || b[22] != b':'
        || &b[25..29] != b" GMT"
    {
        return None;
    }

    let weekday = match &b[0..3] {
        b"Mon" => Weekday::Mon,
        b"Tue" => Weekday::Tue,
        b"Wed" => Weekday::Wed,
        b"Thu" => Weekday::Thu,
        b"Fri" => Weekday::Fri,
        b"Sat" => Weekday::Sat,
        b"Sun" => Weekday::Sun,
        _ => return None,
    };

    let month = match &b[8..11] {
        b"Jan" => 1,
        b"Feb" => 2,
        b"Mar" => 3,
        b"Apr" => 4,
        b"May" => 5,
        b"Jun" => 6,
        b"Jul" => 7,
        b"Aug" => 8,
        b"Sep" => 9,
        b"Oct" => 10,
        b"Nov" => 11,
        b"Dec" => 12,
        _ => return None,
    };

    let parse_2 = |hi: u8, lo: u8| -> Option<u32> {
        let d0 = hi.checked_sub(b'0')?;
        let d1 = lo.checked_sub(b'0')?;
        if d0 > 9 || d1 > 9 {
            return None;
        }
        Some(u32::from(d0) * 10 + u32::from(d1))
    };

    let day = parse_2(b[5], b[6])?;
    let year_hi = parse_2(b[12], b[13])?;
    let year_lo = parse_2(b[14], b[15])?;
    let year = (year_hi * 100 + year_lo) as i32;
    let hour = parse_2(b[17], b[18])?;
    let min = parse_2(b[20], b[21])?;
    let sec = parse_2(b[23], b[24])?;

    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    if date.weekday() != weekday {
        return None;
    }
    let time = NaiveTime::from_hms_opt(hour, min, sec)?;
    Some(Utc.from_utc_datetime(&date.and_time(time)))
}

#[cfg(any(feature = "azure-base", feature = "http-base"))]
pub(crate) fn parse_rfc1123(v: &str) -> Result<chrono::DateTime<chrono::Utc>, chrono::ParseError> {
    if let Some(dt) = parse_rfc1123_fast(v) {
        return Ok(dt);
    }
    let naive = chrono::NaiveDateTime::parse_from_str(v, RFC1123_FMT)?;
    Ok(chrono::TimeZone::from_utc_datetime(&chrono::Utc, &naive))
}

// deserialize dates according to rfc1123
#[cfg(any(feature = "http-base", all(test, feature = "azure-base")))]
pub(crate) fn deserialize_rfc1123<'de, D>(
    deserializer: D,
) -> Result<chrono::DateTime<chrono::Utc>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Rfc1123Visitor;

    impl serde::de::Visitor<'_> for Rfc1123Visitor {
        type Value = chrono::DateTime<chrono::Utc>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an RFC 1123 date-time string")
        }

        fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            parse_rfc1123(v).map_err(E::custom)
        }
    }

    deserializer.deserialize_str(Rfc1123Visitor)
}

/// Collect a stream into [`Bytes`] avoiding copying in the event of a single chunk
pub async fn collect_bytes<S, E>(mut stream: S, size_hint: Option<u64>) -> Result<Bytes, E>
where
    E: Send,
    S: Stream<Item = Result<Bytes, E>> + Send + Unpin,
{
    let first = stream.next().await.transpose()?.unwrap_or_default();

    // Avoid copying if single response
    match stream.next().await.transpose()? {
        None => Ok(first),
        Some(second) => {
            let size_hint = size_hint.unwrap_or_else(|| first.len() as u64 + second.len() as u64);

            let mut buf = Vec::with_capacity(size_hint as usize);
            buf.extend_from_slice(&first);
            buf.extend_from_slice(&second);
            while let Some(maybe_bytes) = stream.next().await {
                buf.extend_from_slice(&maybe_bytes?);
            }

            Ok(buf.into())
        }
    }
}

#[cfg(all(feature = "fs", not(target_arch = "wasm32")))]
/// Takes a function and spawns it to a tokio blocking pool if available
pub(crate) async fn maybe_spawn_blocking<F, T>(f: F) -> Result<T>
where
    F: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => runtime.spawn_blocking(f).await?,
        Err(_) => f(),
    }
}

/// Range requests with a gap less than or equal to this,
/// will be coalesced into a single request by [`coalesce_ranges`]
pub const OBJECT_STORE_COALESCE_DEFAULT: u64 = 1024 * 1024;

/// Up to this number of range requests will be performed in parallel by [`coalesce_ranges`]
pub(crate) const OBJECT_STORE_COALESCE_PARALLEL: usize = 10;

/// Takes a function `fetch` that can fetch a range of bytes and uses this to
/// fetch the provided byte `ranges`
///
/// To improve performance it will:
///
/// * Combine ranges less than `coalesce` bytes apart into a single call to `fetch`
/// * Make multiple `fetch` requests in parallel (up to maximum of 10)
///
pub async fn coalesce_ranges<F, E, Fut>(
    ranges: &[Range<u64>],
    fetch: F,
    coalesce: u64,
) -> Result<Vec<Bytes>, E>
where
    F: Send + FnMut(Range<u64>) -> Fut,
    E: Send,
    Fut: std::future::Future<Output = Result<Bytes, E>> + Send,
{
    let fetch_ranges = merge_ranges(ranges, coalesce);

    let fetched: Vec<_> = futures_util::stream::iter(fetch_ranges.iter().cloned())
        .map(fetch)
        .buffered(OBJECT_STORE_COALESCE_PARALLEL)
        .try_collect()
        .await?;

    Ok(ranges
        .iter()
        .map(|range| {
            let idx = fetch_ranges.partition_point(|v| v.start <= range.start) - 1;
            let fetch_range = &fetch_ranges[idx];
            let fetch_bytes = &fetched[idx];

            let start = range.start - fetch_range.start;
            let end = range.end - fetch_range.start;
            let range = (start as usize)..(end as usize).min(fetch_bytes.len());
            fetch_bytes.slice(range)
        })
        .collect())
}

/// Returns a sorted list of ranges that cover `ranges`
pub(crate) fn merge_ranges(ranges: &[Range<u64>], coalesce: u64) -> Vec<Range<u64>> {
    if ranges.is_empty() {
        return vec![];
    }

    let mut ranges = ranges.to_vec();
    ranges.sort_unstable_by_key(|range| range.start);

    let mut ret = Vec::with_capacity(ranges.len());
    let mut start_idx = 0;
    let mut end_idx = 1;

    while start_idx != ranges.len() {
        let mut range_end = ranges[start_idx].end;

        while end_idx != ranges.len()
            && ranges[end_idx]
                .start
                .checked_sub(range_end)
                .map(|delta| delta <= coalesce)
                .unwrap_or(true)
        {
            range_end = range_end.max(ranges[end_idx].end);
            end_idx += 1;
        }

        let start = ranges[start_idx].start;
        let end = range_end;
        ret.push(start..end);

        start_idx = end_idx;
        end_idx += 1;
    }

    ret
}

/// Request only a portion of an object's bytes
///
/// These can be created from [usize] ranges, like
///
/// ```rust
/// # use object_store::GetRange;
/// let range1: GetRange = (50..150).into();
/// let range2: GetRange = (50..=150).into();
/// let range3: GetRange = (50..).into();
/// let range4: GetRange = (..150).into();
/// ```
///
/// Implementations may wish to inspect [`GetResult`] for the exact byte
/// range returned.
///
/// [`GetResult`]: crate::GetResult
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum GetRange {
    /// Request a specific range of bytes
    ///
    /// If the given range is zero-length or starts after the end of the object,
    /// an error will be returned. Additionally, if the range ends after the end
    /// of the object, the entire remainder of the object will be returned.
    /// Otherwise, the exact requested range will be returned.
    ///
    /// Note that range is u64 (i.e., not usize),
    /// as `object_store` supports 32-bit architectures such as WASM
    Bounded(Range<u64>),
    /// Request all bytes starting from a given byte offset
    Offset(u64),
    /// Request up to the last n bytes
    Suffix(u64),
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidGetRange {
    #[error("Wanted range starting at {requested}, but object was only {length} bytes long")]
    StartTooLarge { requested: u64, length: u64 },

    #[error("Range started at {start} and ended at {end}")]
    Inconsistent { start: u64, end: u64 },

    #[error("Range {requested} is larger than system memory limit {max}")]
    TooLarge { requested: u64, max: u64 },
}

impl GetRange {
    /// Check if the range is valid.
    pub fn is_valid(&self) -> Result<(), InvalidGetRange> {
        if let Self::Bounded(r) = self {
            if r.end <= r.start {
                return Err(InvalidGetRange::Inconsistent {
                    start: r.start,
                    end: r.end,
                });
            }
            if (r.end - r.start) > usize::MAX as u64 {
                return Err(InvalidGetRange::TooLarge {
                    requested: r.start,
                    max: usize::MAX as u64,
                });
            }
        }
        Ok(())
    }

    /// Convert to a [`Range`] if [valid](Self::is_valid).
    pub fn as_range(&self, len: u64) -> Result<Range<u64>, InvalidGetRange> {
        self.is_valid()?;
        match self {
            Self::Bounded(r) => {
                if r.start >= len {
                    Err(InvalidGetRange::StartTooLarge {
                        requested: r.start,
                        length: len,
                    })
                } else if r.end > len {
                    Ok(r.start..len)
                } else {
                    Ok(r.clone())
                }
            }
            Self::Offset(o) => {
                if *o >= len {
                    Err(InvalidGetRange::StartTooLarge {
                        requested: *o,
                        length: len,
                    })
                } else {
                    Ok(*o..len)
                }
            }
            Self::Suffix(n) => Ok(len.saturating_sub(*n)..len),
        }
    }
}

impl Display for GetRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Bounded(r) => write!(f, "bytes={}-{}", r.start, r.end - 1),
            Self::Offset(o) => write!(f, "bytes={o}-"),
            Self::Suffix(n) => write!(f, "bytes=-{n}"),
        }
    }
}

impl<T: RangeBounds<u64>> From<T> for GetRange {
    fn from(value: T) -> Self {
        use std::ops::Bound::*;
        let first = match value.start_bound() {
            Included(i) => *i,
            Excluded(i) => i + 1,
            Unbounded => 0,
        };
        match value.end_bound() {
            Included(i) => Self::Bounded(first..(i + 1)),
            Excluded(i) => Self::Bounded(first..*i),
            Unbounded => Self::Offset(first),
        }
    }
}
// http://docs.aws.amazon.com/general/latest/gr/sigv4-create-canonical-request.html
//
// Do not URI-encode any of the unreserved characters that RFC 3986 defines:
// A-Z, a-z, 0-9, hyphen ( - ), underscore ( _ ), period ( . ), and tilde ( ~ ).
#[cfg(any(feature = "aws-core", feature = "gcp-base"))]
pub(crate) const STRICT_ENCODE_SET: percent_encoding::AsciiSet = percent_encoding::NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// [`STRICT_ENCODE_SET`] preserving `/` path segment delimiters.
#[cfg(any(feature = "aws-core", feature = "gcp-base"))]
pub(crate) const STRICT_PATH_ENCODE_SET: percent_encoding::AsciiSet =
    STRICT_ENCODE_SET.remove(b'/');

/// Append `pairs` to the query string of `url`, percent-encoding keys and values with
/// [`STRICT_ENCODE_SET`].
///
/// [`url::Url::query_pairs_mut`]'s `append_pair` serializes using
/// `application/x-www-form-urlencoded`, which encodes spaces as `+`. AWS SigV4 and GCS V4 require
/// spaces as `%20` and sign the canonicalized query string, so the bytes in the URL must match what
/// is signed. Encoding the pairs ourselves keeps the URL and the signature consistent regardless of
/// the characters a caller supplies.
#[cfg(any(feature = "aws-core", feature = "gcp-base"))]
pub(crate) fn append_strict_query_pairs(url: &mut url::Url, pairs: &[(String, String)]) {
    use percent_encoding::utf8_percent_encode;
    use std::fmt::Write;

    if pairs.is_empty() {
        return;
    }

    let mut query = url.query().unwrap_or_default().to_owned();
    for (key, value) in pairs {
        if !query.is_empty() {
            query.push('&');
        }
        let _ = write!(
            query,
            "{}={}",
            utf8_percent_encode(key, &STRICT_ENCODE_SET),
            utf8_percent_encode(value, &STRICT_ENCODE_SET),
        );
    }
    url.set_query(Some(&query));
}

/// Headers that are controlled by the signer (`host`) or silently dropped during canonicalization
/// (`authorization`, `content-length`, `user-agent`). Allowing a caller to "sign" these would
/// either corrupt the signature or be a silent no-op, so they are rejected.
#[cfg(any(feature = "aws-core", feature = "gcp-base"))]
const RESERVED_SIGNED_HEADERS: [&str; 4] =
    ["host", "authorization", "content-length", "user-agent"];

/// Validate the `extra_query` and `signed_headers` from a [`SignedUrlOptions`].
///
/// Query parameter names that are reserved for the signing protocol (those starting with
/// `reserved_query_prefix`, e.g. `x-amz-`/`x-goog-`) are rejected so a caller cannot inject a
/// duplicate `X-Amz-Signature`, `X-Amz-Expires`, etc. Header names in [`RESERVED_SIGNED_HEADERS`]
/// are likewise rejected.
///
/// Header values must be valid UTF-8. While [`http::HeaderValue`] permits
/// opaque bytes (0x80–0xFF) that UTF-8 does not, the canonical request is built
/// as a string, so such values cannot be signed.
///
/// [`SignedUrlOptions`]: crate::signer::SignedUrlOptions
#[cfg(any(feature = "aws-core", feature = "gcp-base"))]
pub(crate) fn validate_signed_url_extras(
    store: &'static str,
    extra_query: &[(String, String)],
    signed_headers: &http::HeaderMap,
    reserved_query_prefix: &str,
) -> Result<()> {
    let err = |source: String| crate::Error::Generic {
        store,
        source: source.into(),
    };

    for (name, _) in extra_query {
        if name.is_empty() {
            return Err(err("query parameter name must not be empty".to_string()));
        }
        if name.to_ascii_lowercase().starts_with(reserved_query_prefix) {
            return Err(err(format!(
                "query parameter {name:?} is reserved for request signing and cannot be set via SignedUrlOptions"
            )));
        }
    }

    for (name, value) in signed_headers {
        if RESERVED_SIGNED_HEADERS.contains(&name.as_str()) {
            return Err(err(format!(
                "header {name:?} is controlled by the signer and cannot be signed via SignedUrlOptions"
            )));
        }
        if std::str::from_utf8(value.as_bytes()).is_err() {
            return Err(err(format!(
                "value of header {name:?} is not valid UTF-8 and cannot be signed via SignedUrlOptions"
            )));
        }
    }

    Ok(())
}

/// Computes the SHA256 digest of `body` returned as a hex encoded string
#[cfg(any(feature = "aws-core", feature = "gcp-base"))]
pub(crate) fn hex_digest(
    crypto: &dyn crate::client::CryptoProvider,
    bytes: &[u8],
) -> Result<String> {
    let mut ctx = crypto.digest(crate::client::DigestAlgorithm::Sha256)?;
    ctx.update(bytes);
    Ok(hex_encode(ctx.finish()?))
}

/// Returns `bytes` as a lower-case hex encoded string
#[cfg(any(feature = "aws-core", feature = "gcp-base"))]
pub(crate) fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        // String writing is infallible
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use crate::Error;

    use super::*;
    use rand::{RngExt, rng};
    use std::ops::Range;

    /// Calls coalesce_ranges and validates the returned data is correct
    ///
    /// Returns the fetched ranges
    async fn do_fetch(ranges: Vec<Range<u64>>, coalesce: u64) -> Vec<Range<u64>> {
        let max = ranges.iter().map(|x| x.end).max().unwrap_or(0);
        let src: Vec<_> = (0..max).map(|x| x as u8).collect();

        let mut fetches = vec![];
        let coalesced = coalesce_ranges::<_, Error, _>(
            &ranges,
            |range| {
                fetches.push(range.clone());
                let start = usize::try_from(range.start).unwrap();
                let end = usize::try_from(range.end).unwrap();
                futures_util::future::ready(Ok(Bytes::from(src[start..end].to_vec())))
            },
            coalesce,
        )
        .await
        .unwrap();

        assert_eq!(ranges.len(), coalesced.len());
        for (range, bytes) in ranges.iter().zip(coalesced) {
            assert_eq!(
                bytes.as_ref(),
                &src[usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap()]
            );
        }
        fetches
    }

    #[tokio::test]
    async fn test_coalesce_ranges() {
        let fetches = do_fetch(vec![], 0).await;
        assert!(fetches.is_empty());

        let fetches = do_fetch(vec![0..3; 1], 0).await;
        assert_eq!(fetches, vec![0..3]);

        let fetches = do_fetch(vec![0..2, 3..5], 0).await;
        assert_eq!(fetches, vec![0..2, 3..5]);

        let fetches = do_fetch(vec![0..1, 1..2], 0).await;
        assert_eq!(fetches, vec![0..2]);

        let fetches = do_fetch(vec![0..1, 2..72], 1).await;
        assert_eq!(fetches, vec![0..72]);

        let fetches = do_fetch(vec![0..1, 56..72, 73..75], 1).await;
        assert_eq!(fetches, vec![0..1, 56..75]);

        let fetches = do_fetch(vec![0..1, 5..6, 7..9, 2..3, 4..6], 1).await;
        assert_eq!(fetches, vec![0..9]);

        let fetches = do_fetch(vec![0..1, 5..6, 7..9, 2..3, 4..6], 1).await;
        assert_eq!(fetches, vec![0..9]);

        let fetches = do_fetch(vec![0..1, 6..7, 8..9, 10..14, 9..10], 4).await;
        assert_eq!(fetches, vec![0..1, 6..14]);
    }

    #[tokio::test]
    async fn test_coalesce_fuzz() {
        let mut rand = rng();
        for _ in 0..100 {
            let object_len = rand.random_range(10..250);
            let range_count = rand.random_range(0..10);
            let ranges: Vec<_> = (0..range_count)
                .map(|_| {
                    let start = rand.random_range(0..object_len);
                    let max_len = 20.min(object_len - start);
                    let len = rand.random_range(0..max_len);
                    start..start + len
                })
                .collect();

            let coalesce = rand.random_range(1..5);
            let fetches = do_fetch(ranges.clone(), coalesce).await;

            for fetch in fetches.windows(2) {
                assert!(
                    fetch[0].start <= fetch[1].start,
                    "fetches should be sorted, {:?} vs {:?}",
                    fetch[0],
                    fetch[1]
                );

                let delta = fetch[1].end - fetch[0].end;
                assert!(
                    delta > coalesce,
                    "fetches should not overlap by {}, {:?} vs {:?} for {:?}",
                    coalesce,
                    fetch[0],
                    fetch[1],
                    ranges
                );
            }
        }
    }

    #[test]
    fn getrange_str() {
        assert_eq!(GetRange::Offset(0).to_string(), "bytes=0-");
        assert_eq!(GetRange::Bounded(10..19).to_string(), "bytes=10-18");
        assert_eq!(GetRange::Suffix(10).to_string(), "bytes=-10");
    }

    #[test]
    fn getrange_from() {
        assert_eq!(Into::<GetRange>::into(10..15), GetRange::Bounded(10..15),);
        assert_eq!(Into::<GetRange>::into(10..=15), GetRange::Bounded(10..16),);
        assert_eq!(Into::<GetRange>::into(10..), GetRange::Offset(10),);
        assert_eq!(Into::<GetRange>::into(..=15), GetRange::Bounded(0..16));
    }

    #[test]
    fn test_as_range() {
        let range = GetRange::Bounded(2..5);
        assert_eq!(range.as_range(5).unwrap(), 2..5);

        let range = range.as_range(4).unwrap();
        assert_eq!(range, 2..4);

        let range = GetRange::Bounded(3..3);
        let err = range.as_range(2).unwrap_err().to_string();
        assert_eq!(err, "Range started at 3 and ended at 3");

        let range = GetRange::Bounded(2..2);
        let err = range.as_range(3).unwrap_err().to_string();
        assert_eq!(err, "Range started at 2 and ended at 2");

        let range = GetRange::Suffix(3);
        assert_eq!(range.as_range(3).unwrap(), 0..3);
        assert_eq!(range.as_range(2).unwrap(), 0..2);

        let range = GetRange::Suffix(0);
        assert_eq!(range.as_range(0).unwrap(), 0..0);

        let range = GetRange::Offset(2);
        let err = range.as_range(2).unwrap_err().to_string();
        assert_eq!(
            err,
            "Wanted range starting at 2, but object was only 2 bytes long"
        );

        let err = range.as_range(1).unwrap_err().to_string();
        assert_eq!(
            err,
            "Wanted range starting at 2, but object was only 1 bytes long"
        );

        let range = GetRange::Offset(1);
        assert_eq!(range.as_range(2).unwrap(), 1..2);
    }

    #[cfg(any(feature = "aws-core", feature = "gcp-base"))]
    fn owned_pairs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[cfg(any(feature = "aws-core", feature = "gcp-base"))]
    #[test]
    fn append_strict_query_pairs_uses_percent_encoding() {
        let mut url = url::Url::parse("https://example.com/object").unwrap();
        append_strict_query_pairs(
            &mut url,
            &owned_pairs(&[("a key", "a value"), ("plus", "a+b/c=d")]),
        );
        // Spaces are `%20` (not `+`), and reserved characters are percent-encoded.
        assert_eq!(url.query().unwrap(), "a%20key=a%20value&plus=a%2Bb%2Fc%3Dd");
        // Appending to an existing query preserves it.
        append_strict_query_pairs(&mut url, &owned_pairs(&[("x", "y")]));
        assert!(url.query().unwrap().ends_with("&x=y"));
        // Empty input is a no-op.
        let before = url.query().unwrap().to_owned();
        append_strict_query_pairs(&mut url, &[]);
        assert_eq!(url.query().unwrap(), before);
    }

    #[cfg(any(feature = "aws-core", feature = "gcp-base"))]
    #[test]
    fn validate_signed_url_extras_accepts_and_rejects() {
        use http::{HeaderMap, HeaderName, HeaderValue};

        let header = |name: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(HeaderName::from_static(name), HeaderValue::from_static("v"));
            h
        };

        // Legitimate extras are accepted.
        validate_signed_url_extras(
            "S3",
            &owned_pairs(&[("partNumber", "1"), ("uploadId", "abc")]),
            &header("content-type"),
            "x-amz-",
        )
        .unwrap();

        // Reserved query parameters are rejected (case-insensitively).
        for key in ["X-Amz-Signature", "x-amz-expires", "X-Amz-Security-Token"] {
            let err = validate_signed_url_extras(
                "S3",
                &owned_pairs(&[(key, "x")]),
                &HeaderMap::new(),
                "x-amz-",
            )
            .unwrap_err();
            assert!(
                matches!(err, Error::Generic { .. }),
                "{key} should be rejected"
            );
        }
        // GCS uses a different reserved prefix.
        assert!(
            validate_signed_url_extras(
                "GCS",
                &owned_pairs(&[("X-Goog-Signature", "x")]),
                &HeaderMap::new(),
                "x-goog-"
            )
            .is_err()
        );

        // Empty query parameter names are rejected.
        assert!(
            validate_signed_url_extras(
                "S3",
                &owned_pairs(&[("", "x")]),
                &HeaderMap::new(),
                "x-amz-"
            )
            .is_err()
        );

        // Headers controlled by the signer or dropped during canonicalization are rejected.
        for name in ["host", "authorization", "content-length", "user-agent"] {
            let err = validate_signed_url_extras("S3", &[], &header(name), "x-amz-").unwrap_err();
            assert!(
                matches!(err, Error::Generic { .. }),
                "{name} should be rejected"
            );
        }

        // Header values that are not valid UTF-8 (which `HeaderValue` permits) are rejected
        // with an error rather than panicking during canonicalization.
        let mut non_utf8 = HeaderMap::new();
        non_utf8.insert(
            HeaderName::from_static("x-custom"),
            HeaderValue::from_bytes(&[0xFF]).unwrap(),
        );
        let err = validate_signed_url_extras("S3", &[], &non_utf8, "x-amz-").unwrap_err();
        assert!(
            matches!(err, Error::Generic { .. }),
            "non-UTF-8 header value should be rejected"
        );
    }

    #[cfg(feature = "cloud-base")]
    #[test]
    fn test_parse_rfc1123_fast_parity() {
        use chrono::{NaiveDate, TimeZone, Utc};

        // Cover every month, every weekday, leap years, and epoch/end-of-day boundaries.
        let samples = [
            (1970, 1, 1, 0, 0, 0),
            (1999, 12, 31, 23, 59, 59),
            (2000, 2, 29, 12, 34, 56),
            (2024, 2, 29, 0, 0, 1),
            (2026, 3, 15, 8, 9, 10),
            (2026, 4, 1, 14, 0, 0),
            (2026, 5, 22, 16, 45, 30),
            (2026, 6, 30, 11, 22, 33),
            (2026, 7, 4, 19, 5, 0),
            (2026, 8, 19, 21, 59, 58),
            (2026, 9, 7, 3, 14, 15),
            (2026, 10, 31, 23, 0, 0),
            (2026, 11, 11, 11, 11, 11),
            (2026, 12, 25, 0, 0, 0),
        ];

        for (y, m, d, hh, mm, ss) in samples {
            let expected = Utc.with_ymd_and_hms(y, m, d, hh, mm, ss).unwrap();
            let formatted = expected.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
            assert_eq!(parse_rfc1123_fast(&formatted), Some(expected));
            assert_eq!(
                chrono::DateTime::parse_from_rfc2822(&formatted)
                    .unwrap()
                    .with_timezone(&Utc),
                expected
            );
        }

        // Sweep all 7 weekdays across consecutive days.
        let base = NaiveDate::from_ymd_opt(2026, 1, 1).unwrap();
        for offset in 0..14 {
            let date = base + chrono::Days::new(offset);
            let expected = Utc.from_utc_datetime(&date.and_hms_opt(12, 0, 0).unwrap());
            let formatted = expected.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
            assert_eq!(parse_rfc1123_fast(&formatted), Some(expected));
        }

        // Invalid or non-canonical inputs must return None so callers fall back to chrono.
        let non_fast = [
            "",
            "Tue, 01 Jan 2026 00:00:00 GMT", // wrong weekday (2026-01-01 is Thu)
            "Sat, 29 Feb 2025 00:00:00 GMT", // non-leap year Feb 29
            "Thu, 32 Jan 2026 00:00:00 GMT", // invalid day
            "Thu, 00 Jan 2026 00:00:00 GMT", // zero day
            "Thu, 01 Foo 2026 00:00:00 GMT", // invalid month
            "Xxx, 01 Jan 2026 00:00:00 GMT", // invalid weekday
            "Thu, 01 Jan 2026 24:00:00 GMT", // invalid hour
            "Thu, 01 Jan 2026 00:60:00 GMT", // invalid minute
            "Thu, 01 Jan 2026 23:59:60 GMT", // leap second -> fallback
            "Thu, 1 Jan 2026 00:00:00 GMT",  // single-digit day -> fallback
            "thu, 01 jan 2026 00:00:00 GMT", // lowercase -> fallback
            "Thu, 01 Jan 2026 00:00:00 +0000", // non-GMT offset -> fallback
            "Thu, 01 Jan 2026 00:00:00 UTC", // non-GMT suffix -> fallback
            "Thu, 01 Jan 2026 00:00:00 GMT ", // trailing space
        ];
        for s in non_fast {
            assert_eq!(parse_rfc1123_fast(s), None, "expected None for {s:?}");
        }
    }

    #[cfg(any(feature = "azure-base", feature = "http-base"))]
    #[test]
    fn test_deserialize_rfc1123_xml_and_fallback() {
        use chrono::{DateTime, TimeZone, Utc};

        #[derive(serde::Deserialize)]
        struct Wrapper {
            #[serde(deserialize_with = "deserialize_rfc1123", rename = "Last-Modified")]
            last_modified: DateTime<Utc>,
        }

        // Canonical 29-byte RFC 1123 GMT timestamp via quick-xml (fast path)
        let xml = "<Wrapper><Last-Modified>Thu, 01 Jan 2026 12:34:56 GMT</Last-Modified></Wrapper>";
        let parsed: Wrapper = quick_xml::de::from_str(xml).unwrap();
        assert_eq!(
            parsed.last_modified,
            Utc.with_ymd_and_hms(2026, 1, 1, 12, 34, 56).unwrap()
        );

        // Non-canonical single-digit day falls back to chrono identically
        let xml_single =
            "<Wrapper><Last-Modified>Thu, 1 Jan 2026 12:34:56 GMT</Last-Modified></Wrapper>";
        let parsed_single: Wrapper = quick_xml::de::from_str(xml_single).unwrap();
        assert_eq!(parsed_single.last_modified, parsed.last_modified);

        // Mismatched weekday still fails just like chrono
        let xml_bad_day =
            "<Wrapper><Last-Modified>Tue, 01 Jan 2026 12:34:56 GMT</Last-Modified></Wrapper>";
        assert!(quick_xml::de::from_str::<Wrapper>(xml_bad_day).is_err());

        // Non-leap Feb 29 still fails
        let xml_bad_date =
            "<Wrapper><Last-Modified>Sat, 29 Feb 2025 00:00:00 GMT</Last-Modified></Wrapper>";
        assert!(quick_xml::de::from_str::<Wrapper>(xml_bad_date).is_err());
    }
}
