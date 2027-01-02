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

use crate::client::header::{HeaderConfig, get_etag, header_meta, parse_content_length};
use crate::client::retry::RetryContext;
use crate::client::{HttpResponse, HttpResponseBody};
use crate::path::Path;
use crate::{
    Attribute, Attributes, GetOptions, GetRange, GetResult, GetResultPayload, ObjectMeta, Result,
    RetryConfig,
};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use http::StatusCode;
use http::header::ToStrError;
use http::header::{
    CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_LANGUAGE, CONTENT_LENGTH,
    CONTENT_RANGE, CONTENT_TYPE,
};
use http_body_util::BodyExt;
use std::ops::Range;
use std::sync::Arc;
use tracing::info;

/// A client that can perform a get request
#[async_trait]
pub(crate) trait GetClient: Send + Sync + 'static {
    const STORE: &'static str;

    /// Configure the [`HeaderConfig`] for this client
    const HEADER_CONFIG: HeaderConfig;

    fn retry_config(&self) -> &RetryConfig;

    async fn get_request(
        &self,
        ctx: &mut RetryContext,
        path: &Path,
        options: GetOptions,
    ) -> Result<HttpResponse>;
}

/// Extension trait for [`GetClient`] that adds common retrieval functionality
#[async_trait]
pub(crate) trait GetClientExt {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult>;
}

#[async_trait]
impl<T: GetClient> GetClientExt for Arc<T> {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let ctx = GetContext {
            location: location.clone(),
            options,
            client: Self::clone(self),
            retry_ctx: RetryContext::new(self.retry_config()),
        };

        ctx.get_result().await
    }
}

struct ContentRange {
    /// The range of the object returned
    range: Range<u64>,
    /// The total size of the object being requested
    size: u64,
}

impl ContentRange {
    /// Parse a content range of the form `bytes <range-start>-<range-end>/<size>`
    ///
    /// <https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Content-Range>
    fn from_str(s: &str) -> Option<Self> {
        let rem = s.trim().strip_prefix("bytes ")?;
        let (range, size) = rem.split_once('/')?;
        let size = size.parse().ok()?;

        let (start_s, end_s) = range.split_once('-')?;

        let start = start_s.parse().ok()?;
        let end: u64 = end_s.parse().ok()?;

        Some(Self {
            size,
            range: start..end + 1,
        })
    }
}

/// A specialized `Error` for get-related errors
#[derive(Debug, thiserror::Error)]
enum GetResultError {
    #[error(transparent)]
    Header {
        #[from]
        source: crate::client::header::Error,
    },

    #[error(transparent)]
    InvalidRangeRequest {
        #[from]
        source: crate::util::InvalidGetRange,
    },

    #[error("Received non-partial response when range requested")]
    NotPartial,

    #[error("Content-Range header not present in partial response")]
    NoContentRange,

    #[error("Failed to parse value for CONTENT_RANGE header: \"{value}\"")]
    ParseContentRange { value: String },

    #[error("Content-Range header contained non UTF-8 characters")]
    InvalidContentRange { source: ToStrError },

    #[error("Cache-Control header contained non UTF-8 characters")]
    InvalidCacheControl { source: ToStrError },

    #[error("Content-Disposition header contained non UTF-8 characters")]
    InvalidContentDisposition { source: ToStrError },

    #[error("Content-Encoding header contained non UTF-8 characters")]
    InvalidContentEncoding { source: ToStrError },

    #[error("Content-Language header contained non UTF-8 characters")]
    InvalidContentLanguage { source: ToStrError },

    #[error("Content-Type header contained non UTF-8 characters")]
    InvalidContentType { source: ToStrError },

    #[error("Metadata value for \"{key:?}\" contained non UTF-8 characters")]
    InvalidMetadata { key: String },

    #[error("Requested {expected:?}, got {actual:?}")]
    UnexpectedRange {
        expected: Range<u64>,
        actual: Range<u64>,
    },
}

/// Retry context for a streaming get request
struct GetContext<T: GetClient> {
    client: Arc<T>,
    location: Path,
    options: GetOptions,
    retry_ctx: RetryContext,
}

impl<T: GetClient> GetContext<T> {
    async fn get_result(mut self) -> Result<GetResult> {
        if let Some(r) = &self.options.range {
            r.is_valid().map_err(Self::err)?;
        }

        let request = self
            .client
            .get_request(&mut self.retry_ctx, &self.location, self.options.clone())
            .await?;

        let (parts, body) = request.into_parts();
        let (range, meta) = get_range_meta(
            T::HEADER_CONFIG,
            &self.location,
            self.options.range.as_ref(),
            &parts,
        )
        .map_err(Self::err)?;

        let attributes = get_attributes(T::HEADER_CONFIG, &parts.headers).map_err(Self::err)?;
        let stream = self.retry_stream(body, meta.e_tag.clone(), range.clone());

        Ok(GetResult {
            payload: GetResultPayload::Stream(stream),
            meta,
            range,
            attributes,
            extensions: parts.extensions,
        })
    }

    fn retry_stream(
        self,
        body: HttpResponseBody,
        etag: Option<String>,
        range: Range<u64>,
    ) -> BoxStream<'static, Result<Bytes>> {
        futures_util::stream::try_unfold(
            (self, body, etag, range),
            |(mut ctx, mut body, etag, mut range)| async move {
                while let Some(ret) = body.frame().await {
                    match (ret, &etag) {
                        (Ok(frame), _) => match frame.into_data() {
                            Ok(bytes) => {
                                range.start += bytes.len() as u64;
                                return Ok(Some((bytes, (ctx, body, etag, range))));
                            }
                            Err(_) => continue, // Isn't data frame
                        },
                        // Retry all response body errors
                        (Err(e), Some(etag)) if !ctx.retry_ctx.exhausted() => {
                            let sleep = ctx.retry_ctx.backoff();
                            info!(
                                "Encountered error while reading response body: {}. Retrying in {}s",
                                e,
                                sleep.as_secs_f32()
                            );

                            tokio::time::sleep(sleep).await;

                            let options = GetOptions {
                                range: Some(GetRange::Bounded(range.clone())),
                                ..ctx.options.clone()
                            };

                            // Note: this will potentially retry internally if applicable
                            let request = ctx
                                .client
                                .get_request(&mut ctx.retry_ctx, &ctx.location, options)
                                .await
                                .map_err(Self::err)?;

                            let (parts, retry_body) = request.into_parts();
                            let retry_etag = get_etag(&parts.headers).map_err(Self::err)?;

                            if etag != &retry_etag {
                                // Return the original error
                                return Err(Self::err(e));
                            }

                            // Validate the status and range of the retry response
                            let actual = match parts.status {
                                StatusCode::PARTIAL_CONTENT => {
                                    parse_range(&parts.headers).map_err(Self::err)?.range
                                }
                                StatusCode::OK => {
                                    let Some(val) = parts.headers.get(CONTENT_LENGTH) else {
                                        return Err(Self::err(GetResultError::NotPartial));
                                    };
                                    let size = parse_content_length(val)
                                        .map_err(GetResultError::from)
                                        .map_err(Self::err)?;
                                    let actual = 0..size;
                                    if actual != range {
                                        return Err(Self::err(GetResultError::NotPartial));
                                    }
                                    actual
                                }
                                _ => return Err(Self::err(GetResultError::NotPartial)),
                            };

                            // Exact match — use body as-is
                            if actual == range {
                                body = retry_body;
                            } else if actual.start <= range.start && actual.end >= range.end
                            {
                                // Received range is a superset for requested content,
                                // skip leading bytes to align to the needed offset.
                                let skip = (range.start - actual.start) as usize;
                                let mut skipped = 0;
                                let mut retry_body = retry_body;
                                while skipped < skip {
                                    let frame = retry_body.frame().await
                                        .ok_or_else(|| Self::err(GetResultError::UnexpectedRange {
                                            expected: range.clone(), actual: actual.clone(),
                                        }))?
                                        .map_err(Self::err)?;
                                    let Some(bytes) = frame.into_data().ok() else { continue };
                                    let remaining = skip - skipped;
                                    if bytes.len() <= remaining {
                                        skipped += bytes.len();
                                    } else {
                                        let keep = bytes.slice(remaining..);
                                        range.start += keep.len() as u64;
                                        body = retry_body;
                                        let etag = Some(etag.clone());
                                        return Ok(Some((keep, (ctx, body, etag, range))));
                                    }
                                }
                                body = retry_body;
                            } else {
                                return Err(Self::err(
                                    GetResultError::UnexpectedRange {
                                        expected: range,
                                        actual,
                                    },
                                ));
                            }
                        }
                        (Err(e), _) => return Err(Self::err(e)),
                    }
                }
                Ok(None)
            },
        )
            .boxed()
    }

    fn err<E: std::error::Error + Send + Sync + 'static>(e: E) -> crate::Error {
        crate::Error::Generic {
            store: T::STORE,
            source: Box::new(e),
        }
    }
}

fn get_range_meta(
    cfg: HeaderConfig,
    location: &Path,
    range: Option<&GetRange>,
    response: &http::response::Parts,
) -> Result<(Range<u64>, ObjectMeta), GetResultError> {
    let mut meta = header_meta(location, &response.headers, cfg)?;
    let range = if let Some(expected) = range {
        match response.status {
            StatusCode::PARTIAL_CONTENT => {
                let value = parse_range(&response.headers)?;
                let actual = value.range;

                // Update size to reflect the full size of the object (#5272)
                meta.size = value.size;

                let expected = expected.as_range(meta.size)?;
                if actual != expected {
                    return Err(GetResultError::UnexpectedRange { expected, actual });
                }

                actual
            }
            StatusCode::OK => {
                // RFC 9110 §14.2 / §14.4: servers may reply 200 OK with the full
                // representation; ignore any Content-Range header and accept the
                // response only when Content-Length is explicit and the requested
                // range covers the entire object.
                if !response.headers.contains_key(CONTENT_LENGTH) {
                    return Err(GetResultError::NotPartial);
                }
                let expected = expected.as_range(meta.size)?;
                if expected != (0..meta.size) {
                    return Err(GetResultError::NotPartial);
                }

                expected
            }
            _ => return Err(GetResultError::NotPartial),
        }
    } else {
        0..meta.size
    };

    Ok((range, meta))
}

/// Extracts the [CONTENT_RANGE] header
fn parse_range(headers: &http::HeaderMap) -> Result<ContentRange, GetResultError> {
    let val = headers
        .get(CONTENT_RANGE)
        .ok_or(GetResultError::NoContentRange)?;

    let value = val
        .to_str()
        .map_err(|source| GetResultError::InvalidContentRange { source })?;

    ContentRange::from_str(value).ok_or_else(|| {
        let value = value.into();
        GetResultError::ParseContentRange { value }
    })
}

/// Extracts [`Attributes`] from the response headers
fn get_attributes(
    cfg: HeaderConfig,
    headers: &http::HeaderMap,
) -> Result<Attributes, GetResultError> {
    macro_rules! parse_attributes {
        ($headers:expr, $(($header:expr, $attr:expr, $map_err:expr)),*) => {{
            let mut attributes = Attributes::new();
            $(
            if let Some(x) = $headers.get($header) {
                let x = x.to_str().map_err($map_err)?;
                attributes.insert($attr, x.to_string().into());
            }
            )*
            attributes
        }}
    }

    let mut attributes = parse_attributes!(
        headers,
        (CACHE_CONTROL, Attribute::CacheControl, |source| {
            GetResultError::InvalidCacheControl { source }
        }),
        (
            CONTENT_DISPOSITION,
            Attribute::ContentDisposition,
            |source| GetResultError::InvalidContentDisposition { source }
        ),
        (CONTENT_ENCODING, Attribute::ContentEncoding, |source| {
            GetResultError::InvalidContentEncoding { source }
        }),
        (CONTENT_LANGUAGE, Attribute::ContentLanguage, |source| {
            GetResultError::InvalidContentLanguage { source }
        }),
        (CONTENT_TYPE, Attribute::ContentType, |source| {
            GetResultError::InvalidContentType { source }
        })
    );

    // Add attributes that match the user-defined metadata prefix (e.g. x-amz-meta-)
    if let Some(prefix) = cfg.user_defined_metadata_prefix {
        for (key, val) in headers {
            if let Some(suffix) = key.as_str().strip_prefix(prefix) {
                if let Ok(val_str) = val.to_str() {
                    attributes.insert(
                        Attribute::Metadata(suffix.to_string().into()),
                        val_str.to_string().into(),
                    );
                } else {
                    return Err(GetResultError::InvalidMetadata {
                        key: key.to_string(),
                    });
                }
            }
        }
    }
    Ok(attributes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::header::*;

    fn make_response(
        object_size: usize,
        status: StatusCode,
        content_range: Option<&str>,
        headers: Option<Vec<(&str, &str)>>,
    ) -> http::response::Parts {
        let mut builder = http::Response::builder();
        if let Some(range) = content_range {
            builder = builder.header(CONTENT_RANGE, range);
        }

        if let Some(headers) = headers {
            for (key, value) in headers {
                builder = builder.header(key, value);
            }
        }

        builder
            .status(status)
            .header(CONTENT_LENGTH, object_size)
            .body(())
            .unwrap()
            .into_parts()
            .0
    }

    const CFG: HeaderConfig = HeaderConfig {
        etag_required: false,
        last_modified_required: false,
        stored_size_header: None,
        version_header: None,
        user_defined_metadata_prefix: Some("x-test-meta-"),
    };

    #[tokio::test]
    async fn test_get_range_meta() {
        let path = Path::from("test");

        let resp = make_response(12, StatusCode::OK, None, None);
        let (range, meta) = get_range_meta(CFG, &path, None, &resp).unwrap();
        assert_eq!(meta.size, 12);
        assert_eq!(range, 0..12);

        let get_range = GetRange::from(2..3);

        let resp = make_response(12, StatusCode::PARTIAL_CONTENT, Some("bytes 2-2/12"), None);
        let (range, meta) = get_range_meta(CFG, &path, Some(&get_range), &resp).unwrap();
        assert_eq!(meta.size, 12);
        assert_eq!(range, 2..3);

        let resp = make_response(12, StatusCode::OK, None, None);
        let err = get_range_meta(CFG, &path, Some(&get_range), &resp).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Received non-partial response when range requested"
        );

        let resp = make_response(12, StatusCode::PARTIAL_CONTENT, Some("bytes 2-3/12"), None);
        let err = get_range_meta(CFG, &path, Some(&get_range), &resp).unwrap_err();
        assert_eq!(err.to_string(), "Requested 2..3, got 2..4");

        let resp = make_response(12, StatusCode::PARTIAL_CONTENT, Some("bytes 2-2/*"), None);
        let err = get_range_meta(CFG, &path, Some(&get_range), &resp).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Failed to parse value for CONTENT_RANGE header: \"bytes 2-2/*\""
        );

        let resp = make_response(12, StatusCode::PARTIAL_CONTENT, None, None);
        let err = get_range_meta(CFG, &path, Some(&get_range), &resp).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Content-Range header not present in partial response"
        );

        let resp = make_response(2, StatusCode::PARTIAL_CONTENT, Some("bytes 2-3/2"), None);
        let err = get_range_meta(CFG, &path, Some(&get_range), &resp).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Wanted range starting at 2, but object was only 2 bytes long"
        );

        let resp = make_response(6, StatusCode::PARTIAL_CONTENT, Some("bytes 2-5/6"), None);
        let (range, meta) = get_range_meta(CFG, &path, Some(&GetRange::Suffix(4)), &resp).unwrap();
        assert_eq!(meta.size, 6);
        assert_eq!(range, 2..6);

        let resp = make_response(6, StatusCode::PARTIAL_CONTENT, Some("bytes 2-3/6"), None);
        let err = get_range_meta(CFG, &path, Some(&GetRange::Suffix(4)), &resp).unwrap_err();
        assert_eq!(err.to_string(), "Requested 2..6, got 2..4");
    }

    #[test]
    fn test_get_range_meta_ok_full_range() {
        let path = Path::from("test");

        // 200 OK is accepted when the requested range covers the entire object,
        // ignoring any stray Content-Range header per RFC 9110 §14.4.
        for (req_range, content_range) in [
            (GetRange::Bounded(0..12), None),
            (GetRange::Bounded(0..12), Some("bytes 0-11/12")),
            (GetRange::Bounded(0..12), Some("invalid")),
            (GetRange::Bounded(0..100), None),
            (GetRange::Offset(0), None),
            (GetRange::Suffix(12), None),
            (GetRange::Suffix(100), None),
        ] {
            let resp = make_response(12, StatusCode::OK, content_range, None);
            let (range, meta) = get_range_meta(CFG, &path, Some(&req_range), &resp).unwrap();
            assert_eq!(meta.size, 12);
            assert_eq!(range, 0..12);
        }

        // Empty object with suffix range resolves to 0..0.
        let resp = make_response(0, StatusCode::OK, None, None);
        let (range, meta) = get_range_meta(CFG, &path, Some(&GetRange::Suffix(10)), &resp).unwrap();
        assert_eq!(meta.size, 0);
        assert_eq!(range, 0..0);

        // 200 OK for partial sub-ranges is still rejected as NotPartial.
        for req_range in [
            GetRange::Bounded(0..11),
            GetRange::Bounded(1..12),
            GetRange::Offset(1),
            GetRange::Suffix(11),
            GetRange::Suffix(0),
        ] {
            let resp = make_response(12, StatusCode::OK, None, None);
            let err = get_range_meta(CFG, &path, Some(&req_range), &resp).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Received non-partial response when range requested",
                "range: {req_range:?}"
            );
        }

        // Out-of-bounds ranges return InvalidRangeRequest even on 200 OK.
        let resp = make_response(12, StatusCode::OK, None, None);
        let err = get_range_meta(CFG, &path, Some(&GetRange::Bounded(12..20)), &resp).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Wanted range starting at 12, but object was only 12 bytes long"
        );

        let resp = make_response(0, StatusCode::OK, None, None);
        let err = get_range_meta(CFG, &path, Some(&GetRange::Offset(0)), &resp).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Wanted range starting at 0, but object was only 0 bytes long"
        );

        // Other non-206 statuses are rejected even for a full-object range.
        let resp = make_response(12, StatusCode::NO_CONTENT, None, None);
        let err = get_range_meta(CFG, &path, Some(&GetRange::Bounded(0..12)), &resp).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Received non-partial response when range requested"
        );
    }

    #[test]
    fn test_get_missing_content_length() {
        // Mirrors the GCS config: size falls back to x-goog-stored-content-length.
        const RELAXED: HeaderConfig = HeaderConfig {
            stored_size_header: Some("x-goog-stored-content-length"),
            ..CFG
        };
        let path = Path::from("test");

        let resp = |headers: &[(&str, &str)]| {
            let mut builder = http::Response::builder().status(StatusCode::OK);
            for (k, v) in headers {
                builder = builder.header(*k, *v);
            }
            builder.body(()).unwrap().into_parts().0
        };

        // No Content-Length, stored-size header present -> best-effort size from fallback.
        let r = resp(&[("x-goog-stored-content-length", "355")]);
        let (range, meta) = get_range_meta(RELAXED, &path, None, &r).unwrap();
        assert_eq!(meta.size, 355);
        assert_eq!(range, 0..355);

        // Ranged requests must NOT accept 200 OK using only stored_size_header fallback
        // (e.g. GCS decompressive transcoding sends chunked uncompressed bytes without Content-Length).
        for req_range in [
            GetRange::Offset(0),
            GetRange::Bounded(0..355),
            GetRange::Suffix(355),
        ] {
            let err = get_range_meta(RELAXED, &path, Some(&req_range), &r).unwrap_err();
            assert_eq!(
                err.to_string(),
                "Received non-partial response when range requested",
                "range: {req_range:?}"
            );
        }

        // No Content-Length and the stored-size header also absent -> still an error.
        let r = resp(&[]);
        let err = get_range_meta(RELAXED, &path, None, &r).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Content-Length Header missing from response"
        );

        // A present Content-Length always wins over the fallback.
        let r = resp(&[
            ("content-length", "10"),
            ("x-goog-stored-content-length", "355"),
        ]);
        let (_, meta) = get_range_meta(RELAXED, &path, None, &r).unwrap();
        assert_eq!(meta.size, 10);

        // With the strict default (S3/Azure), a missing Content-Length is still fatal.
        let r = resp(&[]);
        let err = get_range_meta(CFG, &path, None, &r).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Content-Length Header missing from response"
        );
    }

    #[test]
    fn test_get_attributes() {
        let resp = make_response(
            12,
            StatusCode::OK,
            None,
            Some(vec![("x-test-meta-foo", "bar")]),
        );

        let attributes = get_attributes(CFG, &resp.headers).unwrap();
        assert_eq!(
            attributes.get(&Attribute::Metadata("foo".into())),
            Some(&"bar".into())
        );
    }

    #[tokio::test]
    async fn test_retry_stream_ok_status() {
        use crate::BackoffConfig;
        use crate::client::{HttpError, HttpErrorKind};
        use futures_util::stream;
        use http_body_util::StreamBody;
        use hyper::body::Frame;
        use parking_lot::Mutex;
        use std::collections::VecDeque;
        use std::time::Duration;

        #[derive(Debug)]
        struct StubClient {
            responses: Mutex<VecDeque<HttpResponse>>,
            retry_config: RetryConfig,
        }

        #[async_trait]
        impl GetClient for StubClient {
            const STORE: &'static str = "STUB";
            const HEADER_CONFIG: HeaderConfig = HeaderConfig {
                etag_required: false,
                last_modified_required: false,
                stored_size_header: Some("x-goog-stored-content-length"),
                version_header: None,
                user_defined_metadata_prefix: None,
            };

            fn retry_config(&self) -> &RetryConfig {
                &self.retry_config
            }

            async fn get_request(
                &self,
                _ctx: &mut RetryContext,
                _path: &Path,
                _options: GetOptions,
            ) -> Result<HttpResponse> {
                Ok(self.responses.lock().pop_front().unwrap())
            }
        }

        fn err_body(prefix: Option<&'static [u8]>) -> HttpResponseBody {
            let mut frames: Vec<Result<Frame<Bytes>, HttpError>> = Vec::new();
            if let Some(bytes) = prefix {
                frames.push(Ok(Frame::data(Bytes::from_static(bytes))));
            }
            frames.push(Err(HttpError::new(
                HttpErrorKind::Unknown,
                std::io::Error::other("injected"),
            )));
            HttpResponseBody::new(StreamBody::new(stream::iter(frames)))
        }

        let run_retry = |prefix: Option<&'static [u8]>, retry_resp: HttpResponse| async move {
            let initial = http::Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_LENGTH, 10)
                .header(ETAG, "abc")
                .body(err_body(prefix))
                .unwrap();
            let client = Arc::new(StubClient {
                responses: Mutex::new(VecDeque::from([initial, retry_resp])),
                retry_config: RetryConfig {
                    backoff: BackoffConfig {
                        init_backoff: Duration::from_millis(1),
                        max_backoff: Duration::from_millis(10),
                        base: 2.0,
                    },
                    max_retries: 1,
                    retry_timeout: Duration::from_secs(10),
                },
            });
            client
                .get_opts(&Path::from("test"), GetOptions::default())
                .await
                .unwrap()
                .bytes()
                .await
        };

        let retry_resp = |status: StatusCode, headers: &[(&str, &str)]| {
            let mut b = http::Response::builder().status(status).header(ETAG, "abc");
            for (k, v) in headers {
                b = b.header(*k, *v);
            }
            b.body(HttpResponseBody::from("helloworld".to_string()))
                .unwrap()
        };

        // 200 OK retry matching full remaining range 0..10 succeeds (ignoring stray Content-Range).
        let bytes = run_retry(
            None,
            retry_resp(
                StatusCode::OK,
                &[("content-length", "10"), ("content-range", "invalid")],
            ),
        )
        .await
        .unwrap();
        assert_eq!(bytes.as_ref(), b"helloworld");

        // Partial remaining range, stored_size_header-only, and non-200/206 retries fail as NotPartial.
        for (prefix, status, headers) in [
            (
                Some(&b"hello"[..]),
                StatusCode::OK,
                &[("content-length", "10")][..],
            ),
            (
                None,
                StatusCode::OK,
                &[("x-goog-stored-content-length", "10")][..],
            ),
            (None, StatusCode::ACCEPTED, &[("content-length", "10")][..]),
        ] {
            let err = run_retry(prefix, retry_resp(status, headers))
                .await
                .unwrap_err();
            assert!(
                err.to_string()
                    .contains("Received non-partial response when range requested"),
                "{err}"
            );
        }
    }
}
#[cfg(all(test, feature = "http-base", not(target_arch = "wasm32")))]
mod http_tests {
    use crate::client::mock_server::MockServer;
    use crate::client::{HttpError, HttpErrorKind, HttpResponseBody};
    use crate::http::HttpBuilder;
    use crate::path::Path;
    use crate::{ClientOptions, ObjectStoreExt, RetryConfig};
    use bytes::Bytes;
    use futures_util::FutureExt;
    use http::header::{CONNECTION, CONTENT_LENGTH, CONTENT_RANGE, ETAG, RANGE};
    use http::{Response, StatusCode};
    use hyper::body::Frame;
    use std::pin::Pin;
    use std::task::{Context, Poll, ready};
    use std::time::Duration;

    #[derive(Debug, thiserror::Error)]
    #[error("ChunkedErr")]
    struct ChunkedErr {}

    /// A Body from a list of results
    ///
    /// Sleeps between each frame to avoid the HTTP Server coalescing the frames
    struct Chunked {
        chunks: std::vec::IntoIter<Result<Bytes, ()>>,
        sleep: Option<Pin<Box<tokio::time::Sleep>>>,
    }

    impl Chunked {
        fn new(v: Vec<Result<Bytes, ()>>) -> Self {
            Self {
                chunks: v.into_iter(),
                sleep: None,
            }
        }
    }

    impl hyper::body::Body for Chunked {
        type Data = Bytes;
        type Error = HttpError;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            if let Some(sleep) = &mut self.sleep {
                ready!(sleep.poll_unpin(cx));
                self.sleep = None;
            }

            Poll::Ready(match self.chunks.next() {
                None => None,
                Some(Ok(b)) => {
                    self.sleep = Some(Box::pin(tokio::time::sleep(Duration::from_millis(1))));
                    Some(Ok(Frame::data(b)))
                }
                Some(Err(_)) => Some(Err(HttpError::new(HttpErrorKind::Unknown, ChunkedErr {}))),
            })
        }
    }

    impl From<Chunked> for HttpResponseBody {
        fn from(value: Chunked) -> Self {
            Self::new(value)
        }
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn test_get_range_body_length() {
        let mock = MockServer::new().await;
        let store = HttpBuilder::new()
            .with_client_options(ClientOptions::new().with_allow_http(true))
            .with_url(mock.url())
            .build()
            .unwrap();
        let path = Path::from("test");

        // A transport error triggers a retry. The retry covers the original range
        // but ends cleanly after five bytes, without a Content-Length header.
        mock.push(
            Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(CONTENT_RANGE, "bytes 0-9/10")
                .header(CONTENT_LENGTH, 10)
                .header(ETAG, "abc")
                .body(Chunked::new(vec![Ok(Bytes::from_static(b"he")), Err(())]))
                .unwrap(),
        );
        mock.push_fn(|req| {
            assert_eq!(req.headers()[RANGE], "bytes=2-9");
            Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(CONTENT_RANGE, "bytes 0-9/10")
                .header(ETAG, "abc")
                .body(Chunked::new(vec![Ok(Bytes::from_static(b"hello"))]))
                .unwrap()
        });
        let err = store.get_range(&path, 0..10).await.unwrap_err();
        assert!(
            err.to_string().contains("expected 10 bytes, got 5"),
            "{err}"
        );

        // The first response can also have a complete HTTP body whose length
        // disagrees with Content-Range.
        for body in ["ab", "abc", "abcd"] {
            mock.push(
                Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(CONTENT_RANGE, "bytes 5-7/10")
                    .header(CONTENT_LENGTH, body.len())
                    .body(body.to_string())
                    .unwrap(),
            );
            let result = store.get_range(&path, 5..8).await;
            if body.len() == 3 {
                assert_eq!(result.unwrap().as_ref(), b"abc");
            } else {
                let err = result.unwrap_err();
                let message = format!("expected 3 bytes, got {}", body.len());
                assert!(err.to_string().contains(&message), "{err}");
            }
        }
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn test_stream_retry() {
        let mock = MockServer::new().await;
        let retry = RetryConfig {
            backoff: Default::default(),
            max_retries: 3,
            retry_timeout: Duration::from_secs(1000),
        };

        let options = ClientOptions::new().with_allow_http(true);
        let store = HttpBuilder::new()
            .with_client_options(options)
            .with_retry(retry)
            .with_url(mock.url())
            .build()
            .unwrap();

        let path = Path::from("test");

        // Test basic
        let resp = Response::builder()
            .header(CONTENT_LENGTH, 11)
            .header(ETAG, "123")
            .body("Hello World".to_string())
            .unwrap();

        mock.push(resp);

        let b = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(b.as_ref(), b"Hello World");

        // Test basic with range
        let resp = Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(CONTENT_LENGTH, 4)
            .header(ETAG, "123")
            .header(CONTENT_RANGE, "bytes 1-4/11")
            .body("ello".to_string())
            .unwrap();

        mock.push(resp);

        let b = store.get_range(&path, 1..5).await.unwrap();
        assert_eq!(b.as_ref(), b"ello");

        // NOTE: if debug_assertions is true, hyper panics with response content length header
        // value does not match the length of response body.
        if !cfg!(debug_assertions) {
            // Test retry if a response body is incomplete.
            mock.push(
                Response::builder()
                    .header(CONTENT_LENGTH, 12)
                    .header(ETAG, "123")
                    // connection: close disables keep alive
                    .header(CONNECTION, "close")
                    .body("Hello".to_string())
                    .unwrap(),
            );

            mock.push_fn(|req| {
                assert_eq!(
                    req.headers().get(RANGE).unwrap().to_str().unwrap(),
                    "bytes=5-11"
                );

                Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(CONTENT_LENGTH, 7)
                    .header(ETAG, "123")
                    .header(CONTENT_RANGE, "bytes 5-11/12")
                    .body(" World!".to_string())
                    .unwrap()
            });

            let ret = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(ret.as_ref(), b"Hello World!");

            // Test retry if a get range response body is incomplete.
            mock.push(
                Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(CONTENT_LENGTH, 5)
                    .header(CONNECTION, "close")
                    .header(ETAG, "123")
                    .header(CONTENT_RANGE, "bytes 6-10/12")
                    .body("Wo".to_string())
                    .unwrap(),
            );

            mock.push_fn(|req| {
                assert_eq!(
                    req.headers().get(RANGE).unwrap().to_str().unwrap(),
                    "bytes=8-10"
                );

                Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(CONTENT_LENGTH, 3)
                    .header(ETAG, "123")
                    .header(CONTENT_RANGE, "bytes 8-10/12")
                    .body("rld".to_string())
                    .unwrap()
            });

            let ret = store.get_range(&path, 6..11).await.unwrap();
            assert_eq!(ret.as_ref(), b"World");
        }

        // Should retry with range
        mock.push(
            Response::builder()
                .header(CONTENT_LENGTH, 10)
                .header(ETAG, "123")
                .body(Chunked::new(vec![
                    Ok(Bytes::from_static(b"banana")),
                    Err(()),
                ]))
                .unwrap(),
        );

        mock.push_fn(|req| {
            assert_eq!(
                req.headers().get(RANGE).unwrap().to_str().unwrap(),
                "bytes=6-9"
            );

            Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(CONTENT_LENGTH, 4)
                .header(ETAG, "123")
                .header(CONTENT_RANGE, "bytes 6-9/10")
                .body("1234".to_string())
                .unwrap()
        });

        let ret = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(ret.as_ref(), b"banana1234");

        // Should retry multiple times
        mock.push(
            Response::builder()
                .header(CONTENT_LENGTH, 20)
                .header(ETAG, "foo")
                .body(Chunked::new(vec![
                    Ok(Bytes::from_static(b"hello")),
                    Err(()),
                ]))
                .unwrap(),
        );

        mock.push_fn(|req| {
            assert_eq!(
                req.headers().get(RANGE).unwrap().to_str().unwrap(),
                "bytes=5-19"
            );

            Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(CONTENT_LENGTH, 15)
                .header(ETAG, "foo")
                .header(CONTENT_RANGE, "bytes 5-19/20")
                .body(Chunked::new(vec![Ok(Bytes::from_static(b"baz")), Err(())]))
                .unwrap()
        });

        mock.push_fn::<_, String>(|req| {
            assert_eq!(
                req.headers().get(RANGE).unwrap().to_str().unwrap(),
                "bytes=8-19"
            );
            Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body("ignored".to_string())
                .unwrap()
        });

        mock.push_fn(|req| {
            assert_eq!(
                req.headers().get(RANGE).unwrap().to_str().unwrap(),
                "bytes=8-19"
            );

            Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(CONTENT_LENGTH, 12)
                .header(ETAG, "foo")
                .header(CONTENT_RANGE, "bytes 8-19/20")
                .body("123456789012".to_string())
                .unwrap()
        });

        let ret = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(ret.as_ref(), b"hellobaz123456789012");

        // Should abort if etag doesn't match
        mock.push(
            Response::builder()
                .header(CONTENT_LENGTH, 12)
                .header(ETAG, "foo")
                .body(Chunked::new(vec![Ok(Bytes::from_static(b"test")), Err(())]))
                .unwrap(),
        );

        mock.push_fn(|req| {
            assert_eq!(
                req.headers().get(RANGE).unwrap().to_str().unwrap(),
                "bytes=4-11"
            );

            Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(CONTENT_LENGTH, 7)
                .header(ETAG, "baz")
                .header(CONTENT_RANGE, "bytes 4-11/12")
                .body("1234567".to_string())
                .unwrap()
        });

        let err = store.get(&path).await.unwrap().bytes().await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "Generic HTTP error: HTTP error: request or response body error"
        );
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn test_retry_validate_content_range() {
        let mock = MockServer::new().await;
        let retry = RetryConfig {
            backoff: Default::default(),
            max_retries: 3,
            retry_timeout: Duration::from_secs(1000),
        };

        let options = ClientOptions::new().with_allow_http(true);
        let store = HttpBuilder::new()
            .with_client_options(options)
            .with_retry(retry)
            .with_url(mock.url())
            .build()
            .unwrap();

        let path = Path::from("test");

        mock.push(
            Response::builder()
                .header(CONTENT_LENGTH, 10)
                .header(ETAG, "abc")
                .body(Chunked::new(vec![
                    Ok(Bytes::from_static(b"hello")),
                    Err(()),
                ]))
                .unwrap(),
        );

        mock.push_fn(|req| {
            assert_eq!(
                req.headers().get(RANGE).unwrap().to_str().unwrap(),
                "bytes=5-9"
            );

            Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(CONTENT_LENGTH, 10)
                .header(ETAG, "abc")
                .header(CONTENT_RANGE, "bytes 0-9/10")
                .body("helloworld".to_string())
                .unwrap()
        });

        let result = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(
            result.as_ref(),
            b"helloworld",
            "expected correct 10-byte content"
        );
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn test_http_200_full_range() {
        use crate::{Error, GetOptions, GetRange, ObjectStore};

        let mock = MockServer::new().await;
        let store = HttpBuilder::new()
            .with_client_options(ClientOptions::new().with_allow_http(true))
            .with_url(mock.url())
            .build()
            .unwrap();
        let path = Path::from("data.bin");

        // Exact #806 case: 200 OK with stray Content-Range for full-object bounded range.
        mock.push_fn(|req| {
            assert_eq!(req.headers()[RANGE], "bytes=0-11");
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_LENGTH, 12)
                .header(CONTENT_RANGE, "bytes 0-11/12")
                .body("hello world!".to_string())
                .unwrap()
        });
        let b = store.get_range(&path, 0..12).await.unwrap();
        assert_eq!(b.as_ref(), b"hello world!");

        // Full-object ranges via Bounded (clamped), Offset(0), and Suffix without Content-Range.
        for (req_range, expected_header) in [
            (GetRange::Bounded(0..100), "bytes=0-99"),
            (GetRange::Offset(0), "bytes=0-"),
            (GetRange::Suffix(12), "bytes=-12"),
            (GetRange::Suffix(100), "bytes=-100"),
        ] {
            mock.push_fn(move |req| {
                assert_eq!(req.headers()[RANGE], expected_header);
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_LENGTH, 12)
                    .body("hello world!".to_string())
                    .unwrap()
            });
            let opts = GetOptions {
                range: Some(req_range),
                ..Default::default()
            };
            let res = store.get_opts(&path, opts).await.unwrap();
            assert_eq!(res.range, 0..12);
            assert_eq!(res.meta.size, 12);
            assert_eq!(res.bytes().await.unwrap().as_ref(), b"hello world!");
        }

        // Empty object with Suffix range and 200 OK.
        mock.push_fn(|req| {
            assert_eq!(req.headers()[RANGE], "bytes=-10");
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_LENGTH, 0)
                .body(String::new())
                .unwrap()
        });
        let res = store
            .get_opts(
                &path,
                GetOptions {
                    range: Some(GetRange::Suffix(10)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(res.range, 0..0);
        assert_eq!(res.meta.size, 0);
        assert!(res.bytes().await.unwrap().is_empty());

        // Partial and out-of-bounds ranges on 200 OK still return Error::NotSupported.
        for req_range in [
            GetRange::Bounded(0..11),
            GetRange::Bounded(2..5),
            GetRange::Offset(1),
            GetRange::Suffix(5),
            GetRange::Bounded(12..20),
        ] {
            mock.push(
                Response::builder()
                    .status(StatusCode::OK)
                    .header(CONTENT_LENGTH, 12)
                    .body("hello world!".to_string())
                    .unwrap(),
            );
            let err = store
                .get_opts(
                    &path,
                    GetOptions {
                        range: Some(req_range),
                        ..Default::default()
                    },
                )
                .await
                .unwrap_err();
            assert!(
                matches!(err, Error::NotSupported { .. }),
                "expected NotSupported, got {err:?}"
            );
        }

        // 200 OK without Content-Length for a ranged request is rejected as NotSupported.
        mock.push(
            Response::builder()
                .status(StatusCode::OK)
                .body(Chunked::new(vec![Ok(Bytes::from_static(b"hello world!"))]))
                .unwrap(),
        );
        let err = store.get_range(&path, 0..12).await.unwrap_err();
        assert!(
            matches!(err, Error::NotSupported { .. }),
            "expected NotSupported, got {err:?}"
        );

        // Non-200/206 status for a full-object range is rejected as NotSupported.
        mock.push(
            Response::builder()
                .status(StatusCode::ACCEPTED)
                .header(CONTENT_LENGTH, 12)
                .body("hello world!".to_string())
                .unwrap(),
        );
        let err = store.get_range(&path, 0..12).await.unwrap_err();
        assert!(
            matches!(err, Error::NotSupported { .. }),
            "expected NotSupported, got {err:?}"
        );
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn test_stream_retry_200_full_range() {
        let mock = MockServer::new().await;
        let retry = RetryConfig {
            backoff: Default::default(),
            max_retries: 3,
            retry_timeout: Duration::from_secs(1000),
        };
        let store = HttpBuilder::new()
            .with_client_options(ClientOptions::new().with_allow_http(true))
            .with_retry(retry)
            .with_url(mock.url())
            .build()
            .unwrap();
        let path = Path::from("test");

        // Error before any data bytes arrive: retry requests bytes=0-9, server responds 200 OK.
        mock.push(
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_LENGTH, 10)
                .header(ETAG, "abc")
                .body(Chunked::new(vec![Ok(Bytes::new()), Err(())]))
                .unwrap(),
        );
        mock.push_fn(|req| {
            assert_eq!(req.headers()[RANGE], "bytes=0-9");
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_LENGTH, 10)
                .header(ETAG, "abc")
                .body("helloworld".to_string())
                .unwrap()
        });
        let result = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(result.as_ref(), b"helloworld");

        // Error after partial data arrives: retry requests bytes=5-9, 200 OK must be rejected.
        mock.push(
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_LENGTH, 10)
                .header(ETAG, "abc")
                .body(Chunked::new(vec![
                    Ok(Bytes::from_static(b"hello")),
                    Err(()),
                ]))
                .unwrap(),
        );
        mock.push_fn(|req| {
            assert_eq!(req.headers()[RANGE], "bytes=5-9");
            Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_LENGTH, 10)
                .header(ETAG, "abc")
                .body("helloworld".to_string())
                .unwrap()
        });
        let err = store.get(&path).await.unwrap().bytes().await.unwrap_err();
        assert!(
            err.to_string().contains("Range request not supported"),
            "{err}"
        );
    }
}
