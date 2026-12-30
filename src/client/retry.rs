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

//! [`RetryConfig`] connection retry policy

use crate::PutPayload;
use crate::client::backoff::{Backoff, BackoffConfig};
use crate::client::builder::{HttpRequestBuilder, RequestBuilderError};
use crate::client::{HttpClient, HttpError, HttpErrorKind, HttpRequest, HttpResponse};
use futures_util::future::BoxFuture;
use http::StatusCode;
use http::header::LOCATION;
use http::{Method, Uri};
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use std::time::{Duration, Instant};
use tracing::info;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
use web_time::{Duration, Instant};

/// A terminal HTTP request failure after the configured retry policy stops.
///
/// Provider operations may wrap this error in [`crate::Error`]. Callers that
/// need the response status or body can find it by walking the error source
/// chain and downcasting to `RetryError`.
///
/// # Example
///
/// Find the `RetryError`, if any, behind an [`Error`](crate::Error):
///
/// ```
/// use object_store::RetryError;
/// use std::error::Error;
///
/// /// Returns the first `RetryError` in the source chain
/// fn find_retry_error(error: &object_store::Error) -> Option<&RetryError> {
///     let mut current: &(dyn Error + 'static) = error;
///     loop {
///         if let Some(retry_error) = current.downcast_ref::<RetryError>() {
///             return Some(retry_error);
///         }
///         current = current.source()?;
///     }
/// }
///
/// /// Returns true if the request failed with HTTP 429 or an S3 `SlowDown` response
/// fn is_throttled(error: &object_store::Error) -> bool {
///     let Some(retry_error) = find_retry_error(error) else {
///         return false;
///     };
///     // The status and body of the final response, if one was received
///     let status = retry_error.status().map(|status| status.as_u16());
///     let body = retry_error.body().unwrap_or_default();
///     status == Some(429) || (status == Some(503) && body.contains("<Code>SlowDown</Code>"))
/// }
/// ```
#[derive(Debug)]
pub struct RetryError(Box<RetryErrorImpl>);

/// Box error to avoid large error variant
#[derive(Debug)]
struct RetryErrorImpl {
    method: Option<Method>,
    uri: Option<Uri>,
    retries: usize,
    max_retries: usize,
    elapsed: Duration,
    retry_timeout: Duration,
    inner: RequestError,
}

impl std::fmt::Display for RetryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0.method {
            Some(method) => write!(f, "Error performing {method} ")?,
            None => write!(f, "Error performing request ")?,
        }
        match &self.0.uri {
            Some(uri) => write!(f, "{uri} ")?,
            None if self.0.method.is_some() => write!(f, "REDACTED ")?,
            None => {}
        }
        write!(f, "in {:?}", self.0.elapsed)?;
        if self.0.retries != 0 {
            write!(
                f,
                ", after {} retries, max_retries: {}, retry_timeout: {:?} ",
                self.0.retries, self.0.max_retries, self.0.retry_timeout
            )?;
        }
        write!(f, " - {}", self.0.inner)
    }
}

impl std::error::Error for RetryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0.inner)
    }
}

/// Context of the retry loop
///
/// Most use-cases should use [`RetryExt`] and [`RetryableRequestBuilder`], however,
/// [`RetryContext`] allows preserving retry state across multiple [`RetryableRequest`]
pub(crate) struct RetryContext {
    backoff: Backoff,
    retries: usize,
    max_retries: usize,
    retry_timeout: Duration,
    start: Instant,
}

impl RetryContext {
    pub(crate) fn new(config: &RetryConfig) -> Self {
        Self {
            max_retries: config.max_retries,
            retry_timeout: config.retry_timeout,
            backoff: Backoff::new(&config.backoff),
            retries: 0,
            start: Instant::now(),
        }
    }

    pub(crate) fn exhausted(&self) -> bool {
        self.retries >= self.max_retries || self.start.elapsed() > self.retry_timeout
    }

    pub(crate) fn backoff(&mut self) -> Duration {
        self.retries += 1;
        self.backoff.next()
    }
}

/// The reason a request failed
#[derive(Debug, thiserror::Error)]
pub(crate) enum RequestError {
    #[error(
        "Received redirect without LOCATION, this normally indicates an incorrectly configured region"
    )]
    BareRedirect,

    #[error("Server returned non-2xx status code: {status}: {}", body.as_deref().unwrap_or(""))]
    Status {
        status: StatusCode,
        body: Option<String>,
    },

    #[error("Server returned error response: {body}")]
    Response { status: StatusCode, body: String },

    // We need to use `{0}` here rather than `error(transparent)` to ensure that
    // `Error::source` returns `HttpError` rather than the underlying
    // `reqwest::Error` which would happen with `error(transparent)`.
    #[error("{0}")]
    Http(#[from] HttpError),
}

impl RetryError {
    /// Returns the underlying [`RequestError`]
    pub(crate) fn inner(&self) -> &RequestError {
        &self.0.inner
    }

    /// Returns the HTTP status associated with the terminal response, if any.
    pub fn status(&self) -> Option<StatusCode> {
        match self.inner() {
            RequestError::Status { status, .. } | RequestError::Response { status, .. } => {
                Some(*status)
            }
            RequestError::BareRedirect | RequestError::Http(_) => None,
        }
    }

    /// Returns the terminal response body captured by the retry loop, if any.
    ///
    /// The body is provider-specific and callers are responsible for parsing
    /// it according to the object store they configured.
    pub fn body(&self) -> Option<&str> {
        match self.inner() {
            RequestError::Status { body, .. } => body.as_deref(),
            RequestError::Response { body, .. } => Some(body),
            RequestError::BareRedirect | RequestError::Http(_) => None,
        }
    }

    pub(crate) fn error(self, store: &'static str, path: String) -> crate::Error {
        match self.status() {
            Some(StatusCode::NOT_FOUND) => crate::Error::NotFound {
                path,
                source: Box::new(self),
            },
            Some(StatusCode::NOT_MODIFIED) => crate::Error::NotModified {
                path,
                source: Box::new(self),
            },
            Some(StatusCode::PRECONDITION_FAILED) => crate::Error::Precondition {
                path,
                source: Box::new(self),
            },
            Some(StatusCode::CONFLICT) => crate::Error::AlreadyExists {
                path,
                source: Box::new(self),
            },
            Some(StatusCode::FORBIDDEN) => crate::Error::PermissionDenied {
                path,
                source: Box::new(self),
            },
            Some(StatusCode::UNAUTHORIZED) => crate::Error::Unauthenticated {
                path,
                source: Box::new(self),
            },
            _ => crate::Error::Generic {
                store,
                source: Box::new(self),
            },
        }
    }
}

impl From<RetryError> for std::io::Error {
    fn from(err: RetryError) -> Self {
        use std::io::ErrorKind;
        let kind = match err.status() {
            Some(StatusCode::NOT_FOUND) => ErrorKind::NotFound,
            Some(StatusCode::BAD_REQUEST) => ErrorKind::InvalidInput,
            Some(StatusCode::UNAUTHORIZED) | Some(StatusCode::FORBIDDEN) => {
                ErrorKind::PermissionDenied
            }
            _ => match err.inner() {
                RequestError::Http(h) => match h.kind() {
                    HttpErrorKind::InvalidRequest => ErrorKind::InvalidInput,
                    HttpErrorKind::Timeout => ErrorKind::TimedOut,
                    HttpErrorKind::Connect => ErrorKind::NotConnected,
                    _ => ErrorKind::Other,
                },
                _ => ErrorKind::Other,
            },
        };
        Self::new(kind, err)
    }
}

pub(crate) type Result<T, E = RetryError> = std::result::Result<T, E>;

/// The configuration for how to respond to request errors
///
/// The following categories of error will be retried:
///
/// * 5xx server errors
/// * Connection errors
/// * Dropped connections
/// * Timeouts for [safe] / read-only requests
///
/// Requests will be retried up to some limit, using exponential
/// backoff with jitter. See [`BackoffConfig`] for more information
///
/// [safe]: https://datatracker.ietf.org/doc/html/rfc7231#section-4.2.1
#[derive(Debug, Clone)]
pub struct RetryConfig {
    /// The backoff configuration
    pub backoff: BackoffConfig,

    /// The maximum number of times to retry a request
    ///
    /// Set to 0 to disable retries
    pub max_retries: usize,

    /// The maximum length of time from the initial request
    /// after which no further retries will be attempted
    ///
    /// This not only bounds the length of time before a server
    /// error will be surfaced to the application, but also bounds
    /// the length of time a request's credentials must remain valid.
    ///
    /// As requests are retried without renewing credentials or
    /// regenerating request payloads, this number should be kept
    /// below 5 minutes to avoid errors due to expired credentials
    /// and/or request payloads
    pub retry_timeout: Duration,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            backoff: Default::default(),
            max_retries: 10,
            retry_timeout: Duration::from_secs(3 * 60),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResponseBodyError {
    None,
    Retryable,
    Fatal,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct XmlError {
    code: Option<String>,
}

/// Classifies the body of an HTTP 200 response from S3, which may contain an
/// error rather than a result.
///
/// Only a document whose root element is `<Error>` is treated as an error.
/// An `<Error>` nested in a result, such as the per-key errors in a
/// `<DeleteResult>`, is left for the caller to handle.
///
/// AWS documents this behavior for the following operations:
///
/// * [CopyObject]: "A `200 OK` response can contain either a success or an
///   error", for example when throttled during a cross-region copy
/// * [CompleteMultipartUpload]: "A request could fail after the initial
///   `200 OK` response has been sent".
/// * [DeleteObjects]: "This example shows how Amazon S3 responds to a request
///   that includes a malformed XML document", where the sample response is
///   `200 OK` with an `<Error>` body
///
/// The documentation does not explicitly list which error codes are returned this way.
///
/// [CopyObject]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
/// [CompleteMultipartUpload]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html
/// [DeleteObjects]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
fn parse_xml_error_body(response_body: &str) -> ResponseBodyError {
    use quick_xml::Reader;
    use quick_xml::de::DeError;
    use quick_xml::errors::{Error as XmlErrorKind, IllFormedError};
    use quick_xml::events::Event;

    let mut reader = Reader::from_str(response_body);
    reader.config_mut().trim_text(true);
    let is_error_root = loop {
        match reader.read_event() {
            Ok(Event::Start(e) | Event::Empty(e)) => break e.local_name().as_ref() == "Error",
            Ok(Event::Decl(_) | Event::Comment(_) | Event::PI(_)) => {}
            _ => break false,
        }
    };
    if !is_error_root {
        return ResponseBodyError::None;
    }

    match quick_xml::de::from_str::<XmlError>(response_body) {
        Ok(err) => match err.code.as_deref().map(str::trim) {
            Some("InternalError" | "SlowDown" | "ServiceUnavailable" | "RequestTimeout") => {
                ResponseBodyError::Retryable
            }
            _ => ResponseBodyError::Fatal,
        },
        Err(DeError::InvalidXml(
            XmlErrorKind::IllFormed(
                IllFormedError::MissingEndTag(_) | IllFormedError::UnclosedReference,
            )
            | XmlErrorKind::Syntax(_),
        )) => ResponseBodyError::Retryable,
        Err(_) => ResponseBodyError::Fatal,
    }
}

/// Combines a [`RetryableRequest`] with a [`RetryContext`]
pub(crate) struct RetryableRequestBuilder {
    request: RetryableRequest,
    context: RetryContext,
}

impl RetryableRequestBuilder {
    /// Set whether this request is idempotent
    ///
    /// An idempotent request will be retried on timeout even if the request
    /// method is not [safe](https://datatracker.ietf.org/doc/html/rfc7231#section-4.2.1)
    pub(crate) fn idempotent(mut self, idempotent: bool) -> Self {
        self.request.idempotent = Some(idempotent);
        self
    }

    /// Set whether this request should be retried on a 409 Conflict response.
    #[cfg(feature = "aws-core")]
    pub(crate) fn retry_on_conflict(mut self, retry_on_conflict: bool) -> Self {
        self.request.retry_on_conflict = retry_on_conflict;
        self
    }

    /// Set whether this request contains sensitive data
    ///
    /// This will avoid printing out the URL in error messages
    #[allow(unused)]
    pub(crate) fn sensitive(mut self, sensitive: bool) -> Self {
        self.request.sensitive = sensitive;
        self
    }

    /// Provide a [`PutPayload`]
    pub(crate) fn payload(mut self, payload: Option<PutPayload>) -> Self {
        self.request.payload = payload;
        self
    }

    #[allow(unused)]
    pub(crate) fn retry_error_body(mut self, retry_error_body: bool) -> Self {
        self.request.retry_error_body = retry_error_body;
        self
    }

    /// Buffer the full 2xx response body inside the retry loop so interrupted
    /// or timed-out body transfers are retried for idempotent requests.
    ///
    /// Intended for small buffered metadata responses such as listing XML/JSON,
    /// not large streaming object reads.
    #[allow(unused)]
    pub(crate) fn buffer_body(mut self, buffer_body: bool) -> Self {
        self.request.buffer_body = buffer_body;
        self
    }

    pub(crate) async fn send(mut self) -> Result<HttpResponse> {
        self.request.send(&mut self.context).await
    }
}

/// A retryable request
pub(crate) struct RetryableRequest {
    client: HttpClient,
    http: Result<HttpRequest, RequestBuilderError>,

    sensitive: bool,
    idempotent: Option<bool>,
    retry_on_conflict: bool,
    payload: Option<PutPayload>,

    retry_error_body: bool,
    buffer_body: bool,
}

impl RetryableRequest {
    #[allow(unused)]
    pub(crate) fn sensitive(self, sensitive: bool) -> Self {
        Self { sensitive, ..self }
    }

    fn err(&self, error: RequestError, ctx: &RetryContext) -> RetryError {
        let request = self.http.as_ref().ok();
        RetryError(Box::new(RetryErrorImpl {
            uri: request.filter(|_| !self.sensitive).map(|r| r.uri().clone()),
            method: request.map(|r| r.method().clone()),
            retries: ctx.retries,
            max_retries: ctx.max_retries,
            elapsed: ctx.start.elapsed(),
            retry_timeout: ctx.retry_timeout,
            inner: error,
        }))
    }

    fn should_retry_body_error(&self, http: &HttpRequest, e: &HttpError) -> bool {
        let is_idempotent = self.idempotent.unwrap_or_else(|| http.method().is_safe());
        is_idempotent
            && matches!(
                e.kind(),
                HttpErrorKind::Timeout | HttpErrorKind::Interrupted
            )
    }

    pub(crate) async fn send(self, ctx: &mut RetryContext) -> Result<HttpResponse> {
        let http = match self.http {
            Ok(ref http) => http,
            Err(error) => {
                return Err(RetryError(Box::new(RetryErrorImpl {
                    method: None,
                    uri: None,
                    retries: ctx.retries,
                    max_retries: ctx.max_retries,
                    elapsed: ctx.start.elapsed(),
                    retry_timeout: ctx.retry_timeout,
                    inner: RequestError::Http(error.into()),
                })));
            }
        };
        loop {
            let mut request = http.clone();

            if let Some(payload) = &self.payload {
                *request.body_mut() = payload.clone().into();
            }

            match self.client.execute(request).await {
                Ok(r) => {
                    let status = r.status();
                    if status.is_success() {
                        // For certain S3 requests, an HTTP 200 response may
                        // contain an XML `<Error>` body. Retry transient error codes as if they
                        // were 5xx responses, and fail immediately on non-retryable error codes.
                        //
                        // More info here:
                        // - https://repost.aws/knowledge-center/s3-resolve-200-internalerror
                        // - https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
                        // - https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html
                        // - https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
                        if !self.retry_error_body && !self.buffer_body {
                            return Ok(r);
                        }

                        let (parts, body) = r.into_parts();
                        if !self.retry_error_body {
                            match body.bytes().await {
                                Ok(bytes) => {
                                    return Ok(HttpResponse::from_parts(parts, bytes.into()));
                                }
                                Err(e) => {
                                    if ctx.exhausted() || !self.should_retry_body_error(http, &e) {
                                        return Err(self.err(RequestError::Http(e), ctx));
                                    }
                                    let sleep = ctx.backoff();
                                    info!(
                                        "Encountered response body error of kind {:?}, backing off for {} seconds, retry {} of {}: {}",
                                        e.kind(),
                                        sleep.as_secs_f32(),
                                        ctx.retries,
                                        ctx.max_retries,
                                        e,
                                    );
                                    tokio::time::sleep(sleep).await;
                                    continue;
                                }
                            }
                        }

                        let body = match body.text().await {
                            Ok(body) => body,
                            Err(e) => {
                                if ctx.exhausted() || !self.should_retry_body_error(http, &e) {
                                    return Err(self.err(RequestError::Http(e), ctx));
                                }
                                let sleep = ctx.backoff();
                                info!(
                                    "Encountered response body error of kind {:?}, backing off for {} seconds, retry {} of {}: {}",
                                    e.kind(),
                                    sleep.as_secs_f32(),
                                    ctx.retries,
                                    ctx.max_retries,
                                    e,
                                );
                                tokio::time::sleep(sleep).await;
                                continue;
                            }
                        };

                        match parse_xml_error_body(&body) {
                            ResponseBodyError::None => {
                                return Ok(HttpResponse::from_parts(parts, body.into()));
                            }
                            ResponseBodyError::Retryable if !ctx.exhausted() => {
                                let sleep = ctx.backoff();
                                info!(
                                    "Encountered a response status of {} but body contains Error, backing off for {} seconds, retry {} of {}",
                                    status,
                                    sleep.as_secs_f32(),
                                    ctx.retries,
                                    ctx.max_retries,
                                );
                                tokio::time::sleep(sleep).await;
                            }
                            ResponseBodyError::Retryable | ResponseBodyError::Fatal => {
                                return Err(self.err(RequestError::Response { body, status }, ctx));
                            }
                        }
                    } else if status == StatusCode::NOT_MODIFIED {
                        return Err(self.err(RequestError::Status { status, body: None }, ctx));
                    } else if status.is_redirection() {
                        let is_bare_redirect = !r.headers().contains_key(LOCATION);
                        return match is_bare_redirect {
                            true => Err(self.err(RequestError::BareRedirect, ctx)),
                            false => Err(self.err(
                                RequestError::Status {
                                    body: None,
                                    status: r.status(),
                                },
                                ctx,
                            )),
                        };
                    } else {
                        let status = r.status();
                        if ctx.exhausted()
                            || !((status.is_server_error()
                                && status != StatusCode::NOT_IMPLEMENTED)
                                || status == StatusCode::TOO_MANY_REQUESTS
                                || status == StatusCode::REQUEST_TIMEOUT
                                || (self.retry_on_conflict && status == StatusCode::CONFLICT))
                        {
                            let source = match r.into_body().text().await {
                                Ok(body) => RequestError::Status {
                                    status,
                                    body: Some(body),
                                },
                                Err(e) => RequestError::Http(e),
                            };
                            return Err(self.err(source, ctx));
                        };

                        let sleep = ctx.backoff();
                        info!(
                            "Encountered server error with status {}, backing off for {} seconds, retry {} of {}",
                            status,
                            sleep.as_secs_f32(),
                            ctx.retries,
                            ctx.max_retries,
                        );
                        tokio::time::sleep(sleep).await;
                    }
                }
                Err(e) => {
                    let is_idempotent = self.idempotent.unwrap_or_else(|| http.method().is_safe());

                    let do_retry = match e.kind() {
                        HttpErrorKind::Connect | HttpErrorKind::Request => true, // Request not sent, can retry
                        HttpErrorKind::Timeout | HttpErrorKind::Interrupted => is_idempotent,
                        HttpErrorKind::InvalidRequest
                        | HttpErrorKind::Unknown
                        | HttpErrorKind::Decode => false,
                    };

                    if ctx.exhausted() || !do_retry {
                        return Err(self.err(RequestError::Http(e), ctx));
                    }
                    let sleep = ctx.backoff();
                    info!(
                        "Encountered transport error of kind {:?}, backing off for {} seconds, retry {} of {}: {}",
                        e.kind(),
                        sleep.as_secs_f32(),
                        ctx.retries,
                        ctx.max_retries,
                        e,
                    );
                    tokio::time::sleep(sleep).await;
                }
            }
        }
    }
}

pub(crate) trait RetryExt {
    /// Return a [`RetryableRequestBuilder`]
    fn retryable(self, config: &RetryConfig) -> RetryableRequestBuilder;

    /// Return a [`RetryableRequest`]
    fn retryable_request(self) -> RetryableRequest;

    /// Dispatch a request with the given retry configuration
    ///
    /// # Panic
    ///
    /// This will panic if the request body is a stream
    fn send_retry(self, config: &RetryConfig) -> BoxFuture<'static, Result<HttpResponse>>;
}

impl RetryExt for HttpRequestBuilder {
    fn retryable(self, config: &RetryConfig) -> RetryableRequestBuilder {
        RetryableRequestBuilder {
            request: self.retryable_request(),
            context: RetryContext::new(config),
        }
    }

    fn retryable_request(self) -> RetryableRequest {
        let (client, request) = self.into_parts();

        RetryableRequest {
            client,
            http: request,
            idempotent: None,
            payload: None,
            sensitive: false,
            retry_on_conflict: false,
            retry_error_body: false,
            buffer_body: false,
        }
    }

    fn send_retry(self, config: &RetryConfig) -> BoxFuture<'static, Result<HttpResponse>> {
        let request = self.retryable(config);
        Box::pin(async move { request.send().await })
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[cfg(test)]
mod tests {
    use crate::RetryConfig;
    use crate::client::mock_server::MockServer;
    use crate::client::retry::{
        RequestError, ResponseBodyError, RetryContext, RetryExt, parse_xml_error_body,
    };
    use crate::client::{
        HttpClient, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
    };
    use async_trait::async_trait;
    use http::Method;
    use http::StatusCode;
    use hyper::Response;
    use hyper::header::LOCATION;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    #[cfg(feature = "reqwest")]
    use reqwest::Client;
    use std::convert::Infallible;
    use std::error::Error;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    #[tokio::test]
    async fn test_invalid_request_no_retry() {
        #[derive(Debug)]
        struct InvalidRequestService(Arc<AtomicUsize>);

        #[async_trait]
        impl HttpService for InvalidRequestService {
            async fn call(&self, _: HttpRequest) -> Result<HttpResponse, HttpError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Err(HttpError::new(
                    HttpErrorKind::InvalidRequest,
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "invalid request"),
                ))
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let client = HttpClient::new(InvalidRequestService(Arc::clone(&calls)));
        let config = RetryConfig {
            max_retries: 2,
            ..Default::default()
        };
        let error = client
            .request(Method::GET, "https://example.invalid/object")
            .send_retry(&config)
            .await
            .unwrap_err();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(matches!(
            error.inner(),
            RequestError::Http(error) if error.kind() == HttpErrorKind::InvalidRequest
        ));
    }

    #[tokio::test]
    async fn test_not_implemented_no_retry() {
        #[derive(Debug)]
        struct NotImplementedService(Arc<AtomicUsize>);

        #[async_trait]
        impl HttpService for NotImplementedService {
            async fn call(&self, _: HttpRequest) -> Result<HttpResponse, HttpError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(Response::builder()
                    .status(StatusCode::NOT_IMPLEMENTED)
                    .body("unsupported".to_string().into())
                    .unwrap())
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let client = HttpClient::new(NotImplementedService(Arc::clone(&calls)));
        let config = RetryConfig {
            max_retries: 2,
            ..Default::default()
        };
        let error = client
            .request(Method::GET, "https://example.invalid/object")
            .send_retry(&config)
            .await
            .unwrap_err();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(matches!(
            error.inner(),
            RequestError::Status { status, .. } if *status == StatusCode::NOT_IMPLEMENTED
        ));
    }

    #[test]
    fn test_parse_xml_error_body() {
        use ResponseBodyError::{Fatal, None, Retryable};

        let cases = [
            ("<Error><Code>InternalError</Code></Error>", Retryable),
            ("<Error><Code>SlowDown</Code></Error>", Retryable),
            ("<Error><Code>ServiceUnavailable</Code></Error>", Retryable),
            ("<Error><Code> RequestTimeout </Code></Error>", Retryable),
            (
                " \n\t <?xml version=\"1.0\"?><Error xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Code>InternalError</Code></Error>",
                Retryable,
            ),
            (
                "<s3:Error><s3:Code>InternalError</s3:Code></s3:Error>",
                Retryable,
            ),
            ("<Error><Code>InternalError", Retryable),
            ("<Error><Code>InternalError</Cod", Retryable),
            ("<Error><Code>Slow&amp", Retryable),
            ("<Error><Code>AccessDenied</Code></Error>", Fatal),
            ("<Error><Message>missing code</Message></Error>", Fatal),
            ("<Error/>", Fatal),
            ("<Error><Code>Slow&bogus;Down</Code></Error>", Fatal),
            (
                "<CopyObjectResult><ETag>\"abc\"</ETag></CopyObjectResult>",
                None,
            ),
            (
                "<CompleteMultipartUploadResult><Key>logs/InternalError.parquet</Key></CompleteMultipartUploadResult>",
                None,
            ),
            (
                "<DeleteResult><Error><Code>InternalError</Code></Error></DeleteResult>",
                None,
            ),
            ("garbage<Error><Code>InternalError</Code></Error>", None),
            ("", None),
        ];

        for (body, expected) in cases {
            assert_eq!(parse_xml_error_body(body), expected, "{body}");
        }
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn test_retry() {
        let mock = MockServer::new().await;

        let retry = RetryConfig {
            backoff: Default::default(),
            max_retries: 2,
            retry_timeout: Duration::from_secs(1000),
        };

        let client = HttpClient::new(
            Client::builder()
                .timeout(Duration::from_millis(100))
                .build()
                .unwrap(),
        );

        let do_request = || client.request(Method::GET, mock.url()).send_retry(&retry);

        // Simple request should work
        let r = do_request().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);

        // Returns client errors immediately with a status message
        mock.push(
            Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body("cupcakes".to_string())
                .unwrap(),
        );

        let e = do_request().await.unwrap_err();
        assert_eq!(e.status().unwrap(), StatusCode::BAD_REQUEST);
        assert_eq!(e.body(), Some("cupcakes"));
        assert_eq!(
            e.inner().to_string(),
            "Server returned non-2xx status code: 400 Bad Request: cupcakes"
        );

        // Handles client errors with no payload
        mock.push(
            Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body("NAUGHTY NAUGHTY".to_string())
                .unwrap(),
        );

        let e = do_request().await.unwrap_err();
        assert_eq!(e.status().unwrap(), StatusCode::BAD_REQUEST);
        assert_eq!(e.body(), Some("NAUGHTY NAUGHTY"));
        assert_eq!(
            e.inner().to_string(),
            "Server returned non-2xx status code: 400 Bad Request: NAUGHTY NAUGHTY"
        );

        // Should retry server error request
        mock.push(
            Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(String::new())
                .unwrap(),
        );

        let r = do_request().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);

        // Should retry 429 Too Many Requests
        mock.push(
            Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .body(String::new())
                .unwrap(),
        );

        let r = do_request().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);

        // Should retry 408 Request Timeout
        mock.push(
            Response::builder()
                .status(StatusCode::REQUEST_TIMEOUT)
                .body(String::new())
                .unwrap(),
        );

        let r = do_request().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);

        // Accepts 204 status code
        mock.push(
            Response::builder()
                .status(StatusCode::NO_CONTENT)
                .body(String::new())
                .unwrap(),
        );

        let r = do_request().await.unwrap();
        assert_eq!(r.status(), StatusCode::NO_CONTENT);

        // Follows 402 redirects
        mock.push(
            Response::builder()
                .status(StatusCode::FOUND)
                .header(LOCATION, "/foo")
                .body(String::new())
                .unwrap(),
        );

        let r = do_request().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);

        // Follows 401 redirects
        mock.push(
            Response::builder()
                .status(StatusCode::FOUND)
                .header(LOCATION, "/bar")
                .body(String::new())
                .unwrap(),
        );

        let r = do_request().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);

        // Handles redirect loop
        for _ in 0..11 {
            mock.push(
                Response::builder()
                    .status(StatusCode::FOUND)
                    .header(LOCATION, "/bar")
                    .body(String::new())
                    .unwrap(),
            );
        }

        let e = do_request().await.unwrap_err().to_string();
        assert!(e.contains("error following redirect"), "{}", e);

        // Handles redirect missing location
        mock.push(
            Response::builder()
                .status(StatusCode::FOUND)
                .body(String::new())
                .unwrap(),
        );

        let e = do_request().await.unwrap_err();
        assert!(matches!(e.inner(), RequestError::BareRedirect));
        assert_eq!(
            e.inner().to_string(),
            "Received redirect without LOCATION, this normally indicates an incorrectly configured region"
        );

        // Gives up after the retrying the specified number of times
        for _ in 0..=retry.max_retries {
            mock.push(
                Response::builder()
                    .status(StatusCode::BAD_GATEWAY)
                    .body("ignored".to_string())
                    .unwrap(),
            );
        }

        let e = do_request().await.unwrap_err();
        assert!(
            e.to_string().contains(" after 2 retries, max_retries: 2, retry_timeout: 1000s  - Server returned non-2xx status code: 502 Bad Gateway: ignored"),
            "{e}"
        );
        // verify e.source() is available as well for users who need programmatic access
        assert_eq!(
            e.source().unwrap().to_string(),
            "Server returned non-2xx status code: 502 Bad Gateway: ignored",
        );
        // verify body is accessible
        assert_eq!(e.body(), Some("ignored"));

        // Panic results in an incomplete message error in the client
        mock.push_fn::<_, String>(|_| panic!());
        let r = do_request().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);

        // Gives up after retrying multiple panics
        for _ in 0..=retry.max_retries {
            mock.push_fn::<_, String>(|_| panic!());
        }
        let e = do_request().await.unwrap_err();
        assert!(
            e.to_string().contains("after 2 retries, max_retries: 2, retry_timeout: 1000s  - HTTP error: error sending request"),
            "{e}"
        );
        // verify e.source() is available as well for users who need programmatic access
        assert_eq!(
            e.source().unwrap().to_string(),
            "HTTP error: error sending request",
        );
        // the HttpError type needs to be directly accessible in the source chain
        let mut err: &dyn Error = &e;
        let mut found = false;
        while let Some(source) = err.source() {
            err = source;
            if let Some(http_err) = err.downcast_ref::<HttpError>() {
                assert_eq!(http_err.kind(), HttpErrorKind::Interrupted);
                found = true;
                break;
            }
        }
        assert!(found, "HttpError not found in source chain");

        // Retries on client timeout
        mock.push_async_fn(|_| async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            panic!()
        });
        do_request().await.unwrap();

        // Does not retry PUT request
        mock.push_async_fn(|_| async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            panic!()
        });
        let res = client.request(Method::PUT, mock.url()).send_retry(&retry);
        let e = res.await.unwrap_err().to_string();
        assert!(
            !e.contains("retries") && e.contains("error sending request"),
            "{e}"
        );

        let url = format!("{}/SENSITIVE", mock.url());
        for _ in 0..=retry.max_retries {
            mock.push(
                Response::builder()
                    .status(StatusCode::BAD_GATEWAY)
                    .body("ignored".to_string())
                    .unwrap(),
            );
        }
        let res = client.request(Method::GET, url).send_retry(&retry).await;
        let err = res.unwrap_err().to_string();
        assert!(err.contains("SENSITIVE"), "{err}");

        let url = format!("{}/SENSITIVE", mock.url());
        for _ in 0..=retry.max_retries {
            mock.push(
                Response::builder()
                    .status(StatusCode::BAD_GATEWAY)
                    .body("ignored".to_string())
                    .unwrap(),
            );
        }

        // Sensitive requests should strip URL from error
        let req = client
            .request(Method::GET, &url)
            .retryable(&retry)
            .sensitive(true);
        let err = req.send().await.unwrap_err().to_string();
        assert!(!err.contains("SENSITIVE"), "{err}");

        for _ in 0..=retry.max_retries {
            mock.push_fn::<_, String>(|_| panic!());
        }

        let req = client
            .request(Method::GET, &url)
            .retryable(&retry)
            .sensitive(true);
        let err = req.send().await.unwrap_err().to_string();
        assert!(!err.contains("SENSITIVE"), "{err}");

        // Success response with retryable XML <Error> in body is retried
        mock.push(
            Response::builder()
                .status(StatusCode::OK)
                .body(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>InternalError</Code><Message>We encountered an internal error.</Message></Error>"
                        .to_string(),
                )
                .unwrap(),
        );
        let req = client
            .request(Method::PUT, &url)
            .retryable(&retry)
            .idempotent(true)
            .retry_error_body(true);
        let r = req.send().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        // Response with InternalError should have been retried
        let b = r.into_body().text().await.unwrap();
        assert!(!b.contains("InternalError"));

        // Success response with non-retryable XML <Error> fails immediately without retrying
        mock.push(
            Response::builder()
                .status(StatusCode::OK)
                .body(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"
                        .to_string(),
                )
                .unwrap(),
        );
        let req = client
            .request(Method::PUT, &url)
            .retryable(&retry)
            .idempotent(true)
            .retry_error_body(true);
        let err = req.send().await.unwrap_err();
        assert_eq!(err.0.retries, 0);
        assert!(err.to_string().contains("AccessDenied"), "{err}");

        // Should not retry success response with no error in body
        mock.push(
            Response::builder()
                .status(StatusCode::OK)
                .body("success".to_string())
                .unwrap(),
        );
        let req = client
            .request(Method::PUT, &url)
            .retryable(&retry)
            .idempotent(true)
            .retry_error_body(true);
        let r = req.send().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let b = r.into_body().text().await.unwrap();
        assert!(b.contains("success"));

        // Shutdown
        mock.shutdown().await
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn test_503_error_body_captured() {
        let mock = MockServer::new().await;

        let retry = RetryConfig {
            backoff: Default::default(),
            max_retries: 0,
            retry_timeout: Duration::from_secs(1000),
        };

        let client = HttpClient::new(Client::builder().build().unwrap());

        // Test that 503 SlowDown body is captured for throttling detection
        let slowdown_body = r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>"#;
        mock.push(
            Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .body(slowdown_body.to_string())
                .unwrap(),
        );

        let e = client
            .request(Method::GET, mock.url())
            .send_retry(&retry)
            .await
            .unwrap_err();

        assert_eq!(e.status().unwrap(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(e.body(), Some(slowdown_body));
        assert!(e.body().unwrap().contains("SlowDown"));

        mock.shutdown().await
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    #[expect(
        deprecated,
        reason = "SO_LINGER w/ zero timeout doesn't block, see https://github.com/tokio-rs/tokio/issues/7751#issuecomment-3709831265"
    )]
    async fn test_connection_reset_is_retried() {
        let retry = RetryConfig {
            backoff: Default::default(),
            max_retries: 2,
            retry_timeout: Duration::from_secs(1),
        };
        assert!(retry.max_retries > 0);

        // Setup server which resets a connection and then quits
        let listener = TcpListener::bind("::1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            // Reset the connection on the first n-1 attempts
            for _ in 0..retry.max_retries {
                let (stream, _) = listener.accept().await.unwrap();
                stream.set_linger(Some(Duration::from_secs(0))).unwrap();
            }
            // Succeed on the last attempt
            let (stream, _) = listener.accept().await.unwrap();
            http1::Builder::new()
                // we want the connection to end after responding
                .keep_alive(false)
                .serve_connection(
                    TokioIo::new(stream),
                    service_fn(move |_req| async {
                        Ok::<_, Infallible>(HttpResponse::new("Success!".to_string().into()))
                    }),
                )
                .await
                .unwrap();
        });

        // Perform the request
        let client = HttpClient::new(reqwest::Client::new());
        let ctx = &mut RetryContext::new(&retry);
        let res = client
            .get(url)
            .retryable_request()
            .send(ctx)
            .await
            .expect("request should eventually succeed");
        assert_eq!(res.status(), StatusCode::OK);
        assert!(ctx.exhausted());

        // Wait for server to shutdown
        let _ = timeout(Duration::from_secs(1), handle)
            .await
            .expect("shutdown shouldn't hang");
    }

    #[tokio::test]
    async fn test_buffer_body_and_retry_error_body_retry_rules() {
        use crate::client::HttpResponseBody;
        use bytes::Bytes;
        use futures_util::stream;
        use http_body_util::StreamBody;
        use hyper::body::Frame;
        use std::collections::VecDeque;
        use std::sync::Mutex;

        #[derive(Debug)]
        struct BodyFailService {
            outcomes: Mutex<VecDeque<Result<&'static str, HttpErrorKind>>>,
        }

        #[async_trait]
        impl HttpService for BodyFailService {
            async fn call(&self, _req: HttpRequest) -> Result<HttpResponse, HttpError> {
                let next = self.outcomes.lock().unwrap().pop_front().unwrap();
                match next {
                    Ok(text) => Ok(HttpResponse::new(text.to_string().into())),
                    Err(kind) => {
                        let s = stream::iter(vec![
                            Ok(Frame::data(Bytes::from_static(b"<partial>"))),
                            Err(HttpError::new(
                                kind,
                                std::io::Error::new(
                                    std::io::ErrorKind::UnexpectedEof,
                                    "truncated body",
                                ),
                            )),
                        ]);
                        Ok(HttpResponse::new(HttpResponseBody::new(StreamBody::new(s))))
                    }
                }
            }
        }

        let retry = RetryConfig {
            backoff: crate::BackoffConfig {
                init_backoff: Duration::from_millis(1),
                max_backoff: Duration::from_millis(5),
                base: 2.0,
            },
            max_retries: 2,
            retry_timeout: Duration::from_secs(5),
        };

        // 1. Idempotent GET with buffer_body retries Interrupted and Timeout, then succeeds.
        let svc = BodyFailService {
            outcomes: Mutex::new(VecDeque::from([
                Err(HttpErrorKind::Interrupted),
                Err(HttpErrorKind::Timeout),
                Ok("<complete/>"),
            ])),
        };
        let client = HttpClient::new(svc);
        let resp = client
            .get("http://example.invalid/list")
            .retryable(&retry)
            .buffer_body(true)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.into_body().text().await.unwrap(), "<complete/>");

        // 2. Decode errors on response body must NOT be retried.
        let svc = BodyFailService {
            outcomes: Mutex::new(VecDeque::from([
                Err(HttpErrorKind::Decode),
                Ok("<should-not-run/>"),
            ])),
        };
        let client = HttpClient::new(svc);
        let err = client
            .get("http://example.invalid/list")
            .retryable(&retry)
            .buffer_body(true)
            .send()
            .await
            .unwrap_err();
        assert_eq!(err.0.retries, 0);

        // 3. Non-idempotent POST with buffer_body must NOT retry Interrupted body.
        let svc = BodyFailService {
            outcomes: Mutex::new(VecDeque::from([
                Err(HttpErrorKind::Interrupted),
                Ok("<should-not-run/>"),
            ])),
        };
        let client = HttpClient::new(svc);
        let err = client
            .request(Method::POST, "http://example.invalid/mutate")
            .retryable(&retry)
            .buffer_body(true)
            .send()
            .await
            .unwrap_err();
        assert_eq!(err.0.retries, 0);

        // 4. Idempotent retry_error_body retries Interrupted body read and succeeds.
        let svc = BodyFailService {
            outcomes: Mutex::new(VecDeque::from([
                Err(HttpErrorKind::Interrupted),
                Ok("<CopyObjectResult/>"),
            ])),
        };
        let client = HttpClient::new(svc);
        let resp = client
            .request(Method::PUT, "http://example.invalid/copy")
            .retryable(&retry)
            .idempotent(true)
            .retry_error_body(true)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.into_body().text().await.unwrap(),
            "<CopyObjectResult/>"
        );

        // 5. Non-idempotent retry_error_body must NOT retry Interrupted body read.
        let svc = BodyFailService {
            outcomes: Mutex::new(VecDeque::from([
                Err(HttpErrorKind::Interrupted),
                Ok("<should-not-run/>"),
            ])),
        };
        let client = HttpClient::new(svc);
        let err = client
            .request(Method::PUT, "http://example.invalid/copy")
            .retryable(&retry)
            .idempotent(false)
            .retry_error_body(true)
            .send()
            .await
            .unwrap_err();
        assert_eq!(err.0.retries, 0);
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn test_buffer_body_retries_truncated_http_response() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let retry = RetryConfig {
            backoff: crate::BackoffConfig {
                init_backoff: Duration::from_millis(5),
                max_backoff: Duration::from_millis(20),
                base: 2.0,
            },
            max_retries: 2,
            retry_timeout: Duration::from_secs(5),
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/list", listener.local_addr().unwrap());

        let handle = tokio::spawn(async move {
            // Attempt 1: send 200 OK headers claiming 200 bytes, send partial body, then EOF.
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut req_buf = [0u8; 1024];
            let _ = stream.read(&mut req_buf).await;
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 200\r\nConnection: close\r\n\r\n<Blobs><Blob>",
                )
                .await
                .unwrap();
            drop(stream);

            // Attempt 2: send complete 200 OK body.
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = stream.read(&mut req_buf).await;
            let body = b"<Blobs><Blob><Name>ok.parquet</Name></Blob></Blobs>";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(resp.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
        });

        let client = HttpClient::new(reqwest::Client::new());
        let resp = client
            .get(&url)
            .retryable(&retry)
            .buffer_body(true)
            .send()
            .await
            .expect("truncated 200 OK body should be retried for idempotent GET");
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.into_body().text().await.unwrap(),
            "<Blobs><Blob><Name>ok.parquet</Name></Blob></Blobs>"
        );

        timeout(Duration::from_secs(2), handle)
            .await
            .expect("server should finish")
            .unwrap();
    }
}
