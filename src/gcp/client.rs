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

use crate::client::batch::{
    InvalidMultipartResponse, parse_multipart_body_fields, parse_multipart_response_boundary,
    serialize_end_marker, serialize_part_request,
};
use crate::client::builder::HttpRequestBuilder;
use crate::client::get::GetClient;
use crate::client::header::{HeaderConfig, get_put_result, get_version};
use crate::client::list::ListClient;
use crate::client::retry::{RetryContext, RetryExt};
use crate::client::s3::{
    CompleteMultipartUpload, CompleteMultipartUploadResult, InitiateMultipartUploadResult,
    ListResponse,
};
use crate::client::{CryptoProvider, GetOptionsExt, HttpClient, HttpError, HttpResponse};
use crate::gcp::credential::CredentialExt;
use crate::gcp::{GcpCredential, GcpCredentialProvider, GcpSigningCredentialProvider, STORE};
use crate::list::{PaginatedListOptions, PaginatedListResult};
use crate::multipart::PartId;
use crate::path::Path;
use crate::util::{STRICT_ENCODE_SET, STRICT_PATH_ENCODE_SET, hex_encode};
use crate::{
    Attribute, Attributes, ClientOptions, CopyMode, GetOptions, ListResult, MultipartId, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, RetryConfig,
};
use async_trait::async_trait;
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::{Buf, Bytes};
use http::header::{
    CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_LANGUAGE, CONTENT_LENGTH,
    CONTENT_TYPE,
};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use percent_encoding::{NON_ALPHANUMERIC, percent_encode, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const VERSION_HEADER: &str = "x-goog-generation";
const DEFAULT_CONTENT_TYPE: &str = "application/octet-stream";
const USER_DEFINED_METADATA_HEADER_PREFIX: &str = "x-goog-meta-";
const STORAGE_CLASS: &str = "x-goog-storage-class";
const STORED_CONTENT_LENGTH_HEADER: &str = "x-goog-stored-content-length";

static VERSION_MATCH: HeaderName = HeaderName::from_static("x-goog-if-generation-match");

/// The maximum number of calls in a single JSON API batch request
///
/// <https://cloud.google.com/storage/docs/batch>
pub(crate) const MAX_BATCH_SIZE: usize = 100;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("Error performing list request {}: {}", path, source)]
    ListRequest {
        source: crate::client::retry::RetryError,
        path: String,
    },

    #[error("Error getting list response body: {}", source)]
    ListResponseBody { source: HttpError },

    #[error("Got invalid list response: {}", source)]
    InvalidListResponse { source: quick_xml::de::DeError },

    #[error("Error performing get request {}: {}", path, source)]
    GetRequest {
        source: crate::client::retry::RetryError,
        path: String,
    },

    #[error("Error performing request {}: {}", path, source)]
    Request {
        source: crate::client::retry::RetryError,
        path: String,
    },

    #[error("Error getting put response body: {}", source)]
    PutResponseBody { source: HttpError },

    #[error("Got invalid put request: {}", source)]
    InvalidPutRequest { source: quick_xml::se::SeError },

    #[error("Got invalid put response: {}", source)]
    InvalidPutResponse { source: quick_xml::de::DeError },

    #[error("Unable to extract metadata from headers: {}", source)]
    Metadata {
        source: crate::client::header::Error,
    },

    #[error("Version required for conditional update")]
    MissingVersion,

    #[error("Error performing complete multipart request: {}", source)]
    CompleteMultipartRequest {
        source: crate::client::retry::RetryError,
    },

    #[error("Error getting complete multipart response body: {}", source)]
    CompleteMultipartResponseBody { source: HttpError },

    #[error("Got invalid multipart response: {}", source)]
    InvalidMultipartResponse { source: quick_xml::de::DeError },

    #[error("Error signing blob: {}", source)]
    SignBlobRequest {
        source: crate::client::retry::RetryError,
    },

    #[error("Got invalid signing blob response: {}", source)]
    InvalidSignBlobResponse { source: HttpError },

    #[error("Got invalid signing blob signature: {}", source)]
    InvalidSignBlobSignature { source: base64::DecodeError },

    #[error("Error performing bulk delete request: {}", source)]
    BulkDeleteRequest {
        source: crate::client::retry::RetryError,
    },

    #[error("Error receiving bulk delete response body: {}", source)]
    BulkDeleteResponseBody { source: HttpError },

    #[error("Got invalid bulk delete response: {}", reason)]
    InvalidBulkDeleteResponse { reason: String },

    #[error("Bulk delete failed for {}: {} {}", path, status, message)]
    DeleteFailed {
        path: String,
        status: StatusCode,
        message: String,
    },
}

impl From<InvalidMultipartResponse> for Error {
    fn from(err: InvalidMultipartResponse) -> Self {
        Self::InvalidBulkDeleteResponse {
            reason: err.0.to_string(),
        }
    }
}

impl From<Error> for crate::Error {
    fn from(err: Error) -> Self {
        match err {
            Error::GetRequest { source, path }
            | Error::Request { source, path }
            | Error::ListRequest { source, path } => source.error(STORE, path),
            _ => Self::Generic {
                store: STORE,
                source: Box::new(err),
            },
        }
    }
}

#[derive(Debug)]
pub(crate) struct GoogleCloudStorageConfig {
    pub base_url: String,

    pub credentials: GcpCredentialProvider,

    pub signing_credentials: GcpSigningCredentialProvider,

    pub crypto: Option<Arc<dyn CryptoProvider>>,

    pub bucket_name: String,

    pub user_project: Option<String>,

    pub retry_config: RetryConfig,

    pub client_options: ClientOptions,

    pub skip_signature: bool,

    pub disable_bulk_delete: bool,
}

impl GoogleCloudStorageConfig {
    pub(crate) fn path_url(&self, path: &Path) -> String {
        let bucket = utf8_percent_encode(&self.bucket_name, &STRICT_ENCODE_SET);
        let path = utf8_percent_encode(path.as_ref(), &STRICT_PATH_ENCODE_SET);
        format!(
            "{}/{}/{}",
            self.base_url.trim_end_matches('/'),
            bucket,
            path
        )
    }

    pub(crate) async fn get_credential(&self) -> Result<Option<Arc<GcpCredential>>> {
        Ok(match self.skip_signature {
            false => Some(self.credentials.get_credential().await?),
            true => None,
        })
    }
}

/// A builder for a put request allowing customisation of the headers and query string
pub(crate) struct Request<'a> {
    path: &'a Path,
    config: &'a GoogleCloudStorageConfig,
    payload: Option<PutPayload>,
    builder: HttpRequestBuilder,
    idempotent: bool,
}

impl Request<'_> {
    fn header(self, k: &HeaderName, v: &str) -> Self {
        let builder = self.builder.header(k, v);
        Self { builder, ..self }
    }

    fn query<T: Serialize + ?Sized + Sync>(self, query: &T) -> Self {
        let builder = self.builder.query(query);
        Self { builder, ..self }
    }

    fn idempotent(mut self, idempotent: bool) -> Self {
        self.idempotent = idempotent;
        self
    }

    fn with_attributes(self, attributes: Attributes) -> Self {
        let mut builder = self.builder;
        let mut has_content_type = false;
        for (k, v) in &attributes {
            builder = match k {
                Attribute::CacheControl => builder.header(CACHE_CONTROL, v.as_ref()),
                Attribute::ContentDisposition => builder.header(CONTENT_DISPOSITION, v.as_ref()),
                Attribute::ContentEncoding => builder.header(CONTENT_ENCODING, v.as_ref()),
                Attribute::ContentLanguage => builder.header(CONTENT_LANGUAGE, v.as_ref()),
                Attribute::ContentType => {
                    has_content_type = true;
                    builder.header(CONTENT_TYPE, v.as_ref())
                }
                Attribute::StorageClass => builder.header(STORAGE_CLASS, v.as_ref()),
                Attribute::Metadata(k_suffix) => builder.header(
                    &format!("{USER_DEFINED_METADATA_HEADER_PREFIX}{k_suffix}"),
                    v.as_ref(),
                ),
            };
        }

        if !has_content_type {
            let value = self.config.client_options.get_content_type(self.path);
            builder = builder.header(CONTENT_TYPE, value.unwrap_or(DEFAULT_CONTENT_TYPE))
        }
        Self { builder, ..self }
    }

    fn with_payload(self, payload: PutPayload) -> Self {
        let content_length = payload.content_length();
        Self {
            builder: self.builder.header(CONTENT_LENGTH, content_length),
            payload: Some(payload),
            ..self
        }
    }

    fn with_extensions(self, extensions: ::http::Extensions) -> Self {
        let builder = self.builder.extensions(extensions);
        Self { builder, ..self }
    }

    async fn send(self) -> Result<HttpResponse> {
        let credential = self.config.get_credential().await?;
        let resp = self
            .builder
            .with_bearer_auth(credential.as_deref())
            .retryable(&self.config.retry_config)
            .idempotent(self.idempotent)
            .payload(self.payload)
            .send()
            .await
            .map_err(|source| {
                let path = self.path.as_ref().into();
                Error::Request { source, path }
            })?;
        Ok(resp)
    }

    async fn do_put(self) -> Result<PutResult> {
        let response = self.send().await?;
        Ok(
            get_put_result(response, VERSION_HEADER)
                .map_err(|source| Error::Metadata { source })?,
        )
    }
}

/// Error body returned by the JSON API
///
/// <https://cloud.google.com/storage/docs/json_api/v1/status-codes>
#[derive(Debug, Deserialize)]
struct JsonErrorResponse {
    error: JsonError,
}

#[derive(Debug, Deserialize)]
struct JsonError {
    message: String,
}

/// Convert the status of a failed batch subrequest into an [`crate::Error`],
/// mirroring how [`RetryError::error`](crate::client::retry::RetryError::error)
/// classifies a failed single-object request
fn delete_error(path: &Path, status: StatusCode, body: &[u8]) -> crate::Error {
    let message = match serde_json::from_slice::<JsonErrorResponse>(body) {
        Ok(r) => r.error.message,
        Err(_) => String::from_utf8_lossy(body).trim().to_string(),
    };
    let path = path.to_string();
    let source = Box::new(Error::DeleteFailed {
        path: path.clone(),
        status,
        message,
    });
    match status {
        StatusCode::NOT_FOUND => crate::Error::NotFound { path, source },
        StatusCode::PRECONDITION_FAILED => crate::Error::Precondition { path, source },
        StatusCode::FORBIDDEN => crate::Error::PermissionDenied { path, source },
        StatusCode::UNAUTHORIZED => crate::Error::Unauthenticated { path, source },
        _ => crate::Error::Generic {
            store: STORE,
            source,
        },
    }
}

/// Extract the index of the subrequest from the `Content-ID` of a batch response part
///
/// We send `Content-ID: <{batch_id}+{idx}>` and GCS answers with
/// `Content-ID: <response-{batch_id}+{idx}>`
fn parse_response_content_id(value: &HeaderValue) -> Option<usize> {
    let value = value.to_str().ok()?.trim();
    let value = value.strip_prefix('<').unwrap_or(value);
    let value = value.strip_suffix('>').unwrap_or(value);
    let (_, idx) = value.rsplit_once('+')?;
    idx.parse().ok()
}

/// Parse the `multipart/mixed` body of a JSON API batch delete response
///
/// Returns one result per entry of `paths`, in the same order. Parts are
/// matched to paths by `Content-ID`, as GCS does not guarantee that parts are
/// returned in the order they were sent.
fn parse_bulk_delete_response(
    body: Bytes,
    boundary: &str,
    paths: &[Path],
) -> Result<Vec<Result<Path>>> {
    let invalid = |reason: &str| Error::InvalidBulkDeleteResponse {
        reason: reason.to_string(),
    };

    let mut results: Vec<Option<Result<Path>>> = paths.iter().map(|_| None).collect();
    for field in parse_multipart_body_fields(body, boundary.as_bytes()).map_err(Error::from)? {
        let idx = field
            .headers
            .get("content-id")
            .and_then(parse_response_content_id)
            .filter(|idx| *idx < paths.len())
            .ok_or_else(|| invalid("missing or invalid Content-ID in response part"))?;

        let mut headers = [httparse::EMPTY_HEADER; 48];
        let mut response = httparse::Response::new(&mut headers);
        let body_offset = match response.parse(&field.content) {
            Ok(httparse::Status::Complete(offset)) => offset,
            _ => return Err(invalid("unable to parse response part").into()),
        };
        let status = response
            .code
            .and_then(|c| StatusCode::from_u16(c).ok())
            .ok_or_else(|| invalid("missing response part status code"))?;

        let path = &paths[idx];
        results[idx] = Some(match status.is_success() {
            true => Ok(path.clone()),
            false => Err(delete_error(path, status, &field.content[body_offset..])),
        });
    }

    Ok(results
        .into_iter()
        .zip(paths)
        .map(|(result, path)| {
            result.unwrap_or_else(|| {
                Err(Error::InvalidBulkDeleteResponse {
                    reason: format!("missing response part for {path}"),
                }
                .into())
            })
        })
        .collect())
}

/// Sign Blob Request Body
#[derive(Debug, Serialize)]
struct SignBlobBody {
    /// The payload to sign
    payload: String,
}

/// Sign Blob Response
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SignBlobResponse {
    /// The signature for the payload
    signed_blob: String,
}

#[derive(Debug)]
pub(crate) struct GoogleCloudStorageClient {
    config: GoogleCloudStorageConfig,

    client: HttpClient,

    bucket_name_encoded: String,

    // TODO: Hook this up in tests
    max_list_results: Option<String>,
}

impl GoogleCloudStorageClient {
    pub(crate) fn new(config: GoogleCloudStorageConfig, client: HttpClient) -> Result<Self> {
        let bucket_name_encoded =
            percent_encode(config.bucket_name.as_bytes(), NON_ALPHANUMERIC).to_string();

        Ok(Self {
            config,
            client,
            bucket_name_encoded,
            max_list_results: None,
        })
    }

    pub(crate) fn config(&self) -> &GoogleCloudStorageConfig {
        &self.config
    }

    async fn get_credential(&self) -> Result<Option<Arc<GcpCredential>>> {
        self.config.get_credential().await
    }

    /// Create a signature from a string-to-sign using Google Cloud signBlob method.
    /// form like:
    /// ```plaintext
    /// curl -X POST --data-binary @JSON_FILE_NAME \
    /// -H "Authorization: Bearer OAUTH2_TOKEN" \
    /// -H "Content-Type: application/json" \
    /// "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/SERVICE_ACCOUNT_EMAIL:signBlob"
    /// ```
    ///
    /// 'JSON_FILE_NAME' is a file containing the following JSON object:
    /// ```plaintext
    /// {
    ///  "payload": "REQUEST_INFORMATION"
    /// }
    /// ```
    pub(crate) async fn sign_blob(
        &self,
        string_to_sign: &str,
        client_email: &str,
    ) -> Result<String> {
        let credential = self.get_credential().await?;
        let body = SignBlobBody {
            payload: BASE64_STANDARD.encode(string_to_sign),
        };

        let url = format!(
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{client_email}:signBlob"
        );

        let response = self
            .client
            .post(&url)
            .with_bearer_auth(credential.as_deref())
            .json(&body)
            .retryable(&self.config.retry_config)
            .idempotent(true)
            .send()
            .await
            .map_err(|source| Error::SignBlobRequest { source })?
            .into_body()
            .json::<SignBlobResponse>()
            .await
            .map_err(|source| Error::InvalidSignBlobResponse { source })?;

        let signed_blob = BASE64_STANDARD
            .decode(response.signed_blob)
            .map_err(|source| Error::InvalidSignBlobSignature { source })?;

        Ok(hex_encode(&signed_blob))
    }

    // Restrict billing to storage requests, excluding credential and IAM requests.
    fn storage_request(&self, method: Method, url: String) -> HttpRequestBuilder {
        let request = self.client.request(method, url);
        match &self.config.user_project {
            Some(project) => request.header("x-goog-user-project", project.as_str()),
            None => request,
        }
    }

    pub(crate) fn object_url(&self, path: &Path) -> String {
        let encoded = utf8_percent_encode(path.as_ref(), NON_ALPHANUMERIC);
        format!(
            "{}/{}/{}",
            self.config.base_url, self.bucket_name_encoded, encoded
        )
    }

    /// Perform a put request <https://cloud.google.com/storage/docs/xml-api/put-object-upload>
    ///
    /// Returns the new ETag
    pub(crate) fn request<'a>(&'a self, method: Method, path: &'a Path) -> Request<'a> {
        let builder = self.storage_request(method, self.object_url(path));

        Request {
            path,
            builder,
            payload: None,
            config: &self.config,
            idempotent: false,
        }
    }

    pub(crate) async fn put(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let PutOptions {
            mode,
            // not supported by GCP
            tags: _,
            attributes,
            extensions,
        } = opts;

        let builder = self
            .request(Method::PUT, path)
            .with_payload(payload)
            .with_attributes(attributes)
            .with_extensions(extensions);

        let builder = match &mode {
            PutMode::Overwrite => builder.idempotent(true),
            PutMode::Create => builder.header(&VERSION_MATCH, "0"),
            PutMode::Update(v) => {
                let etag = v.version.as_ref().ok_or(Error::MissingVersion)?;
                builder.header(&VERSION_MATCH, etag)
            }
        };

        match (mode, builder.do_put().await) {
            (PutMode::Create, Err(crate::Error::Precondition { path, source })) => {
                Err(crate::Error::AlreadyExists { path, source })
            }
            (_, r) => r,
        }
    }

    /// Perform a put part request <https://cloud.google.com/storage/docs/xml-api/put-object-multipart>
    ///
    /// Returns the new [`PartId`]
    pub(crate) async fn put_part(
        &self,
        path: &Path,
        upload_id: &MultipartId,
        part_idx: usize,
        data: PutPayload,
    ) -> Result<PartId> {
        let query = &[
            ("partNumber", &format!("{}", part_idx + 1)),
            ("uploadId", upload_id),
        ];
        let result = self
            .request(Method::PUT, path)
            .with_payload(data)
            .query(query)
            .idempotent(true)
            .do_put()
            .await?;

        Ok(PartId {
            content_id: result.e_tag.unwrap(),
        })
    }

    /// Initiate a multipart upload <https://cloud.google.com/storage/docs/xml-api/post-object-multipart>
    pub(crate) async fn multipart_initiate(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<MultipartId> {
        let PutMultipartOptions {
            // not supported by GCP
            tags: _,
            attributes,
            extensions,
        } = opts;

        let response = self
            .request(Method::POST, path)
            .with_attributes(attributes)
            .with_extensions(extensions)
            .header(&CONTENT_LENGTH, "0")
            .query(&[("uploads", "")])
            .send()
            .await?;

        let data = response
            .into_body()
            .bytes()
            .await
            .map_err(|source| Error::PutResponseBody { source })?;

        let result: InitiateMultipartUploadResult =
            quick_xml::de::from_reader(data.as_ref().reader())
                .map_err(|source| Error::InvalidPutResponse { source })?;

        Ok(result.upload_id)
    }

    /// Cleanup unused parts <https://cloud.google.com/storage/docs/xml-api/delete-multipart>
    pub(crate) async fn multipart_cleanup(
        &self,
        path: &Path,
        multipart_id: &MultipartId,
    ) -> Result<()> {
        let credential = self.get_credential().await?;
        let url = self.object_url(path);

        self.storage_request(Method::DELETE, url)
            .with_bearer_auth(credential.as_deref())
            .header(CONTENT_TYPE, "application/octet-stream")
            .header(CONTENT_LENGTH, "0")
            .query(&[("uploadId", multipart_id)])
            .send_retry(&self.config.retry_config)
            .await
            .map_err(|source| {
                let path = path.as_ref().into();
                Error::Request { source, path }
            })?;

        Ok(())
    }

    pub(crate) async fn multipart_complete(
        &self,
        path: &Path,
        multipart_id: &MultipartId,
        completed_parts: Vec<PartId>,
    ) -> Result<PutResult> {
        if completed_parts.is_empty() {
            // GCS doesn't allow empty multipart uploads, so fallback to regular upload.
            self.multipart_cleanup(path, multipart_id).await?;
            let result = self
                .put(path, PutPayload::new(), Default::default())
                .await?;
            return Ok(result);
        }

        let upload_id = multipart_id.clone();
        let url = self.object_url(path);

        let upload_info = CompleteMultipartUpload::from(completed_parts);
        let credential = self.get_credential().await?;

        let data = quick_xml::se::to_string(&upload_info)
            .map_err(|source| Error::InvalidPutRequest { source })?
            // We cannot disable the escaping that transforms "/" to "&quote;" :(
            // https://github.com/tafia/quick-xml/issues/362
            // https://github.com/tafia/quick-xml/issues/350
            .replace("&quot;", "\"");

        let response = self
            .storage_request(Method::POST, url)
            .with_bearer_auth(credential.as_deref())
            .query(&[("uploadId", upload_id)])
            .body(data)
            .retryable(&self.config.retry_config)
            .idempotent(true)
            .send()
            .await
            .map_err(|source| Error::CompleteMultipartRequest { source })?;

        let (parts, body) = response.into_parts();

        let version = get_version(&parts.headers, VERSION_HEADER)
            .map_err(|source| Error::Metadata { source })?;

        let data = body
            .bytes()
            .await
            .map_err(|source| Error::CompleteMultipartResponseBody { source })?;

        let response: CompleteMultipartUploadResult = quick_xml::de::from_reader(data.reader())
            .map_err(|source| Error::InvalidMultipartResponse { source })?;

        Ok(PutResult {
            e_tag: Some(response.e_tag),
            version,
            extensions: parts.extensions,
        })
    }

    /// Perform a delete request <https://cloud.google.com/storage/docs/xml-api/delete-object>
    pub(crate) async fn delete_request(&self, path: &Path) -> Result<()> {
        self.request(Method::DELETE, path).send().await?;
        Ok(())
    }

    /// Build the `multipart/mixed` body of a JSON API batch request deleting `paths`
    ///
    /// <https://cloud.google.com/storage/docs/batch>
    fn build_bulk_delete_body(&self, boundary: &str, paths: &[Path]) -> Vec<u8> {
        let mut body = Vec::with_capacity(paths.len() * 256);
        // Headers of the outer request, including authorization, apply to every subrequest
        let headers = HeaderMap::new();
        for (idx, path) in paths.iter().enumerate() {
            // The JSON API addresses objects by their URL-encoded name
            // <https://cloud.google.com/storage/docs/request-endpoints#encoding>
            let object = utf8_percent_encode(path.as_ref(), NON_ALPHANUMERIC);
            let request_path = format!("/storage/v1/b/{}/o/{object}", self.bucket_name_encoded);
            let content_id = HeaderValue::from_str(&format!("<{boundary}+{idx}>")).unwrap();
            serialize_part_request(
                &mut body,
                boundary,
                content_id,
                "DELETE",
                &request_path,
                &headers,
            );
        }
        serialize_end_marker(&mut body, boundary);
        body
    }

    /// Delete up to [`MAX_BATCH_SIZE`] objects with a single JSON API batch request
    /// <https://cloud.google.com/storage/docs/batch>
    ///
    /// Returns one result per path, in the same order as `paths`. A failure to
    /// delete an individual object is returned in the corresponding entry, while
    /// a failure of the batch request as a whole is returned as the outer error.
    pub(crate) async fn bulk_delete_request(&self, paths: Vec<Path>) -> Result<Vec<Result<Path>>> {
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        debug_assert!(paths.len() <= MAX_BATCH_SIZE);

        let credential = self.get_credential().await?;

        // https://www.ietf.org/rfc/rfc2046
        let boundary = format!("batch_{}", hex_encode(&rand::random::<[u8; 16]>()));
        let body = self.build_bulk_delete_body(&boundary, &paths);

        let url = format!("{}/batch/storage/v1", self.config.base_url);
        let mut request = self.storage_request(Method::POST, url);
        // The JSON API applies the outer query parameters to each subrequest.
        if let Some(project) = &self.config.user_project {
            request = request.query(&[("userProject", project)]);
        }
        let response = request
            .header(
                CONTENT_TYPE,
                HeaderValue::from_str(&format!("multipart/mixed; boundary={boundary}")).unwrap(),
            )
            .header(CONTENT_LENGTH, HeaderValue::from(body.len()))
            .body(body)
            .with_bearer_auth(credential.as_deref())
            .retryable(&self.config.retry_config)
            .send()
            .await
            .map_err(|source| Error::BulkDeleteRequest { source })?;

        let boundary = parse_multipart_response_boundary(&response).map_err(Error::from)?;
        let body = response
            .into_body()
            .bytes()
            .await
            .map_err(|source| Error::BulkDeleteResponseBody { source })?;

        parse_bulk_delete_response(body, &boundary, &paths)
    }

    /// Perform a copy request <https://cloud.google.com/storage/docs/xml-api/put-object-copy>
    pub(crate) async fn copy_request(&self, from: &Path, to: &Path, mode: CopyMode) -> Result<()> {
        let credential = self.get_credential().await?;
        let url = self.object_url(to);

        let from = utf8_percent_encode(from.as_ref(), NON_ALPHANUMERIC);
        let source = format!("{}/{}", self.bucket_name_encoded, from);

        let mut builder = self
            .storage_request(Method::PUT, url)
            .header("x-goog-copy-source", source);

        let if_not_exists = match mode {
            CopyMode::Create => true,
            CopyMode::Overwrite => false,
        };

        if if_not_exists {
            builder = builder.header(&VERSION_MATCH, 0);
        }

        builder
            .with_bearer_auth(credential.as_deref())
            // Needed if reqwest is compiled with native-tls instead of rustls-tls
            // See https://github.com/apache/arrow-rs/pull/3921
            .header(CONTENT_LENGTH, 0)
            .retryable(&self.config.retry_config)
            .idempotent(!if_not_exists)
            .send()
            .await
            .map_err(|err| match err.status() {
                Some(StatusCode::PRECONDITION_FAILED) => crate::Error::AlreadyExists {
                    source: Box::new(err),
                    path: to.to_string(),
                },
                _ => err.error(STORE, from.to_string()),
            })?;

        Ok(())
    }
}

#[async_trait]
impl GetClient for GoogleCloudStorageClient {
    const STORE: &'static str = STORE;
    // GCS omits Content-Length on chunked gzip responses (large bodies, or decompressive
    // transcoding); the size is recovered from x-goog-stored-content-length instead.
    const HEADER_CONFIG: HeaderConfig = HeaderConfig {
        etag_required: true,
        last_modified_required: true,
        stored_size_header: Some(STORED_CONTENT_LENGTH_HEADER),
        version_header: Some(VERSION_HEADER),
        user_defined_metadata_prefix: Some(USER_DEFINED_METADATA_HEADER_PREFIX),
    };

    fn retry_config(&self) -> &RetryConfig {
        &self.config.retry_config
    }

    /// Perform a get request <https://cloud.google.com/storage/docs/xml-api/get-object-download>
    async fn get_request(
        &self,
        ctx: &mut RetryContext,
        path: &Path,
        options: GetOptions,
    ) -> Result<HttpResponse> {
        let credential = self.get_credential().await?;
        let url = self.object_url(path);

        let method = match options.head {
            true => Method::HEAD,
            false => Method::GET,
        };

        let mut request = self.storage_request(method, url);

        if let Some(version) = &options.version {
            request = request.query(&[("generation", version)]);
        }

        let response = request
            .with_bearer_auth(credential.as_deref())
            .with_get_options(options)
            .retryable_request()
            .send(ctx)
            .await
            .map_err(|source| {
                let path = path.as_ref().into();
                Error::GetRequest { source, path }
            })?;

        Ok(response)
    }
}

#[async_trait]
impl ListClient for Arc<GoogleCloudStorageClient> {
    /// Perform a list request <https://cloud.google.com/storage/docs/xml-api/get-bucket-list>
    async fn list_request(
        &self,
        prefix: Option<&str>,
        opts: PaginatedListOptions,
    ) -> Result<PaginatedListResult> {
        let credential = self.get_credential().await?;
        let url = format!("{}/{}", self.config.base_url, self.bucket_name_encoded);

        let mut query = Vec::with_capacity(5);
        query.push(("list-type", "2"));
        if let Some(delimiter) = &opts.delimiter {
            query.push(("delimiter", delimiter.as_ref()))
        }

        if let Some(prefix) = prefix {
            query.push(("prefix", prefix))
        }

        if let Some(page_token) = &opts.page_token {
            query.push(("continuation-token", page_token))
        }

        if let Some(max_results) = &self.max_list_results {
            query.push(("max-keys", max_results))
        }

        if let Some(offset) = &opts.offset {
            query.push(("start-after", offset.as_ref()))
        }

        let max_keys_str;
        if let Some(max_keys) = &opts.max_keys {
            max_keys_str = max_keys.to_string();
            query.push(("max-keys", max_keys_str.as_ref()))
        }

        let response = self
            .storage_request(Method::GET, url)
            .extensions(opts.extensions)
            .query(&query)
            .with_bearer_auth(credential.as_deref())
            .send_retry(&self.config.retry_config)
            .await
            .map_err(|source| Error::ListRequest {
                source,
                path: prefix.unwrap_or_default().to_string(),
            })?;

        let (parts, body) = response.into_parts();

        let response = body
            .bytes()
            .await
            .map_err(|source| Error::ListResponseBody { source })?;

        let mut response: ListResponse = quick_xml::de::from_reader(response.reader())
            .map_err(|source| Error::InvalidListResponse { source })?;

        let token = response.next_continuation_token.take();

        let mut result: ListResult = response.try_into()?;
        result.extensions = parts.extensions;

        Ok(PaginatedListResult {
            result,
            page_token: token,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::mock_server::MockServer;
    use crate::gcp::GoogleCloudStorageBuilder;
    use crate::{ObjectStore, ObjectStoreExt};
    use futures_util::{StreamExt, TryStreamExt};
    use http::Response;
    use http_body_util::BodyExt;

    const BOUNDARY: &str = "batch_response_boundary";

    fn test_client(base_url: &str) -> crate::gcp::GoogleCloudStorage {
        GoogleCloudStorageBuilder::new()
            .with_bucket_name("test bucket")
            .with_base_url(base_url)
            .with_bearer_token("test-token")
            .build()
            .unwrap()
    }

    /// Build a JSON API batch response with one part per `(content_id, status line, body)`
    fn batch_response_body(parts: &[(&str, &str, &str)]) -> String {
        let mut body = String::new();
        for (content_id, status, part_body) in parts {
            body.push_str(&format!(
                "--{BOUNDARY}\r\n\
                 Content-Type: application/http\r\n\
                 Content-ID: <response-{content_id}>\r\n\
                 \r\n\
                 HTTP/1.1 {status}\r\n\
                 Content-Type: application/json; charset=UTF-8\r\n\
                 Content-Length: {}\r\n\
                 \r\n\
                 {part_body}\r\n",
                part_body.len()
            ));
        }
        body.push_str(&format!("--{BOUNDARY}--\r\n"));
        body
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn test_user_project_requests() {
        use crate::multipart::MultipartStore;

        for project in [None, Some("my-billing-project")] {
            let mock = MockServer::new().await;
            let mut builder = GoogleCloudStorageBuilder::new()
                .with_bucket_name("bucket")
                .with_base_url(mock.url())
                .with_bearer_token("token");
            if let Some(project) = project {
                builder = builder.with_user_project(project);
            }
            let store = builder.build().unwrap();
            let path = Path::from("object");
            let requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let responses = [
                ("GET", ""),
                ("HEAD", ""),
                ("PUT", ""),
                ("DELETE", ""),
                ("GET", "<ListBucketResult/>"),
                ("PUT", ""),
                (
                    "POST",
                    "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>",
                ),
                ("PUT", ""),
                (
                    "POST",
                    "<CompleteMultipartUploadResult><ETag>tag</ETag></CompleteMultipartUploadResult>",
                ),
                ("DELETE", ""),
                ("POST", ""),
            ];
            for (_, body) in responses {
                let requests = Arc::clone(&requests);
                mock.push_fn(move |req| {
                    let batch = req.uri().path() == "/batch/storage/v1";
                    requests.lock().push(req.into_parts().0);
                    if batch {
                        return Response::builder()
                            .header(
                                CONTENT_TYPE,
                                format!("multipart/mixed; boundary={BOUNDARY}"),
                            )
                            .body(batch_response_body(&[("batch+0", "204 No Content", "")]))
                            .unwrap();
                    }
                    Response::builder()
                        .header("etag", "tag")
                        .header("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT")
                        .header(CONTENT_LENGTH, body.len())
                        .body(body.to_string())
                        .unwrap()
                });
            }
            store.get(&path).await.unwrap();
            store.head(&path).await.unwrap();
            store.put(&path, PutPayload::new()).await.unwrap();
            store.client.delete_request(&path).await.unwrap();
            store.list(None).try_collect::<Vec<_>>().await.unwrap();
            store.copy(&path, &Path::from("copy")).await.unwrap();
            let id = store.create_multipart(&path).await.unwrap();
            let part = store.put_part(&path, &id, 0, "data".into()).await.unwrap();
            store
                .complete_multipart(&path, &id, vec![part])
                .await
                .unwrap();
            store.abort_multipart(&path, &"other".into()).await.unwrap();
            store.delete(&path).await.unwrap();
            mock.shutdown().await;

            let requests = requests.lock();
            assert_eq!(requests.len(), responses.len());
            for (req, (method, _)) in requests.iter().zip(responses) {
                assert_eq!(req.method, method);
                let values = req.headers.get_all("x-goog-user-project");
                assert!(
                    values.iter().map(|v| v.to_str().unwrap()).eq(project),
                    "{}",
                    req.uri
                );
            }
            assert_eq!(
                requests.last().unwrap().uri.query(),
                project.map(|_| "userProject=my-billing-project")
            );
        }
    }

    #[test]
    fn test_build_bulk_delete_body() {
        let gcs = test_client("https://storage.googleapis.com");
        let paths = [Path::from("a.txt"), Path::from("dir/b c+d.txt")];
        let body = gcs.client.build_bulk_delete_body("batch_test", &paths);

        let expected = "--batch_test\r\n\
            Content-Type: application/http\r\n\
            Content-Transfer-Encoding: binary\r\n\
            Content-ID: <batch_test+0>\r\n\
            \r\n\
            DELETE /storage/v1/b/test%20bucket/o/a%2Etxt HTTP/1.1\r\n\
            \r\n\
            \r\n\
            --batch_test\r\n\
            Content-Type: application/http\r\n\
            Content-Transfer-Encoding: binary\r\n\
            Content-ID: <batch_test+1>\r\n\
            \r\n\
            DELETE /storage/v1/b/test%20bucket/o/dir%2Fb%20c%2Bd%2Etxt HTTP/1.1\r\n\
            \r\n\
            \r\n\
            --batch_test--\r\n";
        assert_eq!(std::str::from_utf8(&body).unwrap(), expected);
    }

    #[test]
    fn test_parse_response_content_id() {
        let parse = |s: &'static str| parse_response_content_id(&HeaderValue::from_static(s));
        assert_eq!(parse("<response-batch_abc+0>"), Some(0));
        assert_eq!(parse(" <response-batch_abc+42> "), Some(42));
        assert_eq!(parse("response-a+b+7"), Some(7));
        assert_eq!(parse("<response-batch_abc>"), None);
        assert_eq!(parse("<response-batch_abc+x>"), None);
    }

    #[test]
    fn test_parse_bulk_delete_response() {
        let paths = vec![
            Path::from("ok"),
            Path::from("missing"),
            Path::from("forbidden"),
            Path::from("unavailable"),
        ];
        // Parts are deliberately returned out of order
        let body = batch_response_body(&[
            (
                "b+2",
                "403 Forbidden",
                r#"{"error":{"code":403,"message":"no storage.objects.delete access"}}"#,
            ),
            ("b+0", "204 No Content", ""),
            ("b+3", "503 Service Unavailable", "backend error"),
            (
                "b+1",
                "404 Not Found",
                r#"{"error":{"code":404,"message":"No such object: bucket/missing"}}"#,
            ),
        ]);

        let results = parse_bulk_delete_response(body.into(), BOUNDARY, &paths).unwrap();
        assert_eq!(results.len(), 4);

        assert_eq!(results[0].as_ref().unwrap(), &paths[0]);

        let err = results[1].as_ref().unwrap_err();
        assert!(
            matches!(err, crate::Error::NotFound { path, .. } if path == "missing"),
            "{err:?}"
        );
        assert!(err.to_string().contains("No such object"), "{err}");

        let err = results[2].as_ref().unwrap_err();
        assert!(
            matches!(err, crate::Error::PermissionDenied { path, .. } if path == "forbidden"),
            "{err:?}"
        );
        assert!(err.to_string().contains("storage.objects.delete"), "{err}");

        let err = results[3].as_ref().unwrap_err();
        assert!(matches!(err, crate::Error::Generic { .. }), "{err:?}");
        let msg = err.to_string();
        assert!(msg.contains("unavailable") && msg.contains("503"), "{msg}");
        assert!(msg.contains("backend error"), "{msg}");
    }

    #[test]
    fn test_parse_bulk_delete_response_missing_part() {
        let paths = vec![Path::from("a"), Path::from("b")];
        let body = batch_response_body(&[("x+1", "204 No Content", "")]);
        let results = parse_bulk_delete_response(body.into(), BOUNDARY, &paths).unwrap();
        let err = results[0].as_ref().unwrap_err();
        assert!(err.to_string().contains("missing response part"), "{err}");
        assert_eq!(results[1].as_ref().unwrap(), &paths[1]);
    }

    #[test]
    fn test_parse_bulk_delete_response_invalid() {
        let paths = vec![Path::from("a")];

        // Content-ID out of range
        let body = batch_response_body(&[("x+1", "204 No Content", "")]);
        let err = parse_bulk_delete_response(body.into(), BOUNDARY, &paths).unwrap_err();
        assert!(err.to_string().contains("Content-ID"), "{err}");

        // Not a multipart body
        let err = parse_bulk_delete_response("garbage".into(), BOUNDARY, &paths).unwrap_err();
        assert!(err.to_string().contains("missing start marker"), "{err}");
    }

    #[tokio::test]
    async fn test_delete_stream_uses_batch_endpoint() {
        let mock = MockServer::new().await;
        let gcs = test_client(mock.url());

        // 150 paths require two batches: 100 + 50
        let paths: Vec<_> = (0..150).map(|i| Path::from(format!("dir/{i}"))).collect();

        let requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
        for _ in 0..2 {
            let requests = Arc::clone(&requests);
            mock.push_async_fn(move |req| async move {
                let (parts, body) = req.into_parts();
                let body = body.collect().await.unwrap().to_bytes();
                let body = String::from_utf8(body.to_vec()).unwrap();

                // Answer every subrequest in reverse order, failing `dir/7`
                let mut response_parts = vec![];
                for line in body.lines().filter(|l| l.starts_with("Content-ID: ")) {
                    let id = line
                        .trim_start_matches("Content-ID: <")
                        .trim_end_matches('>')
                        .to_string();
                    response_parts.push(id);
                }
                let mut response = String::new();
                for id in response_parts.iter().rev() {
                    let status = match id.ends_with("+7") && body.contains("dir%2F7 ") {
                        true => "404 Not Found",
                        false => "204 No Content",
                    };
                    response.push_str(&format!(
                        "--{BOUNDARY}\r\nContent-Type: application/http\r\n\
                         Content-ID: <response-{id}>\r\n\r\nHTTP/1.1 {status}\r\n\r\n\r\n"
                    ));
                }
                response.push_str(&format!("--{BOUNDARY}--\r\n"));

                requests.lock().push((parts, body));
                Response::builder()
                    .header(
                        "Content-Type",
                        format!("multipart/mixed; boundary={BOUNDARY}"),
                    )
                    .body(response)
                    .unwrap()
            });
        }

        let input = futures_util::stream::iter(paths.clone().into_iter().map(Ok)).boxed();
        let results: Vec<_> = gcs.delete_stream(input).collect().await;
        assert_eq!(results.len(), 150);
        for (path, result) in paths.iter().zip(&results) {
            match path.as_ref() {
                "dir/7" => assert!(
                    matches!(result, Err(crate::Error::NotFound { path, .. }) if path == "dir/7"),
                    "{result:?}"
                ),
                _ => assert_eq!(result.as_ref().unwrap(), path),
            }
        }

        let requests = std::mem::take(&mut *requests.lock());
        assert_eq!(requests.len(), 2);
        let mut sizes = vec![];
        for (parts, body) in &requests {
            assert_eq!(parts.method, Method::POST);
            assert_eq!(parts.uri.path(), "/batch/storage/v1");
            assert_eq!(parts.headers["authorization"], "Bearer test-token");
            let content_type = parts.headers["content-type"].to_str().unwrap();
            let boundary = content_type
                .strip_prefix("multipart/mixed; boundary=")
                .unwrap();
            assert!(body.ends_with(&format!("--{boundary}--\r\n")));
            sizes.push(
                body.matches("DELETE /storage/v1/b/test%20bucket/o/")
                    .count(),
            );
        }
        sizes.sort();
        assert_eq!(sizes, vec![50, 100]);

        mock.shutdown().await;
    }

    #[tokio::test]
    async fn test_delete_stream_batch_request_error() {
        let mock = MockServer::new().await;
        let gcs = GoogleCloudStorageBuilder::new()
            .with_bucket_name("bucket")
            .with_base_url(mock.url())
            .with_bearer_token("test-token")
            .with_retry(crate::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()
            .unwrap();

        mock.push(
            Response::builder()
                .status(StatusCode::UNAUTHORIZED)
                .body("unauthorized".to_string())
                .unwrap(),
        );

        let input = futures_util::stream::iter([Ok(Path::from("a")), Ok(Path::from("b"))]).boxed();
        let results: Vec<_> = gcs.delete_stream(input).collect().await;
        // A failure of the batch request as a whole is returned once for the chunk
        assert_eq!(results.len(), 1);
        let err = results[0].as_ref().unwrap_err();
        assert!(err.to_string().contains("bulk delete request"), "{err}");

        mock.shutdown().await;
    }

    #[tokio::test]
    async fn test_delete_stream_disable_bulk_delete() {
        let mock = MockServer::new().await;
        let gcs = GoogleCloudStorageBuilder::new()
            .with_bucket_name("bucket")
            .with_base_url(mock.url())
            .with_bearer_token("test-token")
            .with_disable_bulk_delete(true)
            .build()
            .unwrap();

        let requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
        for _ in 0..2 {
            let requests = Arc::clone(&requests);
            mock.push_fn(move |req| {
                requests
                    .lock()
                    .push((req.method().clone(), req.uri().path().to_string()));
                Response::builder().status(204).body(String::new()).unwrap()
            });
        }

        let input = futures_util::stream::iter([Ok(Path::from("a")), Ok(Path::from("b/c"))]);
        let deleted: Vec<_> = gcs
            .delete_stream(input.boxed())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(deleted, vec![Path::from("a"), Path::from("b/c")]);

        let mut requests = requests.lock().clone();
        requests.sort();
        assert_eq!(
            requests,
            vec![
                (Method::DELETE, "/bucket/a".to_string()),
                (Method::DELETE, "/bucket/b%2Fc".to_string()),
            ]
        );

        // Single deletes are unaffected by the setting
        mock.push(Response::builder().status(204).body(String::new()).unwrap());
        gcs.delete(&Path::from("a")).await.unwrap();

        mock.shutdown().await;
    }
}
