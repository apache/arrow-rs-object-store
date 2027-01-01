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

//! An object store implementation for Google Cloud Storage
//!
//! See the [Feature Flags](crate#feature-flags) section for the difference
//! between the `gcp` and `gcp-base` features.
//!
//! ## Multipart uploads
//!
//! [Multipart uploads](https://cloud.google.com/storage/docs/multipart-uploads)
//! can be initiated with the [`ObjectStore::put_multipart_opts`] method. If neither
//! [`MultipartUpload::complete`] nor [`MultipartUpload::abort`] is invoked, you may
//! have parts uploaded to GCS but not used, that you will be charged for. It is recommended
//! you configure a [lifecycle rule] to abort incomplete multipart uploads after a certain
//! period of time to avoid being charged for storing partial uploads.
//!
//! ## Using HTTP/2
//!
//! Google Cloud Storage supports both HTTP/2 and HTTP/1. HTTP/1 is used by default
//! because it allows much higher throughput in our benchmarks (see
//! [#5194](https://github.com/apache/arrow-rs/issues/5194)). HTTP/2 can be
//! enabled by setting [crate::ClientConfigKey::Http1Only] to false.
//!
//! [lifecycle rule]: https://cloud.google.com/storage/docs/lifecycle#abort-mpu
use std::sync::Arc;
use std::time::Duration;

use crate::CopyOptions;
use crate::client::{CredentialProvider, crypto_provider};
use crate::gcp::credential::GCSAuthorizer;
use crate::retry::{MultipartRetry, RetryPolicy};
use crate::signer::{SignedUrlOptions, Signer};
use crate::util::validate_signed_url_extras;
use crate::{
    GetOptions, GetResult, ListResult, MultipartId, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart, multipart::PartId,
    path::Path,
};
use async_trait::async_trait;
use client::GoogleCloudStorageClient;
use futures_util::stream::{BoxStream, StreamExt, TryStreamExt};
use http::Method;
use url::Url;

use crate::client::get::GetClientExt;
use crate::client::list::{ListClient, ListClientExt};
use crate::client::parts::Parts;
use crate::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};
use crate::multipart::MultipartStore;
pub use builder::{GoogleCloudStorageBuilder, GoogleConfigKey};
pub use credential::{GcpCredential, GcpSigningCredential, ServiceAccountKey};

mod builder;
mod client;
mod credential;

const STORE: &str = "GCS";

/// [`CredentialProvider`] for [`GoogleCloudStorage`]
pub type GcpCredentialProvider = Arc<dyn CredentialProvider<Credential = GcpCredential>>;

/// [`GcpSigningCredential`] for [`GoogleCloudStorage`]
pub type GcpSigningCredentialProvider =
    Arc<dyn CredentialProvider<Credential = GcpSigningCredential>>;

/// Interface for [Google Cloud Storage](https://cloud.google.com/storage/).
#[derive(Debug, Clone)]
pub struct GoogleCloudStorage {
    client: Arc<GoogleCloudStorageClient>,
}

impl std::fmt::Display for GoogleCloudStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "GoogleCloudStorage({})",
            self.client.config().bucket_name
        )
    }
}

impl GoogleCloudStorage {
    /// Returns the [`GcpCredentialProvider`] used by [`GoogleCloudStorage`]
    pub fn credentials(&self) -> &GcpCredentialProvider {
        &self.client.config().credentials
    }

    /// Returns the [`GcpSigningCredentialProvider`] used by [`GoogleCloudStorage`]
    pub fn signing_credentials(&self) -> &GcpSigningCredentialProvider {
        &self.client.config().signing_credentials
    }
}

#[derive(Debug)]
struct GCSMultipartUpload {
    state: Arc<UploadState>,
    part_idx: usize,
}

#[derive(Debug)]
struct UploadState {
    client: Arc<GoogleCloudStorageClient>,
    path: Path,
    multipart_id: MultipartId,
    parts: Parts,
    retry_policy: Option<Arc<dyn RetryPolicy>>,
}

#[async_trait]
impl MultipartUpload for GCSMultipartUpload {
    fn put_part(&mut self, payload: PutPayload) -> UploadPart {
        let idx = self.part_idx;
        self.part_idx += 1;
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let mut retry = MultipartRetry::new(state.retry_policy.clone());
            loop {
                match state
                    .client
                    .put_part(&state.path, &state.multipart_id, idx, payload.clone())
                    .await
                {
                    Ok(part) => {
                        state.parts.put(idx, part);
                        return Ok(());
                    }
                    Err(error) if retry.should_retry(&error).await => continue,
                    Err(error) => return Err(error),
                }
            }
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let parts = self.state.parts.finish(self.part_idx)?;

        self.state
            .client
            .multipart_complete(&self.state.path, &self.state.multipart_id, parts)
            .await
    }

    async fn abort(&mut self) -> Result<()> {
        self.state
            .client
            .multipart_cleanup(&self.state.path, &self.state.multipart_id)
            .await
    }
}

#[async_trait]
impl ObjectStore for GoogleCloudStorage {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.client.put(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        opts.require_overwrite()?;
        let retry_policy = opts.retry_policy();
        let upload_id = self.client.multipart_initiate(location, opts).await?;

        Ok(Box::new(GCSMultipartUpload {
            part_idx: 0,
            state: Arc::new(UploadState {
                client: Arc::clone(&self.client),
                path: location.clone(),
                multipart_id: upload_id.clone(),
                parts: Default::default(),
                retry_policy,
            }),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.client.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let client = Arc::clone(&self.client);

        // Some GCS-compatible services do not implement the JSON API batch
        // endpoint (`POST /batch/storage/v1`). When bulk delete is disabled,
        // fall back to parallel single-object `DELETE` requests.
        if client.config().disable_bulk_delete {
            return locations
                .map(move |location| {
                    let client = Arc::clone(&client);
                    async move {
                        let location = location?;
                        client.delete_request(&location).await?;
                        Ok(location)
                    }
                })
                .buffered(10)
                .boxed();
        }

        locations
            .try_chunks(client::MAX_BATCH_SIZE)
            .map(move |locations| {
                let client = Arc::clone(&client);
                async move {
                    // Early return the error. We ignore the paths that have already been
                    // collected into the chunk.
                    let locations = locations.map_err(|e| e.1)?;
                    client
                        .bulk_delete_request(locations)
                        .await
                        .map(futures_util::stream::iter)
                }
            })
            .buffered(20)
            .try_flatten()
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.client.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.client.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.client.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let CopyOptions {
            mode,
            extensions: _,
        } = options;

        self.client.copy_request(from, to, mode).await
    }
}

#[async_trait]
impl MultipartStore for GoogleCloudStorage {
    /// Create a new multipart upload, returning its [`MultipartId`].
    ///
    /// This is the low-level [`MultipartStore`] API, which gives direct control
    /// over individual parts. See [`ObjectStoreExt::put_multipart`] for a
    /// higher-level API that handles parts automatically.
    ///
    /// # Example
    ///
    /// Create a multipart upload, upload two parts, and finalize it by calling
    /// [`complete_multipart`]:
    ///
    /// ```no_run
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// # use object_store::{gcp::GoogleCloudStorageBuilder, multipart::MultipartStore, path::Path, PutPayload};
    /// #
    /// let gcs = GoogleCloudStorageBuilder::new()
    ///     .with_bucket_name("my-bucket")
    ///     .with_service_account_path("/path/to/service-account.json")
    ///     .build()?;
    ///
    /// let path = Path::from("data/large_file");
    ///
    /// // Start the upload, obtaining an id used to reference it in later calls
    /// let id = gcs.create_multipart(&path).await?;
    ///
    /// // Upload the individual parts. Every part except the last must be at least
    /// // 5 MiB.
    /// let part0 = gcs
    ///     .put_part(&path, &id, 0, PutPayload::from(vec![0; 5 * 1024 * 1024]))
    ///     .await?;
    /// let part1 = gcs
    ///     .put_part(&path, &id, 1, PutPayload::from("the final part"))
    ///     .await?;
    ///
    /// // Finalize the upload. The parts must be provided in `part_idx` order.
    /// gcs.complete_multipart(&path, &id, vec![part0, part1]).await?;
    /// #     Ok(())
    /// # }
    /// ```
    ///
    /// Every part except the last must be at least 5 MiB. Parts may be uploaded
    /// concurrently and in any order, provided each is given the correct
    /// `part_idx`. See [Cloud Storage multipart upload limits] for the full set of
    /// size and count constraints.
    ///
    /// To discard an upload instead of completing it, call
    /// [`abort_multipart`] with the same `id`.
    ///
    /// [`ObjectStoreExt::put_multipart`]: crate::ObjectStoreExt::put_multipart
    /// [`complete_multipart`]: MultipartStore::complete_multipart
    /// [`abort_multipart`]: MultipartStore::abort_multipart
    /// [Cloud Storage multipart upload limits]: https://docs.cloud.google.com/storage/docs/xml-api/post-object-complete
    async fn create_multipart(&self, path: &Path) -> Result<MultipartId> {
        self.client
            .multipart_initiate(path, PutMultipartOptions::default())
            .await
    }

    async fn create_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<MultipartId> {
        opts.require_overwrite()?;
        self.client.multipart_initiate(path, opts).await
    }

    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        part_idx: usize,
        payload: PutPayload,
    ) -> Result<PartId> {
        self.client.put_part(path, id, part_idx, payload).await
    }

    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> Result<PutResult> {
        self.client.multipart_complete(path, id, parts).await
    }

    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> Result<()> {
        self.client.multipart_cleanup(path, id).await
    }
}

#[async_trait]
impl Signer for GoogleCloudStorage {
    async fn signed_url(&self, method: Method, path: &Path, expires_in: Duration) -> Result<Url> {
        self.signed_url_opts(method, path, expires_in, &SignedUrlOptions::default())
            .await
    }

    /// Create a signed URL, additionally folding the query parameters and headers in `options`
    /// into the signature.
    ///
    /// `extra_query` lets callers sign query parameters the recipient must send, and
    /// `signed_headers` binds request headers (e.g. `content-type`) to the signature; the
    /// recipient must send exactly these headers and values.
    async fn signed_url_opts(
        &self,
        method: Method,
        path: &Path,
        expires_in: Duration,
        options: &SignedUrlOptions,
    ) -> Result<Url> {
        if expires_in.as_secs() > 604800 {
            return Err(crate::Error::Generic {
                store: STORE,
                source: "Expiration Time can't be longer than 604800 seconds (7 days).".into(),
            });
        }

        // Validate the caller-provided extras up front, rejecting reserved query parameters and
        // headers controlled by the signer.
        validate_signed_url_extras(
            STORE,
            &options.extra_query,
            &options.signed_headers,
            "x-goog-",
        )?;

        let config = self.client.config();
        let path_url = config.path_url(path);
        let mut url = Url::parse(&path_url).map_err(|e| crate::Error::Generic {
            store: STORE,
            source: format!("Unable to parse url {path_url}: {e}").into(),
        })?;

        let signing_credentials = self.signing_credentials().get_credential().await?;
        let authorizer = GCSAuthorizer::new(signing_credentials);

        let crypto = crypto_provider(self.client.config().crypto.as_deref())?;
        authorizer
            .sign_with(
                crypto,
                method,
                &mut url,
                &options.extra_query,
                &options.signed_headers,
                expires_in,
                &self.client,
            )
            .await?;

        Ok(url)
    }
}

#[async_trait]
impl PaginatedListStore for GoogleCloudStorage {
    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        opts: PaginatedListOptions,
    ) -> Result<PaginatedListResult> {
        self.client.list_request(prefix, opts).await
    }
}

#[cfg(test)]
mod test {
    use credential::DEFAULT_GCS_BASE_URL;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use crate::ClientOptions;
    use crate::CredentialProvider;
    use crate::ObjectStoreExt;
    use crate::client::mock_server::MockServer;
    use crate::integration::*;
    use crate::tests::*;
    #[cfg(feature = "reqwest")]
    use crate::{Error, PutMode, UpdateVersion};
    use futures_util::TryStreamExt;
    use http::Response;

    use super::*;

    const NON_EXISTENT_NAME: &str = "nonexistentname";

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn multipart_rejects_conditional_modes_before_upload() {
        let store = GoogleCloudStorageBuilder::new()
            .with_bucket_name("test")
            .with_skip_signature(true)
            .build()
            .unwrap();
        let path = Path::from("object");
        for mode in [
            PutMode::Create,
            PutMode::Update(UpdateVersion {
                e_tag: Some("etag".into()),
                version: None,
            }),
        ] {
            assert!(matches!(
                store.put_multipart_opts(&path, mode.clone().into()).await,
                Err(Error::NotSupported { .. })
            ));
            assert!(matches!(
                store.create_multipart_opts(&path, mode.into()).await,
                Err(Error::NotSupported { .. })
            ));
        }
    }

    #[derive(Debug)]
    struct CountingCredentialProvider(AtomicUsize);

    #[async_trait]
    impl CredentialProvider for CountingCredentialProvider {
        type Credential = GcpCredential;

        async fn get_credential(&self) -> crate::Result<Arc<Self::Credential>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::new(GcpCredential {
                bearer: "test-token".to_string(),
            }))
        }
    }

    #[tokio::test]
    async fn gcs_skip_signature_skips_credentials_and_authorization() {
        let mock = MockServer::new().await;
        let credentials = Arc::new(CountingCredentialProvider(AtomicUsize::new(0)));
        let signed_authorized = Arc::new(AtomicBool::new(false));
        let skipped_authorized = Arc::new(AtomicBool::new(false));

        let signed_authorized_request = Arc::clone(&signed_authorized);
        mock.push_fn(move |request| {
            signed_authorized_request.store(
                request
                    .headers()
                    .get(http::header::AUTHORIZATION)
                    .is_some_and(|value| value == "Bearer test-token"),
                Ordering::SeqCst,
            );
            Response::builder()
                .status(200)
                .header(http::header::ETAG, "test-etag")
                .body(String::new())
                .unwrap()
        });
        let skipped_authorized_request = Arc::clone(&skipped_authorized);
        mock.push_fn(move |request| {
            skipped_authorized_request.store(
                request.headers().get(http::header::AUTHORIZATION).is_some(),
                Ordering::SeqCst,
            );
            Response::builder()
                .status(200)
                .header(http::header::ETAG, "test-etag")
                .body(String::new())
                .unwrap()
        });

        let build_store = |skip_signature| {
            GoogleCloudStorageBuilder::new()
                .with_bucket_name("test-bucket")
                .with_base_url(mock.url())
                .with_client_options(ClientOptions::new().with_allow_http(true))
                .with_credentials(Arc::<CountingCredentialProvider>::clone(&credentials))
                .with_skip_signature(skip_signature)
                .build()
                .unwrap()
        };

        build_store(false)
            .put(&Path::from("signed"), b"data".to_vec().into())
            .await
            .unwrap();
        assert_eq!(credentials.0.load(Ordering::SeqCst), 1);
        assert!(signed_authorized.load(Ordering::SeqCst));

        build_store(true)
            .put(&Path::from("unsigned"), b"data".to_vec().into())
            .await
            .unwrap();
        assert_eq!(credentials.0.load(Ordering::SeqCst), 1);
        assert!(!skipped_authorized.load(Ordering::SeqCst));

        mock.shutdown().await;
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn test_list_error_status_mapping() {
        let mock = MockServer::new().await;
        let store = GoogleCloudStorageBuilder::new()
            .with_bucket_name("test-bucket")
            .with_base_url(mock.url())
            .with_client_options(ClientOptions::new().with_allow_http(true))
            .with_skip_signature(true)
            .with_retry(crate::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .build()
            .unwrap();

        crate::client::mock_server::assert_list_error_mapping(&mock, &store, STORE).await;
        mock.shutdown().await;
    }

    #[tokio::test]
    async fn gcs_test() {
        maybe_skip_integration!();
        // tag the extensions of every HTTP response with a marker,
        // allowing response_extensions to verify their propagation
        let integration = GoogleCloudStorageBuilder::from_env()
            .with_http_connector(MarkerHttpConnector::default())
            .build()
            .unwrap();

        put_get_delete_list(&integration).await;
        list_with_offset_exclusivity(&integration).await;
        list_uses_directories_correctly(&integration).await;
        list_with_delimiter(&integration).await;
        rename_and_copy(&integration).await;
        if integration.client.config().base_url == DEFAULT_GCS_BASE_URL {
            // Fake GCS server doesn't currently honor ifGenerationMatch
            // https://github.com/fsouza/fake-gcs-server/issues/994
            copy_if_not_exists(&integration).await;
            // Fake GCS server does not yet implement XML Multipart uploads
            // https://github.com/fsouza/fake-gcs-server/issues/852
            stream_get(&integration).await;
            multipart(&integration, &integration).await;
            multipart_with_opts(&integration, &integration).await;
            multipart_put_part_out_of_order(&integration, &integration).await;
            multipart_race_condition(&integration, true).await;
            multipart_out_of_order(&integration).await;
            list_paginated(&integration, &integration).await;
            // Fake GCS server doesn't currently honor preconditions
            get_opts(&integration).await;
            put_opts(&integration, true).await;
            // Fake GCS server doesn't currently support attributes
            put_get_attributes(&integration).await;
        }

        // Fake GCS server does not yet implement XML Multipart uploads
        let test_multipart = integration.client.config().base_url == DEFAULT_GCS_BASE_URL;
        response_extensions(&integration, test_multipart).await;

        delete_stream_many().await;
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    async fn gcs_acl_headers() {
        use crate::client::mock_server::MockServer;
        use crate::{Attribute, Attributes};
        use http::Response;
        use std::sync::{Arc, Mutex};

        let mock = MockServer::new().await;
        let requests = Arc::new(Mutex::new(Vec::new()));

        for response_body in [
            "",
            "<InitiateMultipartUploadResult><UploadId>upload-id</UploadId></InitiateMultipartUploadResult>",
            "",
        ] {
            let requests = Arc::clone(&requests);
            let response_body = response_body.to_string();
            mock.push_fn(move |req| {
                requests.lock().unwrap().push((
                    req.method().clone(),
                    req.headers()
                        .get("x-goog-acl")
                        .map(|value| value.to_str().unwrap().to_string()),
                ));
                Response::builder()
                    .status(200)
                    .header(http::header::ETAG, "etag")
                    .body(response_body)
                    .unwrap()
            });
        }

        let store = GoogleCloudStorageBuilder::new()
            .with_bucket_name("test-bucket")
            .with_base_url(mock.url())
            .with_bearer_token("test-token")
            .build()
            .unwrap();
        let path = Path::from("object");

        store
            .put_opts(
                &path,
                "data".into(),
                PutOptions {
                    attributes: Attributes::from_iter([(Attribute::Acl, "public-read")]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let multipart = store
            .put_multipart_opts(
                &path,
                PutMultipartOptions {
                    attributes: Attributes::from_iter([(Attribute::Acl, "private")]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        drop(multipart);
        store
            .put_opts(&path, "data".into(), PutOptions::default())
            .await
            .unwrap();
        mock.shutdown().await;

        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0].0, Method::PUT);
        assert_eq!(requests[0].1.as_deref(), Some("public-read"));
        assert_eq!(requests[1].0, Method::POST);
        assert_eq!(requests[1].1.as_deref(), Some("private"));
        assert_eq!(requests[2].0, Method::PUT);
        assert_eq!(requests[2].1, None);
    }

    #[cfg(feature = "reqwest")]
    #[tokio::test]
    #[ignore]
    async fn gcs_test_sign() {
        maybe_skip_integration!();
        let integration = GoogleCloudStorageBuilder::from_env().build().unwrap();

        let client = reqwest::Client::new();

        let path = Path::from("test_sign");
        let url = integration
            .signed_url(Method::PUT, &path, Duration::from_secs(3600))
            .await
            .unwrap();
        println!("PUT {url}");

        let resp = client.put(url).body("data").send().await.unwrap();
        resp.error_for_status().unwrap();

        let url = integration
            .signed_url(Method::GET, &path, Duration::from_secs(3600))
            .await
            .unwrap();
        println!("GET {url}");

        let resp = client.get(url).send().await.unwrap();
        let resp = resp.error_for_status().unwrap();
        let data = resp.bytes().await.unwrap();
        assert_eq!(data.as_ref(), b"data");
    }

    /// Deletes more objects than fit in a single batch, interleaved with objects
    /// that do not exist, with and without bulk delete
    ///
    /// Called from [`gcs_test`] as tests sharing the bucket must not run concurrently
    async fn delete_stream_many() {
        for disable_bulk_delete in [false, true] {
            let integration = GoogleCloudStorageBuilder::from_env()
                .with_disable_bulk_delete(disable_bulk_delete)
                .build()
                .unwrap();

            let prefix = Path::from(format!("test_delete_stream_many_{disable_bulk_delete}"));
            // More than two batches of `client::MAX_BATCH_SIZE`
            let paths: Vec<_> = (0..250)
                .map(|i| prefix.clone().join(format!("{i:03}").as_str()))
                .collect();
            futures_util::stream::iter(&paths)
                .map(|p| integration.put(p, "data".into()))
                .buffer_unordered(16)
                .try_collect::<Vec<_>>()
                .await
                .unwrap();

            // Interleave paths that do not exist
            let mut input = paths.clone();
            input.insert(150, prefix.clone().join("missing_1"));
            input.insert(3, prefix.clone().join("missing_0"));

            let results: Vec<_> = integration
                .delete_stream(futures_util::stream::iter(input.clone()).map(Ok).boxed())
                .collect()
                .await;
            assert_eq!(results.len(), input.len());
            for (path, result) in input.iter().zip(&results) {
                match path.filename().unwrap().starts_with("missing") {
                    true => assert!(
                        matches!(result, Err(crate::Error::NotFound { path: p, .. }) if p == path.as_ref()),
                        "{result:?}"
                    ),
                    false => assert_eq!(result.as_ref().unwrap(), path),
                }
            }

            let remaining: Vec<_> = integration.list(Some(&prefix)).try_collect().await.unwrap();
            assert!(remaining.is_empty(), "{remaining:?}");
        }
    }

    #[tokio::test]
    async fn gcs_test_get_nonexistent_location() {
        maybe_skip_integration!();
        let integration = GoogleCloudStorageBuilder::from_env().build().unwrap();

        let location = Path::from_iter([NON_EXISTENT_NAME]);

        let err = integration.get(&location).await.unwrap_err();

        assert!(
            matches!(err, crate::Error::NotFound { .. }),
            "unexpected error type: {err}"
        );
    }

    #[tokio::test]
    async fn gcs_test_get_nonexistent_bucket() {
        maybe_skip_integration!();
        let config = GoogleCloudStorageBuilder::from_env();
        let integration = config.with_bucket_name(NON_EXISTENT_NAME).build().unwrap();

        let location = Path::from_iter([NON_EXISTENT_NAME]);

        let err = get_nonexistent_object(&integration, Some(location))
            .await
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::NotFound { .. }),
            "unexpected error type: {err}"
        );
    }

    #[tokio::test]
    async fn gcs_test_delete_nonexistent_location() {
        maybe_skip_integration!();
        let integration = GoogleCloudStorageBuilder::from_env().build().unwrap();

        let location = Path::from_iter([NON_EXISTENT_NAME]);

        let err = integration.delete(&location).await.unwrap_err();
        assert!(
            matches!(err, crate::Error::NotFound { .. }),
            "unexpected error type: {err}"
        );
    }

    #[tokio::test]
    async fn gcs_test_delete_nonexistent_bucket() {
        maybe_skip_integration!();
        let config = GoogleCloudStorageBuilder::from_env();
        let integration = config.with_bucket_name(NON_EXISTENT_NAME).build().unwrap();

        let location = Path::from_iter([NON_EXISTENT_NAME]);

        let err = integration.delete(&location).await.unwrap_err();
        assert!(
            matches!(err, crate::Error::NotFound { .. }),
            "unexpected error type: {err}"
        );
    }

    #[tokio::test]
    async fn gcs_test_put_nonexistent_bucket() {
        maybe_skip_integration!();
        let config = GoogleCloudStorageBuilder::from_env();
        let integration = config.with_bucket_name(NON_EXISTENT_NAME).build().unwrap();

        let location = Path::from_iter([NON_EXISTENT_NAME]);
        let data = PutPayload::from("arbitrary data");

        let err = integration
            .put(&location, data)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Server returned non-2xx status code: 404 Not Found"),
            "{}",
            err
        )
    }
}
