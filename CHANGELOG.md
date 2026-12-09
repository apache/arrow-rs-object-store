<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Changelog

## [v0.14.3](https://github.com/apache/arrow-rs-object-store/tree/v0.14.3) (2026-12-09)

[Full Changelog](https://github.com/apache/arrow-rs-object-store/compare/v0.14.2...v0.14.3)

The minimum supported Rust version increased from 1.85 to 1.95. [\#935](https://github.com/apache/arrow-rs-object-store/pull/935)

**Implemented enhancements:**

- Add a doc example for using a custom http client [\#454](https://github.com/apache/arrow-rs-object-store/issues/454)
- \[object\_store\] consider migrating `humantime` to `jiff` [\#292](https://github.com/apache/arrow-rs-object-store/issues/292)

**Fixed bugs:**

- GCS V4 signed URLs fail with `SignatureDoesNotMatch` when object path contains RFC 3986 sub-delimiters \(e.g. `=`\) [\#930](https://github.com/apache/arrow-rs-object-store/issues/930)
- S3 HTTPS URL parsing drops the first key segment for buckets starting with `s3` [\#871](https://github.com/apache/arrow-rs-object-store/issues/871)
- BufWriter panic [\#810](https://github.com/apache/arrow-rs-object-store/issues/810)
- GoogleCloudStorageBuilder `with_skip_signature(true)` still attempting to fetch credentials [\#520](https://github.com/apache/arrow-rs-object-store/issues/520)

**Closed issues:**

- Incorrect error classification and signing for conditional S3 Express copies [\#927](https://github.com/apache/arrow-rs-object-store/issues/927)
- Use the JSON API batch endpoint for `GoogleCloudStorage::delete_stream` [\#924](https://github.com/apache/arrow-rs-object-store/issues/924)
- S3 HTTP 200 XML `<Error>` substring check breaks valid keys and `CopyObject` silently succeeds on other HTTP 200 errors [\#919](https://github.com/apache/arrow-rs-object-store/issues/919)
- Enable S3 to be used without MD5 [\#915](https://github.com/apache/arrow-rs-object-store/issues/915)
- Retry loop retries 501 Not Implemented [\#914](https://github.com/apache/arrow-rs-object-store/issues/914)
- RUSTSEC-2026-0542: humantime unmaintained [\#910](https://github.com/apache/arrow-rs-object-store/issues/910)
- GetResult::bytes returns Ok with fewer bytes than the validated range when the body ends early [\#902](https://github.com/apache/arrow-rs-object-store/issues/902)
- Add an error variant for throttled requests \(429 / 503 SlowDown\) [\#901](https://github.com/apache/arrow-rs-object-store/issues/901)
- CI: MinIO image pull fails in Emulator Tests [\#897](https://github.com/apache/arrow-rs-object-store/issues/897)
- RAT CI fails to install Python 3.8 on Ubuntu 26.04 [\#895](https://github.com/apache/arrow-rs-object-store/issues/895)
- Return errors instead of panicking on invalid endpoints [\#893](https://github.com/apache/arrow-rs-object-store/issues/893)
- AWS: list requests are signed without ClientOptions default headers \(sent unsigned, S3 403 HeadersNotSigned\) [\#877](https://github.com/apache/arrow-rs-object-store/issues/877)
- List requests do not map HTTP status codes to error variants, so 403 and 404 both become `Error::Generic` [\#851](https://github.com/apache/arrow-rs-object-store/issues/851)
- Release object store `0.14.2` \(non-breaking\) - Target September 2026 [\#832](https://github.com/apache/arrow-rs-object-store/issues/832)

**Merged pull requests:**

- Fix S3 Copy If Not Exists on S3 Express [\#945](https://github.com/apache/arrow-rs-object-store/pull/945) ([tustvold](https://github.com/tustvold))
- Fix the attributes integration test on real GCS [\#944](https://github.com/apache/arrow-rs-object-store/pull/944) ([alamb](https://github.com/alamb))
- Retry S3 MultipartStore::abort\_multipart on timeout [\#943](https://github.com/apache/arrow-rs-object-store/pull/943) ([alamb](https://github.com/alamb))
- fix: map HTTP status codes for S3, GCS, and Azure list requests [\#940](https://github.com/apache/arrow-rs-object-store/pull/940) ([ychampion](https://github.com/ychampion))
- Fix collapsible\_if Clippy warnings after the MSRV bump [\#939](https://github.com/apache/arrow-rs-object-store/pull/939) ([alamb](https://github.com/alamb))
- build: replace unmaintained humantime dependency with a copy [\#938](https://github.com/apache/arrow-rs-object-store/pull/938) ([alamb](https://github.com/alamb))
- build\(deps\): update windows-sys requirement from 0.61.2 to 0.101.0 [\#937](https://github.com/apache/arrow-rs-object-store/pull/937) ([alamb](https://github.com/alamb))
- test: cover duration config parsing and formatting [\#936](https://github.com/apache/arrow-rs-object-store/pull/936) ([alamb](https://github.com/alamb))
- Raise the minimum supported Rust version to 1.95 [\#935](https://github.com/apache/arrow-rs-object-store/pull/935) ([alamb](https://github.com/alamb))
- ci: automatically mark stale PRs and close them [\#934](https://github.com/apache/arrow-rs-object-store/pull/934) ([alamb](https://github.com/alamb))
- fix: do not retry 501 Not Implemented [\#933](https://github.com/apache/arrow-rs-object-store/pull/933) ([VanshajPoonia](https://github.com/VanshajPoonia))
- Sign the GCS URL path as is, remove redundant canonicalize\_path [\#932](https://github.com/apache/arrow-rs-object-store/pull/932) ([alamb](https://github.com/alamb))
- fix\(gcp\): percent-encode path segments in GCS V4 signed URLs [\#931](https://github.com/apache/arrow-rs-object-store/pull/931) ([rlamarche](https://github.com/rlamarche))
- feat: expose terminal retry response details [\#929](https://github.com/apache/arrow-rs-object-store/pull/929) ([luma-shangma](https://github.com/luma-shangma))
- feat\(gcp\): use JSON API batch requests for `delete_stream` [\#925](https://github.com/apache/arrow-rs-object-store/pull/925) ([shanielh](https://github.com/shanielh))
- fix: return an error when a GET body is shorter or longer than its range [\#923](https://github.com/apache/arrow-rs-object-store/pull/923) ([yutianjiang39](https://github.com/yutianjiang39))
- fix\(aws\): parse XML Error root for S3 HTTP 200 errors [\#921](https://github.com/apache/arrow-rs-object-store/pull/921) ([hcrosse](https://github.com/hcrosse))
- feat\(aws\): add `aws-core` feature for S3 without MD5 [\#916](https://github.com/apache/arrow-rs-object-store/pull/916) ([eoinfennessy](https://github.com/eoinfennessy))
- build\(deps\): update nix requirement from 0.31.1 to 0.32.0 [\#911](https://github.com/apache/arrow-rs-object-store/pull/911) ([dependabot\[bot\]](https://github.com/apps/dependabot))
- fix\(aws\): populate default headers for list requests [\#907](https://github.com/apache/arrow-rs-object-store/pull/907) ([filippoGRiva](https://github.com/filippoGRiva))
- docs: add an example of injecting headers with a custom HttpConnector [\#900](https://github.com/apache/arrow-rs-object-store/pull/900) ([linzch3](https://github.com/linzch3))
- ci: use RustFS for presigned URL tests [\#898](https://github.com/apache/arrow-rs-object-store/pull/898) ([ddupg](https://github.com/ddupg))
- ci: use Python 3.x for RAT [\#896](https://github.com/apache/arrow-rs-object-store/pull/896) ([ddupg](https://github.com/ddupg))
- fix: return errors instead of panicking on invalid requests [\#894](https://github.com/apache/arrow-rs-object-store/pull/894) ([ddupg](https://github.com/ddupg))
- build\(deps\): update parking\_lot requirement from 0.12 to 0.13 [\#887](https://github.com/apache/arrow-rs-object-store/pull/887) ([dependabot\[bot\]](https://github.com/apps/dependabot))
- fix: preserve S3 HTTPS keys for s3-prefixed buckets [\#872](https://github.com/apache/arrow-rs-object-store/pull/872) ([mag1cfrog](https://github.com/mag1cfrog))
- fix: honor GCS skip\_signature during uploads [\#861](https://github.com/apache/arrow-rs-object-store/pull/861) ([RanaPriyansh](https://github.com/RanaPriyansh))
- Retry 409 Conflict for `PutMode::Create` conditional puts in the S3 backend [\#852](https://github.com/apache/arrow-rs-object-store/pull/852) ([adriancaruana](https://github.com/adriancaruana))
- build\(deps\): update quick-xml requirement from 0.41.0 to 0.42.0 [\#847](https://github.com/apache/arrow-rs-object-store/pull/847) ([dependabot\[bot\]](https://github.com/apps/dependabot))
- aws: add opt-in dual-stack endpoint generation [\#828](https://github.com/apache/arrow-rs-object-store/pull/828) ([pdeva](https://github.com/pdeva))
- fix: return an error instead of panicking when a BufWriter is reused after an error [\#816](https://github.com/apache/arrow-rs-object-store/pull/816) ([hindriix](https://github.com/hindriix))
- fix: accept GCS gzip responses without Content-Length [\#782](https://github.com/apache/arrow-rs-object-store/pull/782) ([nkemnitz](https://github.com/nkemnitz))
