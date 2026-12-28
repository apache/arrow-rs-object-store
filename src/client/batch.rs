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

//! Helpers for building and parsing `multipart/mixed` batch requests, where
//! each part is an embedded HTTP request (`Content-Type: application/http`).
//!
//! Used by the Azure [Blob Batch] API and the Google Cloud Storage [JSON batch] API.
//!
//! [Blob Batch]: https://learn.microsoft.com/en-us/rest/api/storageservices/blob-batch
//! [JSON batch]: https://cloud.google.com/storage/docs/batch

use crate::client::HttpResponse;
use bytes::Bytes;
use http::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};

/// An error encountered while parsing a `multipart/mixed` response
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InvalidMultipartResponse(pub(crate) &'static str);

impl std::fmt::Display for InvalidMultipartResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

#[inline]
pub(crate) fn extend(dst: &mut Vec<u8>, data: &[u8]) {
    dst.extend_from_slice(data);
}

// Write header names as title case. The header name is assumed to be ASCII.
// We need it because Azure is not always treating headers as case insensitive.
fn title_case(dst: &mut Vec<u8>, name: &[u8]) {
    dst.reserve(name.len());

    // Ensure first character is uppercased
    let mut prev = b'-';
    for &(mut c) in name {
        if prev == b'-' {
            c.make_ascii_uppercase();
        }
        dst.push(c);
        prev = c;
    }
}

fn write_headers(headers: &HeaderMap, dst: &mut Vec<u8>) {
    for (name, value) in headers {
        // We need special case handling here otherwise Azure returns 400
        // due to `Content-Id` instead of `Content-ID`
        if name == "content-id" {
            extend(dst, b"Content-ID");
        } else {
            title_case(dst, name.as_str().as_bytes());
        }
        extend(dst, b": ");
        extend(dst, value.as_bytes());
        extend(dst, b"\r\n");
    }
}

/// Serialize a single part of a `multipart/mixed` batch request, embedding the
/// request `{method} {path} HTTP/1.1` with the provided subrequest `headers`.
///
/// The part is identified by `content_id`, which the service echoes back in the
/// corresponding response part.
pub(crate) fn serialize_part_request(
    dst: &mut Vec<u8>,
    boundary: &str,
    content_id: HeaderValue,
    method: &str,
    path: &str,
    headers: &HeaderMap,
) {
    // Encode start marker for part
    extend(dst, b"--");
    extend(dst, boundary.as_bytes());
    extend(dst, b"\r\n");

    // Encode part headers
    let mut part_headers = HeaderMap::new();
    part_headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/http"));
    part_headers.insert(
        "Content-Transfer-Encoding",
        HeaderValue::from_static("binary"),
    );
    // Azure returns 400 if we send `Content-Id` instead of `Content-ID`
    part_headers.insert("Content-ID", content_id);
    write_headers(&part_headers, dst);
    extend(dst, b"\r\n");

    // Encode the subrequest request-line
    extend(dst, method.as_bytes());
    extend(dst, b" ");
    extend(dst, path.as_bytes());
    extend(dst, b" HTTP/1.1\r\n");

    // Encode subrequest headers
    write_headers(headers, dst);
    // End of subrequest headers
    extend(dst, b"\r\n");
    // The subrequest has no body, this is the CRLF preceding the next boundary
    extend(dst, b"\r\n");
}

/// Write the closing boundary delimiter of a `multipart/mixed` body
pub(crate) fn serialize_end_marker(dst: &mut Vec<u8>, boundary: &str) {
    extend(dst, b"--");
    extend(dst, boundary.as_bytes());
    extend(dst, b"--\r\n");
}

/// Extract the boundary from the `Content-Type: multipart/mixed; boundary=...` header
pub(crate) fn parse_multipart_response_boundary(
    response: &HttpResponse,
) -> Result<String, InvalidMultipartResponse> {
    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .ok_or(InvalidMultipartResponse("missing Content-Type"))?;

    let boundary = content_type
        .as_ref()
        .strip_prefix(b"multipart/mixed; boundary=")
        .ok_or(InvalidMultipartResponse("invalid Content-Type value"))?;

    // RFC 2046 allows the boundary parameter to be quoted
    let boundary = boundary
        .strip_prefix(b"\"")
        .and_then(|b| b.strip_suffix(b"\""))
        .unwrap_or(boundary)
        .to_vec();

    String::from_utf8(boundary).map_err(|_| InvalidMultipartResponse("invalid multipart boundary"))
}

/// A single part of a `multipart/mixed` body
#[derive(Debug)]
pub(crate) struct MultipartField {
    /// The part headers, e.g. `Content-Type` and `Content-ID`
    pub(crate) headers: HeaderMap,
    /// The part content, for batch responses this is an embedded HTTP response
    pub(crate) content: Bytes,
}

/// Split a `multipart/mixed` body into its parts
pub(crate) fn parse_multipart_body_fields(
    body: Bytes,
    boundary: &[u8],
) -> Result<Vec<MultipartField>, InvalidMultipartResponse> {
    let start_marker = [b"--", boundary, b"\r\n"].concat();
    let next_marker = &start_marker[..start_marker.len() - 2];
    let end_marker = [b"--", boundary, b"--\r\n"].concat();

    // There should be at most 256 responses per batch
    let mut fields = Vec::with_capacity(256);
    let mut remaining: &[u8] = body.as_ref();
    loop {
        remaining = remaining
            .strip_prefix(start_marker.as_slice())
            .ok_or(InvalidMultipartResponse("missing start marker for field"))?;

        // The documentation only mentions two headers for fields, we leave some extra margin
        let mut scratch = [httparse::EMPTY_HEADER; 10];
        let mut headers = HeaderMap::new();
        match httparse::parse_headers(remaining, &mut scratch) {
            Ok(httparse::Status::Complete((pos, headers_slice))) => {
                remaining = &remaining[pos..];
                for header in headers_slice {
                    headers.insert(
                        HeaderName::from_bytes(header.name.as_bytes()).expect("valid"),
                        HeaderValue::from_bytes(header.value).expect("valid"),
                    );
                }
            }
            _ => return Err(InvalidMultipartResponse("unable to parse field headers")),
        };

        let next_pos = remaining
            .windows(next_marker.len())
            .position(|window| window == next_marker)
            .ok_or(InvalidMultipartResponse(
                "early EOF while seeking to next boundary",
            ))?;

        fields.push(MultipartField {
            headers,
            content: body.slice_ref(&remaining[..next_pos]),
        });

        remaining = &remaining[next_pos..];

        // Support missing final CRLF
        if remaining == end_marker || remaining == &end_marker[..end_marker.len() - 2] {
            break;
        }
    }
    Ok(fields)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_serialize_part_request() {
        let mut dst = Vec::new();
        let mut headers = HeaderMap::new();
        headers.insert("x-ms-version", HeaderValue::from_static("2023-11-03"));
        serialize_part_request(
            &mut dst,
            "b",
            HeaderValue::from_static("<1>"),
            "DELETE",
            "/foo",
            &headers,
        );
        serialize_end_marker(&mut dst, "b");
        assert_eq!(
            std::str::from_utf8(&dst).unwrap(),
            "--b\r\n\
             Content-Type: application/http\r\n\
             Content-Transfer-Encoding: binary\r\n\
             Content-ID: <1>\r\n\
             \r\n\
             DELETE /foo HTTP/1.1\r\n\
             X-Ms-Version: 2023-11-03\r\n\
             \r\n\
             \r\n\
             --b--\r\n"
        );
    }

    #[test]
    fn test_parse_multipart_body_fields() {
        let body = Bytes::from_static(
            b"--b\r\nContent-Id: <response-x+0>\r\n\r\nHTTP/1.1 204 No Content\r\n\r\n\r\n\
              --b\r\nContent-Id: <response-x+1>\r\n\r\nHTTP/1.1 404 Not Found\r\n\r\n{}\r\n\
              --b--",
        );
        let fields = parse_multipart_body_fields(body, b"b").unwrap();
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0].headers["content-id"], "<response-x+0>");
        assert_eq!(fields[1].headers["content-id"], "<response-x+1>");
        assert!(fields[1].content.starts_with(b"HTTP/1.1 404"));

        let err = parse_multipart_body_fields(Bytes::from_static(b"garbage"), b"b").unwrap_err();
        assert_eq!(err.0, "missing start marker for field");
    }
}
