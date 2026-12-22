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

//! Utilities for performing tokio-style buffered IO

use crate::path::Path;
use crate::{
    Attributes, Extensions, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions,
    PutOptions, PutPayloadMut, TagSet, WriteMultipart,
};
use bytes::Bytes;
use futures_util::future::{BoxFuture, FutureExt};
use futures_util::ready;
use std::cmp::Ordering;
use std::io::{Error, ErrorKind, SeekFrom};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncBufRead, AsyncRead, AsyncSeek, AsyncWrite, ReadBuf};

/// The default buffer size used by [`BufReader`]
pub const DEFAULT_BUFFER_SIZE: usize = 1024 * 1024;

/// An async-buffered reader compatible with the tokio IO traits
///
/// Internally this maintains a buffer of the requested size, and uses [`ObjectStoreExt::get_range`]
/// to populate its internal buffer once depleted. This buffer is cleared on seek.
///
/// Whilst simple, this interface will typically be outperformed by the native [`ObjectStore`]
/// methods that better map to the network APIs. This is because most object stores have
/// very [high first-byte latencies], on the order of 100-200ms, and so avoiding unnecessary
/// round-trips is critical to throughput.
///
/// Systems looking to sequentially scan a file should instead consider using [`ObjectStoreExt::get`],
/// or [`ObjectStore::get_opts`], or [`ObjectStoreExt::get_range`] to read a particular range.
///
/// Systems looking to read multiple ranges of a file should instead consider using
/// [`ObjectStore::get_ranges`], which will optimise the vectored IO.
///
/// [high first-byte latencies]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html
/// [`ObjectStoreExt::get`]: crate::ObjectStoreExt::get
pub struct BufReader {
    /// The object store to fetch data from
    store: Arc<dyn ObjectStore>,
    /// The size of the object
    size: u64,
    /// The path to the object
    path: Path,
    /// The current position in the object
    cursor: u64,
    /// The number of bytes to read in a single request
    capacity: usize,
    /// The buffered data if any
    buffer: Buffer,
}

impl std::fmt::Debug for BufReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BufReader")
            .field("path", &self.path)
            .field("size", &self.size)
            .field("capacity", &self.capacity)
            .finish()
    }
}

enum Buffer {
    Empty,
    Pending(BoxFuture<'static, std::io::Result<Bytes>>),
    Ready(Bytes),
}

impl BufReader {
    /// Create a new [`BufReader`] from the provided [`ObjectMeta`] and [`ObjectStore`]
    pub fn new(store: Arc<dyn ObjectStore>, meta: &ObjectMeta) -> Self {
        Self::with_capacity(store, meta, DEFAULT_BUFFER_SIZE)
    }

    /// Create a new [`BufReader`] from the provided [`ObjectMeta`], [`ObjectStore`], and `capacity`
    pub fn with_capacity(store: Arc<dyn ObjectStore>, meta: &ObjectMeta, capacity: usize) -> Self {
        Self {
            path: meta.location.clone(),
            size: meta.size as _,
            store,
            capacity,
            cursor: 0,
            buffer: Buffer::Empty,
        }
    }

    fn poll_fill_buf_impl(
        &mut self,
        cx: &mut Context<'_>,
        amnt: usize,
    ) -> Poll<std::io::Result<&[u8]>> {
        let buf = &mut self.buffer;
        loop {
            match buf {
                Buffer::Empty => {
                    let store = Arc::clone(&self.store);
                    let path = self.path.clone();
                    let start = self.cursor.min(self.size) as _;
                    let end = self.cursor.saturating_add(amnt as u64).min(self.size) as _;

                    if start == end {
                        return Poll::Ready(Ok(&[]));
                    }

                    *buf = Buffer::Pending(Box::pin(async move {
                        Ok(store.get_range(&path, start..end).await?)
                    }))
                }
                Buffer::Pending(fut) => match ready!(fut.poll_unpin(cx)) {
                    Ok(b) => *buf = Buffer::Ready(b),
                    Err(e) => return Poll::Ready(Err(e)),
                },
                Buffer::Ready(r) => return Poll::Ready(Ok(r)),
            }
        }
    }
}

impl AsyncSeek for BufReader {
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> std::io::Result<()> {
        self.cursor = match position {
            SeekFrom::Start(offset) => offset,
            SeekFrom::End(offset) => checked_add_signed(self.size, offset).ok_or_else(|| {
                Error::new(
                    ErrorKind::InvalidInput,
                    format!(
                        "Seeking {offset} from end of {} byte file would result in overflow",
                        self.size
                    ),
                )
            })?,
            SeekFrom::Current(offset) => {
                checked_add_signed(self.cursor, offset).ok_or_else(|| {
                    Error::new(
                        ErrorKind::InvalidInput,
                        format!(
                            "Seeking {offset} from current offset of {} would result in overflow",
                            self.cursor
                        ),
                    )
                })?
            }
        };
        self.buffer = Buffer::Empty;
        Ok(())
    }

    fn poll_complete(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<u64>> {
        Poll::Ready(Ok(self.cursor))
    }
}

impl AsyncRead for BufReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        // Read the maximum of the internal buffer and `out`
        let to_read = out.remaining().max(self.capacity);
        let r = match ready!(self.poll_fill_buf_impl(cx, to_read)) {
            Ok(buf) => {
                let to_consume = out.remaining().min(buf.len());
                out.put_slice(&buf[..to_consume]);
                self.consume(to_consume);
                Ok(())
            }
            Err(e) => Err(e),
        };
        Poll::Ready(r)
    }
}

impl AsyncBufRead for BufReader {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<&[u8]>> {
        let capacity = self.capacity;
        self.get_mut().poll_fill_buf_impl(cx, capacity)
    }

    fn consume(mut self: Pin<&mut Self>, amt: usize) {
        match &mut self.buffer {
            Buffer::Empty => assert_eq!(amt, 0, "cannot consume from empty buffer"),
            Buffer::Ready(b) => match b.len().cmp(&amt) {
                Ordering::Less => panic!("{amt} exceeds buffer sized of {}", b.len()),
                Ordering::Greater => *b = b.slice(amt..),
                Ordering::Equal => self.buffer = Buffer::Empty,
            },
            Buffer::Pending(_) => panic!("cannot consume from pending buffer"),
        }
        self.cursor += amt as u64;
    }
}

/// An async buffered writer compatible with the tokio IO traits
///
/// This writer adaptively uses [`ObjectStore::put_opts`] or
/// [`ObjectStore::put_multipart_opts`] depending on the amount of data that has
/// been written.
///
/// Up to `capacity` bytes will be buffered in memory, and flushed on shutdown
/// using [`ObjectStore::put_opts`]. If `capacity` is exceeded, data will instead be
/// streamed using [`ObjectStore::put_multipart_opts`].
///
/// # Errors
///
/// Once any operation errors, all subsequent operations will also error.
///
/// After error, [`BufWriter::abort`] may still be called (e.g. to clean up
/// parts of a multipart upload that were already uploaded).
pub struct BufWriter {
    capacity: usize,
    max_concurrency: usize,
    attributes: Option<Attributes>,
    tags: Option<TagSet>,
    extensions: Option<Extensions>,
    state: BufWriterState,
    store: Arc<dyn ObjectStore>,
}

impl std::fmt::Debug for BufWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BufWriter")
            .field("capacity", &self.capacity)
            .finish()
    }
}

enum BufWriterState {
    /// Buffer up to capacity bytes
    Buffer(Path, PutPayloadMut),
    /// [`ObjectStore::put_multipart_opts`]
    Prepare(BoxFuture<'static, crate::Result<WriteMultipart>>),
    /// Write to a multipart upload
    Write(WriteMultipart),
    /// [`ObjectStore::put_opts`] or [`WriteMultipart::finish`]
    Flush(BoxFuture<'static, crate::Result<()>>),
    /// The writer was shut down or aborted
    Closed,
    /// A previous operation returned an error, leaving the writer unusable
    ///
    /// Holds any in-progress multipart upload, so [`BufWriter::abort`] can
    /// clean it up
    Errored(Option<WriteMultipart>),
}

/// The error returned when a [`BufWriter`] is used after a previous operation
/// failed. The original error is surfaced once, at the point of failure; any
/// subsequent use returns this error instead of panicking.
fn errored_writer() -> crate::Error {
    crate::Error::Generic {
        store: "BufWriter",
        source: "BufWriter cannot be used after a previous error".into(),
    }
}

/// The error returned when a [`BufWriter`] is used after it has been shut
/// down or aborted
fn closed_writer() -> crate::Error {
    crate::Error::Generic {
        store: "BufWriter",
        source: "BufWriter has already been shut down or aborted".into(),
    }
}

impl BufWriter {
    /// Create a new [`BufWriter`] from the provided [`ObjectStore`] and [`Path`]
    pub fn new(store: Arc<dyn ObjectStore>, path: Path) -> Self {
        Self::with_capacity(store, path, 10 * 1024 * 1024)
    }

    /// Create a new [`BufWriter`] from the provided [`ObjectStore`], [`Path`] and `capacity`
    pub fn with_capacity(store: Arc<dyn ObjectStore>, path: Path, capacity: usize) -> Self {
        Self {
            capacity,
            store,
            max_concurrency: 8,
            attributes: None,
            tags: None,
            extensions: None,
            state: BufWriterState::Buffer(path, PutPayloadMut::new()),
        }
    }

    /// Override the maximum number of in-flight requests for this writer
    ///
    /// Defaults to 8
    pub fn with_max_concurrency(self, max_concurrency: usize) -> Self {
        Self {
            max_concurrency,
            ..self
        }
    }

    /// Set the attributes of the uploaded object
    pub fn with_attributes(self, attributes: Attributes) -> Self {
        Self {
            attributes: Some(attributes),
            ..self
        }
    }

    /// Set the tags of the uploaded object
    pub fn with_tags(self, tags: TagSet) -> Self {
        Self {
            tags: Some(tags),
            ..self
        }
    }

    /// Set the extensions of the uploaded object
    ///
    /// Implementation-specific extensions. Intended for use by [`ObjectStore`] implementations
    /// that need to pass context-specific information (like tracing spans) via trait methods.
    ///
    /// These extensions are ignored entirely by backends offered through this crate.
    pub fn with_extensions(self, extensions: Extensions) -> Self {
        Self {
            extensions: Some(extensions),
            ..self
        }
    }

    /// If in [`BufWriterState::Buffer`], begin creating a multipart upload
    /// containing the buffered data, moving to [`BufWriterState::Prepare`]
    fn start_multipart(&mut self) {
        let BufWriterState::Buffer(path, buffer) = &mut self.state else {
            return;
        };
        let buffer = std::mem::take(buffer);
        let path = std::mem::take(path);
        let opts = PutMultipartOptions {
            mode: Default::default(),
            attributes: self.attributes.take().unwrap_or_default(),
            tags: self.tags.take().unwrap_or_default(),
            extensions: self.extensions.take().unwrap_or_default(),
        };
        let store = Arc::clone(&self.store);
        let cap = self.capacity;
        self.state = BufWriterState::Prepare(Box::pin(async move {
            let upload = store.put_multipart_opts(&path, opts).await?;
            let mut chunked = WriteMultipart::new_with_chunk_size(upload, cap);
            for chunk in buffer.freeze() {
                chunked.put(chunk);
            }
            Ok(chunked)
        }));
    }

    /// If in [`BufWriterState::Prepare`], wait for the multipart upload to be
    /// created, moving to [`BufWriterState::Write`] on success and
    /// [`BufWriterState::Errored`] on failure.
    ///
    /// Returns `Ready(Ok(()))` immediately in any other state.
    fn poll_prepare(&mut self, cx: &mut Context<'_>) -> Poll<crate::Result<()>> {
        if let BufWriterState::Prepare(f) = &mut self.state {
            match ready!(f.poll_unpin(cx)) {
                Ok(write) => self.state = BufWriterState::Write(write),
                Err(e) => {
                    self.set_errored();
                    return Poll::Ready(Err(e));
                }
            }
        }
        Poll::Ready(Ok(()))
    }

    /// Move to [`BufWriterState::Errored`], retaining any in-progress
    /// multipart upload so that [`Self::abort`] can clean it up
    fn set_errored(&mut self) {
        let upload = match std::mem::replace(&mut self.state, BufWriterState::Closed) {
            BufWriterState::Write(upload) => Some(upload),
            _ => None,
        };
        self.state = BufWriterState::Errored(upload);
    }

    /// Write data to the writer in [`Bytes`].
    ///
    /// Unlike [`AsyncWrite::poll_write`], `put` can write data without extra copying.
    ///
    /// This API is recommended while the data source generates [`Bytes`].
    ///
    /// # Errors
    ///
    /// See the [type level documentation](Self#errors) for details.
    pub async fn put(&mut self, bytes: Bytes) -> crate::Result<()> {
        loop {
            // Rust's async API makes it possible to call `put` before a
            // previous `poll_write` returned `Ready`, so there may be a
            // multipart upload still being created
            std::future::poll_fn(|cx| self.poll_prepare(cx)).await?;
            return match &mut self.state {
                BufWriterState::Write(write) => {
                    if let Err(e) = write.wait_for_capacity(self.max_concurrency).await {
                        self.set_errored();
                        return Err(e);
                    }
                    write.put(bytes);
                    Ok(())
                }
                BufWriterState::Buffer(_, b) => {
                    if b.content_length().saturating_add(bytes.len()) >= self.capacity {
                        self.start_multipart();
                        continue;
                    }
                    b.push(bytes);
                    Ok(())
                }
                BufWriterState::Prepare(_) => continue,
                BufWriterState::Flush(_) | BufWriterState::Closed => Err(closed_writer()),
                BufWriterState::Errored(_) => Err(errored_writer()),
            };
        }
    }

    /// Abort this writer, cleaning up any partially uploaded state
    ///
    /// The writer can not be used after it has been aborted: any subsequent
    /// call returns an error.
    ///
    /// If `abort` is called after a previous operation has returned an
    /// error, any in-progress multipart uploads are cleaned up.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying store fails to abort the upload, or
    /// if this writer has already been aborted or a shutdown has been started.
    /// A shutdown that is in progress can not be aborted.
    pub async fn abort(&mut self) -> crate::Result<()> {
        // Wait for any upload that is being created, so that it can be aborted.
        // If creating it failed there is nothing to clean up.
        let _ = std::future::poll_fn(|cx| self.poll_prepare(cx)).await;
        match std::mem::replace(&mut self.state, BufWriterState::Closed) {
            BufWriterState::Buffer(_, _)
            | BufWriterState::Prepare(_)
            | BufWriterState::Errored(None) => Ok(()),
            BufWriterState::Write(upload) | BufWriterState::Errored(Some(upload)) => {
                upload.abort().await
            }
            BufWriterState::Flush(f) => {
                // A shutdown is in progress and can not be aborted
                self.state = BufWriterState::Flush(f);
                Err(closed_writer())
            }
            BufWriterState::Closed => Err(closed_writer()),
        }
    }
}

impl AsyncWrite for BufWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, Error>> {
        let cap = self.capacity;
        let max_concurrency = self.max_concurrency;
        loop {
            ready!(self.poll_prepare(cx))?;
            return match &mut self.state {
                BufWriterState::Write(write) => {
                    if let Err(e) = ready!(write.poll_for_capacity(cx, max_concurrency)) {
                        self.set_errored();
                        return Poll::Ready(Err(e.into()));
                    }
                    write.write(buf);
                    Poll::Ready(Ok(buf.len()))
                }
                BufWriterState::Buffer(_, b) => {
                    if b.content_length().saturating_add(buf.len()) >= cap {
                        self.start_multipart();
                        continue;
                    }
                    b.extend_from_slice(buf);
                    Poll::Ready(Ok(buf.len()))
                }
                BufWriterState::Prepare(_) => continue,
                BufWriterState::Flush(_) | BufWriterState::Closed => {
                    Poll::Ready(Err(closed_writer().into()))
                }
                BufWriterState::Errored(_) => Poll::Ready(Err(errored_writer().into())),
            };
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        ready!(self.poll_prepare(cx))?;
        Poll::Ready(match &self.state {
            BufWriterState::Buffer(_, _)
            | BufWriterState::Prepare(_)
            | BufWriterState::Write(_) => Ok(()),
            BufWriterState::Flush(_) | BufWriterState::Closed => Err(closed_writer().into()),
            BufWriterState::Errored(_) => Err(errored_writer().into()),
        })
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        loop {
            ready!(self.poll_prepare(cx))?;
            self.state = match std::mem::replace(&mut self.state, BufWriterState::Closed) {
                BufWriterState::Buffer(path, buf) => {
                    let opts = PutOptions {
                        attributes: self.attributes.take().unwrap_or_default(),
                        tags: self.tags.take().unwrap_or_default(),
                        extensions: self.extensions.take().unwrap_or_default(),
                        ..Default::default()
                    };
                    let store = Arc::clone(&self.store);
                    BufWriterState::Flush(Box::pin(async move {
                        store.put_opts(&path, buf.into(), opts).await?;
                        Ok(())
                    }))
                }
                BufWriterState::Write(upload) => BufWriterState::Flush(Box::pin(async move {
                    upload.finish().await?;
                    Ok(())
                })),
                BufWriterState::Flush(mut f) => match f.poll_unpin(cx) {
                    Poll::Pending => {
                        self.state = BufWriterState::Flush(f);
                        return Poll::Pending;
                    }
                    // The state is already `Closed`
                    Poll::Ready(Ok(())) => return Poll::Ready(Ok(())),
                    Poll::Ready(Err(e)) => {
                        self.set_errored();
                        return Poll::Ready(Err(e.into()));
                    }
                },
                BufWriterState::Closed => return Poll::Ready(Err(closed_writer().into())),
                BufWriterState::Errored(upload) => {
                    self.state = BufWriterState::Errored(upload);
                    return Poll::Ready(Err(errored_writer().into()));
                }
                // `poll_prepare` above never leaves the writer in this state
                BufWriterState::Prepare(f) => BufWriterState::Prepare(f),
            };
        }
    }
}

/// Port of standardised function as requires Rust 1.66
///
/// <https://github.com/rust-lang/rust/pull/87601/files#diff-b9390ee807a1dae3c3128dce36df56748ad8d23c6e361c0ebba4d744bf6efdb9R1533>
#[inline]
fn checked_add_signed(a: u64, rhs: i64) -> Option<u64> {
    let (res, overflowed) = a.overflowing_add(rhs as _);
    let overflow = overflowed ^ (rhs < 0);
    (!overflow).then_some(res)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::InMemory;
    use crate::path::Path;
    use crate::{Attribute, GetOptions, ObjectStoreExt};
    use crate::{MultipartUpload, UploadPart};
    use futures_util::StreamExt;
    use futures_util::stream::BoxStream;
    use itertools::Itertools;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

    #[tokio::test]
    async fn test_buf_reader() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;

        let existent = Path::from("exists.txt");
        const BYTES: usize = 4096;

        let data: Bytes = b"12345678".iter().cycle().copied().take(BYTES).collect();
        store.put(&existent, data.clone().into()).await.unwrap();

        let meta = store.head(&existent).await.unwrap();

        let mut reader = BufReader::new(Arc::clone(&store), &meta);
        let mut out = Vec::with_capacity(BYTES);
        let read = reader.read_to_end(&mut out).await.unwrap();

        assert_eq!(read, BYTES);
        assert_eq!(&out, &data);

        let err = reader.seek(SeekFrom::Current(i64::MIN)).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "Seeking -9223372036854775808 from current offset of 4096 would result in overflow"
        );

        reader.rewind().await.unwrap();

        let err = reader.seek(SeekFrom::Current(-1)).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "Seeking -1 from current offset of 0 would result in overflow"
        );

        // Seeking beyond the bounds of the file is permitted but should return no data
        reader.seek(SeekFrom::Start(u64::MAX)).await.unwrap();
        let buf = reader.fill_buf().await.unwrap();
        assert!(buf.is_empty());

        let err = reader.seek(SeekFrom::Current(1)).await.unwrap_err();
        assert_eq!(
            err.to_string(),
            "Seeking 1 from current offset of 18446744073709551615 would result in overflow"
        );

        for capacity in [200, 1024, 4096, DEFAULT_BUFFER_SIZE] {
            let store = Arc::clone(&store);
            let mut reader = BufReader::with_capacity(store, &meta, capacity);

            let mut bytes_read = 0;
            loop {
                let buf = reader.fill_buf().await.unwrap();
                if buf.is_empty() {
                    assert_eq!(bytes_read, BYTES);
                    break;
                }
                assert!(buf.starts_with(b"12345678"));
                bytes_read += 8;
                reader.consume(8);
            }

            let mut buf = Vec::with_capacity(76);
            reader.seek(SeekFrom::Current(-76)).await.unwrap();
            reader.read_to_end(&mut buf).await.unwrap();
            assert_eq!(&buf, &data[BYTES - 76..]);

            reader.rewind().await.unwrap();
            let buffer = reader.fill_buf().await.unwrap();
            assert_eq!(buffer, &data[..capacity.min(BYTES)]);

            reader.seek(SeekFrom::Start(325)).await.unwrap();
            let buffer = reader.fill_buf().await.unwrap();
            assert_eq!(buffer, &data[325..(325 + capacity).min(BYTES)]);

            reader.seek(SeekFrom::End(0)).await.unwrap();
            let buffer = reader.fill_buf().await.unwrap();
            assert!(buffer.is_empty());
        }
    }

    // Note: `BufWriter::with_tags` functionality is tested in `crate::tests::tagging`
    #[tokio::test]
    async fn test_buf_writer() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = Path::from("file.txt");
        let attributes = Attributes::from_iter([
            (Attribute::ContentType, "text/html"),
            (Attribute::CacheControl, "max-age=604800"),
        ]);

        // Test put
        let mut writer = BufWriter::with_capacity(Arc::clone(&store), path.clone(), 30)
            .with_attributes(attributes.clone());
        writer.write_all(&[0; 20]).await.unwrap();
        writer.flush().await.unwrap();
        writer.write_all(&[0; 5]).await.unwrap();
        writer.shutdown().await.unwrap();
        let response = store
            .get_opts(&path, GetOptions::new().with_head(true))
            .await
            .unwrap();
        assert_eq!(response.meta.size, 25);
        assert_eq!(response.attributes, attributes);

        // Test multipart
        let mut writer = BufWriter::with_capacity(Arc::clone(&store), path.clone(), 30)
            .with_attributes(attributes.clone());
        writer.write_all(&[0; 20]).await.unwrap();
        writer.flush().await.unwrap();
        writer.write_all(&[0; 20]).await.unwrap();
        writer.shutdown().await.unwrap();
        let response = store
            .get_opts(&path, GetOptions::new().with_head(true))
            .await
            .unwrap();
        assert_eq!(response.meta.size, 40);
        assert_eq!(response.attributes, attributes);
    }

    #[tokio::test]
    async fn test_buf_writer_with_put() {
        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = Path::from("file.txt");

        // Test put
        let mut writer = BufWriter::with_capacity(Arc::clone(&store), path.clone(), 30);
        writer
            .put(Bytes::from((0..20).collect_vec()))
            .await
            .unwrap();
        writer
            .put(Bytes::from((20..25).collect_vec()))
            .await
            .unwrap();
        writer.shutdown().await.unwrap();
        let response = store
            .get_opts(&path, GetOptions::new().with_head(true))
            .await
            .unwrap();
        assert_eq!(response.meta.size, 25);
        assert_eq!(response.bytes().await.unwrap(), (0..25).collect_vec());

        // Test multipart
        let mut writer = BufWriter::with_capacity(Arc::clone(&store), path.clone(), 30);
        writer
            .put(Bytes::from((0..20).collect_vec()))
            .await
            .unwrap();
        writer
            .put(Bytes::from((20..40).collect_vec()))
            .await
            .unwrap();
        writer.shutdown().await.unwrap();
        let response = store
            .get_opts(&path, GetOptions::new().with_head(true))
            .await
            .unwrap();
        assert_eq!(response.meta.size, 40);
        assert_eq!(response.bytes().await.unwrap(), (0..40).collect_vec());
    }

    /// An [`ObjectStore`] wrapping an [`InMemory`] store that can be configured
    /// to fail parts of a multipart upload
    #[derive(Debug, Default)]
    struct FailingStore {
        inner: InMemory,
        /// Fail [`ObjectStore::put_multipart_opts`]
        fail_multipart_init: bool,
        /// Fail [`MultipartUpload::put_part`]
        fail_put_part: bool,
        /// Return `Pending` once from [`ObjectStore::put_multipart_opts`]
        slow_multipart_init: bool,
        /// The number of times [`MultipartUpload::abort`] was called
        aborted: Arc<AtomicUsize>,
    }

    impl FailingStore {
        fn aborted(&self) -> usize {
            self.aborted.load(AtomicOrdering::SeqCst)
        }

        async fn is_empty(&self) -> bool {
            self.inner.list(None).next().await.is_none()
        }
    }

    impl std::fmt::Display for FailingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FailingStore")
        }
    }

    #[derive(Debug)]
    struct FailingUpload {
        inner: Box<dyn MultipartUpload>,
        fail_put_part: bool,
        aborted: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl MultipartUpload for FailingUpload {
        fn put_part(&mut self, data: crate::PutPayload) -> UploadPart {
            if self.fail_put_part {
                return Box::pin(async {
                    Err(crate::Error::Generic {
                        store: "FailingStore",
                        source: "part upload failed".into(),
                    })
                });
            }
            self.inner.put_part(data)
        }

        async fn complete(&mut self) -> crate::Result<crate::PutResult> {
            self.inner.complete().await
        }

        async fn abort(&mut self) -> crate::Result<()> {
            self.aborted.fetch_add(1, AtomicOrdering::SeqCst);
            self.inner.abort().await
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FailingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: crate::PutPayload,
            opts: crate::PutOptions,
        ) -> crate::Result<crate::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: crate::PutMultipartOptions,
        ) -> crate::Result<Box<dyn MultipartUpload>> {
            if self.slow_multipart_init {
                tokio::task::yield_now().await;
            }
            if self.fail_multipart_init {
                return Err(crate::Error::Generic {
                    store: "FailingStore",
                    source: "multipart upload initialization failed".into(),
                });
            }
            Ok(Box::new(FailingUpload {
                inner: self.inner.put_multipart_opts(location, opts).await?,
                fail_put_part: self.fail_put_part,
                aborted: Arc::clone(&self.aborted),
            }))
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> crate::Result<crate::GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, crate::Result<Path>>,
        ) -> BoxStream<'static, crate::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, crate::Result<crate::ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> crate::Result<crate::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: crate::CopyOptions,
        ) -> crate::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    const ERRORED: &str = "BufWriter cannot be used after a previous error";
    const CLOSED: &str = "BufWriter has already been shut down or aborted";

    /// Asserts that `result` is an error whose message contains `expected`
    #[track_caller]
    fn assert_err<T: std::fmt::Debug, E: std::fmt::Display>(result: Result<T, E>, expected: &str) {
        match result {
            Ok(v) => panic!("expected error containing {expected:?}, got Ok({v:?})"),
            Err(e) => {
                let e = e.to_string();
                assert!(e.contains(expected), "expected {expected:?} in {e:?}");
            }
        }
    }

    /// Regression test for <https://github.com/apache/arrow-rs-object-store/issues/810>.
    ///
    /// When the future preparing a multipart upload fails, [`BufWriter`] used to
    /// leave the completed future in place and re-poll it on the next call,
    /// panicking with "`async fn` resumed after completion". Subsequent calls
    /// on the writer must instead surface an error.
    #[tokio::test]
    async fn test_buf_writer_reuse_after_error_returns_error() {
        let store = Arc::new(FailingStore {
            fail_multipart_init: true,
            ..Default::default()
        });
        let path = Path::from("panic-repro");
        let init_failed = "multipart upload initialization failed";

        // A capacity of 1 forces the first write to transition into a multipart
        // upload, whose initialization fails via `put_multipart_opts`.
        let mut writer = BufWriter::with_capacity(Arc::clone(&store) as _, path.clone(), 1);
        assert_err(
            writer.write_all(b"trigger-prepare-error").await,
            init_failed,
        );

        // Previously panicked; any use after an error must now return an error.
        assert_err(writer.write_all(b"second-write").await, ERRORED);
        assert_err(writer.put(Bytes::from_static(b"put")).await, ERRORED);
        assert_err(writer.flush().await, ERRORED);
        assert_err(writer.shutdown().await, ERRORED);

        // The same applies when the failing write was made using `put`
        let mut writer = BufWriter::with_capacity(Arc::clone(&store) as _, path, 1);
        let bytes = Bytes::from_static(b"trigger-prepare-error");
        assert_err(writer.put(bytes.clone()).await, init_failed);
        assert_err(writer.put(bytes).await, ERRORED);
        assert_err(writer.shutdown().await, ERRORED);

        // There is nothing to clean up, so abort succeeds
        writer.abort().await.unwrap();
        assert_eq!(store.aborted(), 0);
        assert!(store.is_empty().await);
    }

    #[tokio::test]
    async fn test_buf_writer_part_upload_error() {
        let store = Arc::new(FailingStore {
            fail_put_part: true,
            ..Default::default()
        });
        let path = Path::from("file.txt");

        let mut writer =
            BufWriter::with_capacity(Arc::clone(&store) as _, path, 1).with_max_concurrency(1);
        // Starts the multipart upload and the (failing) upload of the parts
        writer.write_all(b"data").await.unwrap();
        // The next write observes the failure when waiting for capacity
        assert_err(writer.write_all(b"data").await, "part upload failed");

        // The writer must not go on to complete an upload with missing parts
        assert_err(writer.write_all(b"data").await, ERRORED);
        assert_err(writer.shutdown().await, ERRORED);

        // Abort still cleans up the multipart upload
        assert_eq!(store.aborted(), 0);
        writer.abort().await.unwrap();
        assert_eq!(store.aborted(), 1);
        assert!(store.is_empty().await);

        // The same applies when writing using `put`
        let mut writer = BufWriter::with_capacity(Arc::clone(&store) as _, "f".into(), 1)
            .with_max_concurrency(1);
        let bytes = Bytes::from_static(b"data");
        writer.put(bytes.clone()).await.unwrap();
        assert_err(writer.put(bytes.clone()).await, "part upload failed");
        assert_err(writer.put(bytes).await, ERRORED);
        writer.abort().await.unwrap();
        assert_eq!(store.aborted(), 2);
    }

    /// A part upload failure that is first observed by shutdown
    #[tokio::test]
    async fn test_buf_writer_shutdown_error() {
        let store = Arc::new(FailingStore {
            fail_put_part: true,
            ..Default::default()
        });

        let mut writer = BufWriter::with_capacity(Arc::clone(&store) as _, "f".into(), 1);
        writer.write_all(b"data").await.unwrap();
        // The failed shutdown aborts the multipart upload itself
        assert_err(writer.shutdown().await, "part upload failed");
        assert_eq!(store.aborted(), 1);

        // Previously a second shutdown panicked
        assert_err(writer.shutdown().await, ERRORED);
        assert_err(writer.write_all(b"data").await, ERRORED);

        // There is nothing left to clean up
        writer.abort().await.unwrap();
        assert_eq!(store.aborted(), 1);
        assert!(store.is_empty().await);
    }

    #[tokio::test]
    async fn test_buf_writer_use_after_shutdown() {
        // capacity 30: a single put
        // capacity of 1: a multipart upload
        for capacity in [30, 1] {
            let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
            let path = Path::from("file.txt");

            let mut writer = BufWriter::with_capacity(Arc::clone(&store), path.clone(), capacity);
            writer.write_all(b"data").await.unwrap();
            writer.shutdown().await.unwrap(); // shutdown early

            assert_err(writer.write_all(b"data").await, CLOSED);
            assert_err(writer.put(Bytes::from_static(b"data")).await, CLOSED);
            assert_err(writer.flush().await, CLOSED);
            assert_err(writer.shutdown().await, CLOSED);
            assert_err(writer.abort().await, CLOSED);

            // The object is unaffected
            let data = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(data.as_ref(), b"data");
        }
    }

    #[tokio::test]
    async fn test_buf_writer_use_after_abort() {
        // A capacity of 30 is still buffering, a capacity of 1 is a multipart upload
        for (capacity, expected_aborts) in [(30, 0), (1, 1)] {
            let store = Arc::new(FailingStore::default());
            let path = Path::from("file.txt");

            let mut writer = BufWriter::with_capacity(Arc::clone(&store) as _, path, capacity);
            writer.write_all(b"data").await.unwrap();
            writer.abort().await.unwrap();
            assert_eq!(store.aborted(), expected_aborts);

            assert_err(writer.abort().await, CLOSED);
            assert_err(writer.write_all(b"data").await, CLOSED);
            assert_err(writer.shutdown().await, CLOSED);
            assert_eq!(store.aborted(), expected_aborts);
            assert!(store.is_empty().await);
        }
    }

    /// Aborting while the multipart upload is still being created must abort
    /// the upload rather than leave the writer usable
    #[tokio::test]
    async fn test_buf_writer_abort_during_prepare() {
        let store = Arc::new(FailingStore {
            slow_multipart_init: true,
            ..Default::default()
        });
        let path = Path::from("file.txt");

        let mut writer = BufWriter::with_capacity(Arc::clone(&store) as _, path, 1);
        // Cancel the write while the multipart upload is being created
        assert!(writer.write_all(b"data").now_or_never().is_none());

        writer.abort().await.unwrap();
        assert_eq!(store.aborted(), 1);
        assert_err(writer.shutdown().await, CLOSED);
        assert!(store.is_empty().await);
    }
}
