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

use crate::Result;
use futures_util::future::Either;
use std::future::Future;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::AbortHandle;

/// How long before `min_ttl` to refresh a token eagerly
const REFRESH_TTL: Duration = Duration::from_secs(60);

/// A temporary authentication token with an associated expiry
#[derive(Debug, Clone)]
pub(crate) struct TemporaryToken<T> {
    /// The temporary credential
    pub token: T,
    /// The instant at which this credential is no longer valid
    /// None means the credential does not expire
    pub expiry: Option<Instant>,
}

/// Provides [`TokenCache::get_or_insert_with`] which can be used to cache a
/// [`TemporaryToken`] based on its expiry
///
/// Tokens within [`REFRESH_TTL`] of no longer being usable are refreshed in the
/// background, with callers continuing to use the cached token in the meantime.
///
/// Fetches are spawned if there is a tokio runtime, so that they make progress even if the
/// caller that started them is not being polled, e.g. as it is part of a `select!` or
/// buffered stream. Without a runtime such a caller will block others needing a new token.
#[derive(Debug)]
pub(crate) struct TokenCache<T> {
    cache: Arc<watch::Sender<CacheState<T>>>,
    min_ttl: Duration,
    fetch_backoff: Duration,
}

#[derive(Debug)]
struct CacheState<T> {
    entry: Option<CacheEntry<T>>,
    /// The task of the most recent spawned fetch, aborted on drop
    task: Option<AbortHandle>,
    /// When we last started a fetch
    last_attempt: Instant,
    /// Whether there is a fetch in progress, cleared by [`FetchGuard`]
    in_progress: bool,
}

impl<T> Default for CacheState<T> {
    fn default() -> Self {
        Self {
            entry: Default::default(),
            task: Default::default(),
            last_attempt: Instant::now(),
            in_progress: false,
        }
    }
}

impl<T> Drop for CacheState<T> {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

impl<T> CacheState<T> {
    /// Claim the right to start a fetch, returning false if there is already one in progress
    ///
    /// If this returns true the caller must then call [`TokenCache::start_fetch`]
    fn try_claim_fetch(&mut self) -> bool {
        if self.in_progress {
            return false;
        }
        self.in_progress = true;
        self.last_attempt = Instant::now();
        true
    }
}

/// Clears [`CacheState::in_progress`] and wakes any waiting callers on drop, including
/// on panic or cancellation
///
/// This locks the cache, and so must not be dropped whilst holding the lock
///
/// Uses a weak reference so that dropping the [`TokenCache`] aborts the fetch
struct FetchGuard<T>(Weak<watch::Sender<CacheState<T>>>);

impl<T> Drop for FetchGuard<T> {
    fn drop(&mut self) {
        if let Some(cache) = self.0.upgrade() {
            cache.send_modify(|state| state.in_progress = false);
        }
    }
}

#[derive(Debug)]
struct CacheEntry<T> {
    token: TemporaryToken<T>,
    fetched_at: Instant,
}

impl<T> Default for TokenCache<T> {
    fn default() -> Self {
        Self {
            cache: Arc::new(watch::channel(CacheState::default()).0),
            min_ttl: Duration::from_secs(300),
            // How long to wait before re-attempting a token fetch after receiving one that
            // is still within the min-ttl
            fetch_backoff: Duration::from_millis(100),
        }
    }
}

impl<T: Clone + Send + Sync + 'static> TokenCache<T> {
    /// Override the minimum remaining TTL for a cached token to be used
    #[cfg(any(feature = "aws-core", feature = "azure-base", feature = "gcp-base"))]
    pub(crate) fn with_min_ttl(self, min_ttl: Duration) -> Self {
        Self { min_ttl, ..self }
    }

    /// Returns the cached token if it is still usable, otherwise fetches a new one using `f`
    ///
    /// There is at most one fetch in progress. If it fails, the error is returned to the caller
    /// that started it, with any others waiting on it then attempting to fetch a token themselves.
    pub(crate) async fn get_or_insert_with<F, Fut>(&self, f: F) -> Result<T>
    where
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = Result<TemporaryToken<T>>> + Send + 'static,
    {
        {
            let state = self.cache.borrow();
            if let Some(token) = self.get_cached(&state) {
                // Check this here to avoid acquiring a write lock unless necessary
                let should_refresh = self.should_refresh(&state);
                drop(state);

                if should_refresh {
                    self.spawn_refresh(f);
                }
                return Ok(token);
            }
        }

        // This must be created before checking the state, so that a change made between
        // checking it and waiting isn't missed
        let mut changes = self.cache.subscribe();
        loop {
            let mut cached = None;
            let mut claimed = false;
            self.cache.send_if_modified(|state| {
                cached = self.get_cached(state);
                claimed = cached.is_none() && state.try_claim_fetch();
                false // Nothing to wake waiting callers for
            });

            if let Some(token) = cached {
                // Refresh race
                return Ok(token);
            }
            if claimed {
                break;
            }
            // This can't fail as we hold a reference to the sender
            let _ = changes.changed().await;
        }

        self.start_fetch(f).await
    }

    /// Returns the cached token if usable
    fn get_cached(&self, state: &CacheState<T>) -> Option<T> {
        let entry = state.entry.as_ref()?;
        let is_valid = entry.token.expiry.is_none_or(|expiry| {
            let ttl = expiry.saturating_duration_since(Instant::now());
            ttl > self.min_ttl ||
                // if we've recently attempted to fetch this token and it's not actually
                // expired, we'll wait to re-fetch it and return the cached one
                (entry.fetched_at.elapsed() < self.fetch_backoff && !ttl.is_zero())
        });
        is_valid.then(|| entry.token.token.clone())
    }

    /// Returns true if the cached token should be eagerly refreshed
    fn should_refresh(&self, state: &CacheState<T>) -> bool {
        // Limit how often we refresh, in case tokens are short-lived or refreshes are failing
        state.last_attempt.elapsed() > REFRESH_TTL
            && state.entry.as_ref().is_some_and(|entry| {
                entry.token.expiry.is_some_and(|expiry| {
                    let ttl = expiry.saturating_duration_since(Instant::now());
                    ttl < self.min_ttl + REFRESH_TTL
                })
            })
    }

    /// Start a new fetch, which updates the cache on completion
    ///
    /// This is spawned if there is a tokio runtime, in which case the returned future only waits
    /// for the result and can be dropped, otherwise it must be polled to perform the fetch
    ///
    /// The caller must have called [`CacheState::try_claim_fetch`], and released the lock as spawning
    /// onto a runtime that is shutting down drops the future, and therefore [`FetchGuard`], inline
    fn start_fetch<F, Fut>(&self, f: F) -> impl Future<Output = Result<T>> + Send + use<T, F, Fut>
    where
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = Result<TemporaryToken<T>>> + Send + 'static,
    {
        // This must be created before calling `f`, in case it panics
        let guard = FetchGuard(Arc::downgrade(&self.cache));
        let fut = f();
        let fetch = async move {
            let result = fut.await;
            if let Ok(token) = &result
                && let Some(cache) = guard.0.upgrade()
            {
                cache.send_if_modified(|state| {
                    state.entry = Some(CacheEntry {
                        token: token.clone(),
                        fetched_at: Instant::now(),
                    });
                    false // Dropping the guard will wake waiting callers
                });
            }
            drop(guard);
            result.map(|token| token.token)
        };

        match Handle::try_current() {
            Ok(handle) => {
                let task = handle.spawn(fetch);
                self.cache.send_if_modified(|state| {
                    state.task = Some(task.abort_handle());
                    false
                });
                Either::Left(async move { task.await? })
            }
            Err(_) => Either::Right(fetch),
        }
    }

    /// Eagerly refresh the cached token in the background, unless a fetch is already in progress
    ///
    /// This does nothing if there is no tokio runtime to spawn the refresh onto, in which case
    /// the token will be fetched once it is no longer usable.
    fn spawn_refresh<F, Fut>(&self, f: F)
    where
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = Result<TemporaryToken<T>>> + Send + 'static,
    {
        if Handle::try_current().is_err() {
            return;
        }

        let mut claimed = false;
        self.cache.send_if_modified(|state| {
            // Check again in case of a refresh race
            claimed = self.should_refresh(state) && state.try_claim_fetch();
            false // Nothing to wake waiting callers for
        });

        if claimed {
            // Detach the task, discarding any error as the cached token is still usable. If the
            // problem persists it will be returned by a foreground fetch
            drop(self.start_fetch(f));
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::Error;
    use futures_util::FutureExt;
    use futures_util::future::BoxFuture;
    use std::sync::atomic::{AtomicU32, Ordering};
    use tokio::sync::Notify;

    // Helper function to create a token with a specific expiry duration from now
    fn create_token(expiry_duration: Option<Duration>) -> TemporaryToken<String> {
        TemporaryToken {
            token: "test_token".to_string(),
            expiry: expiry_duration.map(|d| Instant::now() + d),
        }
    }

    #[tokio::test]
    async fn test_expired_token_is_refreshed() {
        let cache = TokenCache::default();
        static COUNTER: AtomicU32 = AtomicU32::new(0);

        async fn get_token() -> Result<TemporaryToken<String>> {
            COUNTER.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Error>(create_token(Some(Duration::from_secs(0))))
        }

        // Should fetch initial token
        let _ = cache.get_or_insert_with(get_token).await.unwrap();
        assert_eq!(COUNTER.load(Ordering::SeqCst), 1);

        tokio::time::sleep(Duration::from_millis(2)).await;

        // Token is expired, so should fetch again
        let _ = cache.get_or_insert_with(get_token).await.unwrap();
        assert_eq!(COUNTER.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_min_ttl_causes_refresh() {
        let cache = TokenCache {
            min_ttl: Duration::from_secs(1),
            fetch_backoff: Duration::from_millis(1),
            ..Default::default()
        };

        static COUNTER: AtomicU32 = AtomicU32::new(0);

        async fn get_token() -> Result<TemporaryToken<String>> {
            COUNTER.fetch_add(1, Ordering::SeqCst);
            Ok::<_, Error>(create_token(Some(Duration::from_millis(100))))
        }

        // Initial fetch
        let _ = cache.get_or_insert_with(get_token).await.unwrap();
        assert_eq!(COUNTER.load(Ordering::SeqCst), 1);

        // Should not fetch again since not expired and within fetch_backoff
        let _ = cache.get_or_insert_with(get_token).await.unwrap();
        assert_eq!(COUNTER.load(Ordering::SeqCst), 1);

        tokio::time::sleep(Duration::from_millis(2)).await;

        // Should fetch, since we've passed fetch_backoff
        let _ = cache.get_or_insert_with(get_token).await.unwrap();
        assert_eq!(COUNTER.load(Ordering::SeqCst), 2);
    }

    fn token(token: &str, ttl: Duration) -> TemporaryToken<String> {
        TemporaryToken {
            token: token.to_string(),
            expiry: Some(Instant::now() + ttl),
        }
    }

    /// Returns a cache containing the token "old", due an eager refresh
    fn refreshable_cache() -> TokenCache<String> {
        let cache = TokenCache::default();
        let ttl = cache.min_ttl + REFRESH_TTL / 2;
        let fetched_at = Instant::now() - REFRESH_TTL * 2;
        cache.cache.send_modify(|state| {
            state.last_attempt = fetched_at;
            state.entry = Some(CacheEntry {
                token: token("old", ttl),
                fetched_at,
            });
        });
        cache
    }

    /// Make the cached token unusable
    fn expire(cache: &TokenCache<String>) {
        cache.cache.send_modify(|state| {
            state.entry.as_mut().unwrap().token.expiry = Some(Instant::now());
        });
    }

    /// Panics when called, as opposed to when polled, as the latter would be caught by tokio
    fn unexpected_fetch() -> BoxFuture<'static, Result<TemporaryToken<String>>> {
        panic!("unexpected fetch")
    }

    fn unauthenticated() -> Error {
        Error::Unauthenticated {
            path: "path".to_string(),
            source: "failed".into(),
        }
    }

    /// Wait for the background refresh to complete
    async fn join_refresh(cache: &TokenCache<String>) {
        let mut changes = cache.cache.subscribe();
        changes.wait_for(|state| !state.in_progress).await.unwrap();
    }

    #[tokio::test]
    async fn test_eager_refresh() {
        let cache = refreshable_cache();
        let notify = Arc::new(Notify::new());

        let captured = Arc::clone(&notify);
        let fetch = || async move {
            captured.notified().await;
            Ok::<_, Error>(token("new", Duration::from_secs(3600)))
        };

        // Should return the cached token without waiting for the refresh
        assert_eq!(cache.get_or_insert_with(fetch).await.unwrap(), "old");

        // Should not start another refresh whilst one is in progress
        cache.cache.send_modify(|state| {
            state.last_attempt = state.entry.as_ref().unwrap().fetched_at;
        });
        let token = cache.get_or_insert_with(unexpected_fetch).await.unwrap();
        assert_eq!(token, "old");

        notify.notify_one();
        join_refresh(&cache).await;

        let token = cache.get_or_insert_with(unexpected_fetch).await.unwrap();
        assert_eq!(token, "new");
    }

    #[tokio::test]
    async fn test_expired_waits_for_refresh() {
        let cache = refreshable_cache();
        let notify = Arc::new(Notify::new());

        let captured = Arc::clone(&notify);
        let fetch = || async move {
            captured.notified().await;
            Ok::<_, Error>(token("new", Duration::from_secs(3600)))
        };
        assert_eq!(cache.get_or_insert_with(fetch).await.unwrap(), "old");
        expire(&cache);

        // A cancelled waiter should not cancel the refresh
        let wait = cache.get_or_insert_with(unexpected_fetch);
        let timeout = Duration::from_millis(10);
        tokio::time::timeout(timeout, wait).await.unwrap_err();

        let (a, b, _) = tokio::join!(
            cache.get_or_insert_with(unexpected_fetch),
            cache.get_or_insert_with(unexpected_fetch),
            async { notify.notify_one() }
        );
        assert_eq!(a.unwrap(), "new");
        assert_eq!(b.unwrap(), "new");
    }

    #[tokio::test]
    async fn test_failed_refresh() {
        let cache = refreshable_cache();
        let fail = || async { Err(unauthenticated()) };

        // Failure to refresh should not be returned to the caller, nor retried immediately
        assert_eq!(cache.get_or_insert_with(fail).await.unwrap(), "old");
        join_refresh(&cache).await;
        let token = cache.get_or_insert_with(unexpected_fetch).await.unwrap();
        assert_eq!(token, "old");

        // Once the token is no longer usable errors should be returned
        expire(&cache);
        cache.get_or_insert_with(fail).await.unwrap_err();
    }

    #[tokio::test]
    async fn test_drop_aborts_refresh() {
        let cache = refreshable_cache();
        let captured = Arc::new(());
        let weak = Arc::downgrade(&captured);

        let fetch = || async move {
            let _captured = captured;
            std::future::pending::<Result<TemporaryToken<String>>>().await
        };
        assert_eq!(cache.get_or_insert_with(fetch).await.unwrap(), "old");
        tokio::task::yield_now().await;
        assert!(weak.upgrade().is_some());

        drop(cache);
        tokio::time::timeout(Duration::from_secs(5), async {
            while weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn test_without_runtime() {
        let cache = refreshable_cache();
        let fetch = || async { Ok(token("new", Duration::from_secs(3600))) };

        futures_executor::block_on(async {
            // Should not eagerly refresh, as there is nothing to spawn it onto
            let token = cache.get_or_insert_with(unexpected_fetch).await.unwrap();
            assert_eq!(token, "old");

            // Should still fetch a new token once the cached one is no longer usable
            expire(&cache);
            assert_eq!(cache.get_or_insert_with(fetch).await.unwrap(), "new");
            let token = cache.get_or_insert_with(unexpected_fetch).await.unwrap();
            assert_eq!(token, "new");
        })
    }

    #[tokio::test]
    async fn test_paused_callers() {
        let cache = TokenCache::default();
        let notify = Arc::new(Notify::new());

        let captured = Arc::clone(&notify);
        let mut first = Box::pin(cache.get_or_insert_with(|| async move {
            captured.notified().await;
            Ok(token("new", Duration::from_secs(3600)))
        }));
        let mut second = Box::pin(cache.get_or_insert_with(unexpected_fetch));

        // Poll both the caller that started the fetch, and one waiting on it, and then stop
        assert!(first.as_mut().now_or_never().is_none());
        assert!(second.as_mut().now_or_never().is_none());
        notify.notify_one();

        // Neither should prevent another caller from obtaining a token
        let third = cache.get_or_insert_with(unexpected_fetch);
        let third = tokio::time::timeout(Duration::from_secs(5), third).await;
        assert_eq!(third.unwrap().unwrap(), "new");

        assert_eq!(first.await.unwrap(), "new");
        assert_eq!(second.await.unwrap(), "new");
    }

    #[tokio::test]
    async fn test_dropped_caller() {
        let cache = TokenCache::default();
        let fetch = || async {
            tokio::task::yield_now().await;
            Ok(token("new", Duration::from_secs(3600)))
        };

        // The fetch should continue even if the caller that started it is dropped
        assert!(cache.get_or_insert_with(fetch).now_or_never().is_none());
        let token = cache.get_or_insert_with(unexpected_fetch).await.unwrap();
        assert_eq!(token, "new");
    }

    #[tokio::test]
    async fn test_failed_fetch() {
        let cache = TokenCache::default();
        let fail = || async {
            tokio::task::yield_now().await;
            Err(unauthenticated())
        };
        let panics = || async {
            tokio::task::yield_now().await;
            panic!("expected panic")
        };
        let fetch = || async { Ok(token("new", Duration::from_secs(3600))) };

        // Only the caller that started a fetch should see it fail, with others retrying
        let (a, b, c) = tokio::join!(
            cache.get_or_insert_with(fail),
            cache.get_or_insert_with(panics),
            cache.get_or_insert_with(fetch),
        );
        assert!(matches!(a.unwrap_err(), Error::Unauthenticated { .. }));
        assert!(matches!(b.unwrap_err(), Error::JoinError { .. }));
        assert_eq!(c.unwrap(), "new");
    }

    #[test]
    fn test_runtime_shutdown() {
        let runtime = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
        };
        let (a, b) = (runtime(), runtime());
        let cache = TokenCache::default();

        // Start a fetch on one runtime, and wait on it from another
        let first = a.block_on(async {
            cache
                .get_or_insert_with(std::future::pending::<Result<TemporaryToken<String>>>)
                .now_or_never()
        });
        assert!(first.is_none());

        let fetch = || async { Ok(token("new", Duration::from_secs(3600))) };
        let mut second = Box::pin(cache.get_or_insert_with(fetch));
        assert!(
            b.block_on(async { second.as_mut().now_or_never() })
                .is_none()
        );

        // If the first runtime is shut down, the second should fetch the token itself
        drop(a);
        let second =
            b.block_on(async { tokio::time::timeout(Duration::from_secs(5), second).await });
        assert_eq!(second.unwrap().unwrap(), "new");
    }

    #[test]
    fn test_spawn_after_shutdown() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        drop(runtime);

        // Spawning drops the fetch inline, which should not deadlock
        let cache = TokenCache::default();
        let fetch = || async { Ok(token("new", Duration::from_secs(3600))) };
        let guard = handle.enter();
        let result = futures_executor::block_on(cache.get_or_insert_with(fetch));
        assert!(matches!(result.unwrap_err(), Error::JoinError { .. }));
        drop(guard);

        // Should not leave the fetch marked as in progress
        let result = futures_executor::block_on(cache.get_or_insert_with(fetch));
        assert_eq!(result.unwrap(), "new");
    }

    #[tokio::test]
    async fn test_racing_callers() {
        let cache = TokenCache::default();
        let count = AtomicU32::new(0);
        let fetch = || {
            count.fetch_add(1, Ordering::SeqCst);
            async {
                tokio::task::yield_now().await;
                Ok(token("new", Duration::from_secs(3600)))
            }
        };

        // Only one of the callers should perform a fetch
        let callers = (0..10).map(|_| cache.get_or_insert_with(fetch));
        for token in futures_util::future::join_all(callers).await {
            assert_eq!(token.unwrap(), "new");
        }
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }
}
