// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Fault injection decorators and deterministic I/O counters for object storage.
//!
//! Hidden contract:
//! - Every fault decision is drawn from a seeded [`SimRng`] owned by [`FaultController`], never
//!   thread-local OS entropy.
//! - [`StorageIoStats`] counts every call reaching object storage (below caches), giving PR gates a
//!   hardware-independent regression metric for S3 GET counts and bytes downloaded.

use std::ops::Range;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use futures::{StreamExt, stream};
use quickwit_common::uri::Uri;
use quickwit_config::StorageBackend;
use quickwit_storage::{
    BulkDeleteError, ListObjectsStream, OwnedBytes, PutPayload, SendableAsync, Storage,
    StorageErrorKind, StorageFactory, StorageResolverError, StorageResult,
};
use rand::RngExt;
use tokio::io::AsyncRead;

use crate::env::{SimClock, SimRng, SimSeed};

/// Configurable fault probabilities and latency bounds applied to a backend.
#[derive(Clone, Debug, Default)]
pub struct FaultProfile {
    /// When `true`, every operation fails immediately as a simulated outage.
    pub unavailable: bool,
    /// Probability in `[0.0, 1.0]` of injecting a transient I/O or RPC error.
    pub error_rate: f64,
    /// Probability in `[0.0, 1.0]` of injecting a timeout error.
    pub timeout_rate: f64,
    /// Minimum artificial latency added to each operation.
    pub min_latency: Duration,
    /// Maximum artificial latency added to each operation.
    pub max_latency: Duration,
}

/// Outcome decided by [`FaultController::decide`] before executing a backend call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FaultDecision {
    /// Proceed with the operation after sleeping for `latency`.
    Proceed {
        /// Simulated backend latency.
        latency: Duration,
    },
    /// Fail with a transient internal/unavailable error after `latency`.
    InjectTransientError {
        /// Latency elapsed before the error is surfaced.
        latency: Duration,
    },
    /// Fail with a timeout error after `latency`.
    InjectTimeout {
        /// Latency elapsed before timing out.
        latency: Duration,
    },
}

/// Deterministic I/O counters tracked across all simulated storage operations.
#[derive(Debug, Default)]
pub struct StorageIoStats {
    get_requests: AtomicU64,
    get_bytes: AtomicU64,
    put_requests: AtomicU64,
    put_bytes: AtomicU64,
    delete_requests: AtomicU64,
    list_requests: AtomicU64,
    injected_faults: AtomicU64,
}

/// Point-in-time copy of [`StorageIoStats`] suitable for assertions and diffing.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StorageIoStatsSnapshot {
    /// Total read calls (`get_slice`, `get_all`, `copy_to`, etc.).
    pub get_requests: u64,
    /// Total bytes read from simulated object storage.
    pub get_bytes: u64,
    /// Total `put` calls.
    pub put_requests: u64,
    /// Total bytes written to simulated object storage.
    pub put_bytes: u64,
    /// Total `delete` / `bulk_delete` calls.
    pub delete_requests: u64,
    /// Total `list` calls.
    pub list_requests: u64,
    /// Total faults injected by the controller.
    pub injected_faults: u64,
}

impl StorageIoStats {
    /// Records a completed read of `num_bytes`.
    pub fn record_get(&self, num_bytes: u64) {
        self.get_requests.fetch_add(1, Ordering::Relaxed);
        self.get_bytes.fetch_add(num_bytes, Ordering::Relaxed);
    }

    /// Records a completed write of `num_bytes`.
    pub fn record_put(&self, num_bytes: u64) {
        self.put_requests.fetch_add(1, Ordering::Relaxed);
        self.put_bytes.fetch_add(num_bytes, Ordering::Relaxed);
    }

    /// Records a delete operation.
    pub fn record_delete(&self) {
        self.delete_requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a list operation.
    pub fn record_list(&self) {
        self.list_requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Records an injected fault.
    pub fn record_injected_fault(&self) {
        self.injected_faults.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns a consistent snapshot of all counters.
    pub fn snapshot(&self) -> StorageIoStatsSnapshot {
        StorageIoStatsSnapshot {
            get_requests: self.get_requests.load(Ordering::Relaxed),
            get_bytes: self.get_bytes.load(Ordering::Relaxed),
            put_requests: self.put_requests.load(Ordering::Relaxed),
            put_bytes: self.put_bytes.load(Ordering::Relaxed),
            delete_requests: self.delete_requests.load(Ordering::Relaxed),
            list_requests: self.list_requests.load(Ordering::Relaxed),
            injected_faults: self.injected_faults.load(Ordering::Relaxed),
        }
    }
}

/// Shared handle allowing a [`crate::Nemesis`] to mutate fault profiles at runtime
/// and an [`crate::Oracle`] to inspect deterministic I/O counters.
#[derive(Clone, Debug)]
pub struct FaultController {
    profile: Arc<RwLock<FaultProfile>>,
    rng: SimRng,
    stats: Arc<StorageIoStats>,
}

impl FaultController {
    /// Creates a controller with a clean (zero-fault) profile and a seeded RNG.
    pub fn new(seed: SimSeed) -> Self {
        Self {
            profile: Arc::new(RwLock::new(FaultProfile::default())),
            rng: SimRng::from_seed(seed),
            stats: Arc::new(StorageIoStats::default()),
        }
    }

    /// Replaces the active [`FaultProfile`].
    pub fn set_profile(&self, new_profile: FaultProfile) {
        let mut guard = self.profile.write().expect("FaultProfile lock poisoned");
        *guard = new_profile;
    }

    /// Returns a copy of the active [`FaultProfile`].
    pub fn profile(&self) -> FaultProfile {
        self.profile
            .read()
            .expect("FaultProfile lock poisoned")
            .clone()
    }

    /// Convenience helper for toggling a full outage on or off.
    pub fn set_unavailable(&self, unavailable: bool) {
        let mut guard = self.profile.write().expect("FaultProfile lock poisoned");
        guard.unavailable = unavailable;
    }

    /// Returns the shared I/O statistics handle.
    pub fn stats(&self) -> Arc<StorageIoStats> {
        Arc::clone(&self.stats)
    }

    /// Samples a deterministic [`FaultDecision`] for the next operation.
    pub fn decide(&self) -> FaultDecision {
        let profile = self.profile();
        let latency = self.sample_latency(&profile);
        if profile.unavailable {
            self.stats.record_injected_fault();
            return FaultDecision::InjectTransientError { latency };
        }
        let roll: f64 = self.rng.with_rng(|rng| rng.random::<f64>());
        if roll < profile.timeout_rate {
            self.stats.record_injected_fault();
            return FaultDecision::InjectTimeout { latency };
        }
        if roll < profile.timeout_rate + profile.error_rate {
            self.stats.record_injected_fault();
            return FaultDecision::InjectTransientError { latency };
        }
        FaultDecision::Proceed { latency }
    }

    fn sample_latency(&self, profile: &FaultProfile) -> Duration {
        if profile.max_latency <= profile.min_latency {
            return profile.min_latency;
        }
        let min_micros = profile.min_latency.as_micros() as u64;
        let max_micros = profile.max_latency.as_micros() as u64;
        let sampled_micros = self
            .rng
            .with_rng(|rng| rng.random_range(min_micros..=max_micros));
        Duration::from_micros(sampled_micros)
    }
}

/// Fault-injecting and I/O-counting decorator around any [`Storage`] implementation.
#[derive(Debug)]
pub struct FaultyStorage {
    inner: Arc<dyn Storage>,
    controller: FaultController,
    clock: Arc<dyn SimClock>,
}

impl FaultyStorage {
    /// Wraps `inner` with fault injection driven by `controller` and `clock`.
    pub fn new(
        inner: Arc<dyn Storage>,
        controller: FaultController,
        clock: Arc<dyn SimClock>,
    ) -> Self {
        Self {
            inner,
            controller,
            clock,
        }
    }

    /// Returns the wrapped [`Storage`] instance (for oracle inspection bypassing faults).
    pub fn inner(&self) -> &Arc<dyn Storage> {
        &self.inner
    }

    /// Returns the [`FaultController`] governing this storage wrapper.
    pub fn controller(&self) -> &FaultController {
        &self.controller
    }

    /// Returns the [`SimClock`] used to sleep for simulated latency.
    pub fn clock(&self) -> &Arc<dyn SimClock> {
        &self.clock
    }

    async fn apply_fault(&self, operation: &'static str) -> StorageResult<()> {
        match self.controller.decide() {
            FaultDecision::Proceed { latency } => {
                if !latency.is_zero() {
                    self.clock.sleep(latency).await;
                }
                Ok(())
            }
            FaultDecision::InjectTransientError { latency } => {
                if !latency.is_zero() {
                    self.clock.sleep(latency).await;
                }
                Err(StorageErrorKind::Service.with_error(anyhow::anyhow!(
                    "simulated transient error on `{operation}`"
                )))
            }
            FaultDecision::InjectTimeout { latency } => {
                if !latency.is_zero() {
                    self.clock.sleep(latency).await;
                }
                Err(StorageErrorKind::Timeout
                    .with_error(anyhow::anyhow!("simulated timeout on `{operation}`")))
            }
        }
    }
}

#[async_trait]
impl Storage for FaultyStorage {
    async fn check_connectivity(&self) -> anyhow::Result<()> {
        self.apply_fault("check_connectivity").await?;
        self.inner.check_connectivity().await
    }

    async fn put(&self, path: &Path, payload: Box<dyn PutPayload>) -> StorageResult<()> {
        let num_bytes = payload.len();
        self.apply_fault("put").await?;
        self.inner.put(path, payload).await?;
        self.controller.stats().record_put(num_bytes);
        Ok(())
    }

    fn copy_to<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        path: &'life1 Path,
        output: &'life2 mut dyn SendableAsync,
    ) -> Pin<Box<dyn std::future::Future<Output = StorageResult<()>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.apply_fault("copy_to").await?;
            self.inner.copy_to(path, output).await?;
            let num_bytes = self.inner.file_num_bytes(path).await.unwrap_or(0);
            self.controller.stats().record_get(num_bytes);
            Ok(())
        })
    }

    async fn get_slice(&self, path: &Path, range: Range<usize>) -> StorageResult<OwnedBytes> {
        self.apply_fault("get_slice").await?;
        let bytes = self.inner.get_slice(path, range).await?;
        self.controller.stats().record_get(bytes.len() as u64);
        Ok(bytes)
    }

    async fn get_slice_into(
        &self,
        path: &Path,
        range: Range<usize>,
        buf: &mut [u8],
    ) -> StorageResult<()> {
        let num_bytes = range.len() as u64;
        self.apply_fault("get_slice_into").await?;
        self.inner.get_slice_into(path, range, buf).await?;
        self.controller.stats().record_get(num_bytes);
        Ok(())
    }

    async fn get_slice_stream(
        &self,
        path: &Path,
        range: Range<usize>,
    ) -> StorageResult<Box<dyn AsyncRead + Send + Unpin>> {
        let expected_bytes = range.len() as u64;
        self.apply_fault("get_slice_stream").await?;
        let stream_reader = self.inner.get_slice_stream(path, range).await?;
        self.controller.stats().record_get(expected_bytes);
        Ok(stream_reader)
    }

    async fn get_all(&self, path: &Path) -> StorageResult<OwnedBytes> {
        self.apply_fault("get_all").await?;
        let bytes = self.inner.get_all(path).await?;
        self.controller.stats().record_get(bytes.len() as u64);
        Ok(bytes)
    }

    async fn delete(&self, path: &Path) -> StorageResult<()> {
        self.apply_fault("delete").await?;
        self.inner.delete(path).await?;
        self.controller.stats().record_delete();
        Ok(())
    }

    async fn bulk_delete<'a>(&self, paths: &[&'a Path]) -> Result<(), BulkDeleteError> {
        if let Err(storage_error) = self.apply_fault("bulk_delete").await {
            return Err(BulkDeleteError {
                error: Some(storage_error),
                ..Default::default()
            });
        }
        self.inner.bulk_delete(paths).await?;
        self.controller.stats().record_delete();
        Ok(())
    }

    fn list(&self, prefix: &Path) -> ListObjectsStream {
        match self.controller.decide() {
            FaultDecision::Proceed { .. } => {
                self.controller.stats().record_list();
                self.inner.list(prefix)
            }
            FaultDecision::InjectTransientError { .. } => {
                let err = StorageErrorKind::Service
                    .with_error(anyhow::anyhow!("simulated transient error on `list`"));
                stream::once(async move { Err(err) }).boxed()
            }
            FaultDecision::InjectTimeout { .. } => {
                let err = StorageErrorKind::Timeout
                    .with_error(anyhow::anyhow!("simulated timeout on `list`"));
                stream::once(async move { Err(err) }).boxed()
            }
        }
    }

    async fn file_num_bytes(&self, path: &Path) -> StorageResult<u64> {
        self.apply_fault("file_num_bytes").await?;
        self.inner.file_num_bytes(path).await
    }

    fn uri(&self) -> &Uri {
        self.inner.uri()
    }
}

/// [`StorageFactory`] adapter that registers [`FaultyStorage`] into
/// `StorageResolver::builder().register(...)`.
pub struct FaultyStorageFactory {
    inner: Box<dyn StorageFactory>,
    controller: FaultController,
    clock: Arc<dyn SimClock>,
}

impl FaultyStorageFactory {
    /// Wraps an existing [`StorageFactory`] (for example `RamStorageFactory`).
    pub fn new(
        inner: Box<dyn StorageFactory>,
        controller: FaultController,
        clock: Arc<dyn SimClock>,
    ) -> Self {
        Self {
            inner,
            controller,
            clock,
        }
    }
}

#[async_trait]
impl StorageFactory for FaultyStorageFactory {
    fn backend(&self) -> StorageBackend {
        self.inner.backend()
    }

    async fn resolve(&self, uri: &Uri) -> Result<Arc<dyn Storage>, StorageResolverError> {
        let storage = self.inner.resolve(uri).await?;
        let wrapped = FaultyStorage::new(storage, self.controller.clone(), Arc::clone(&self.clock));
        Ok(Arc::new(wrapped))
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;
    use std::time::{Duration, Instant, SystemTime};

    use async_trait::async_trait;
    use quickwit_storage::{RamStorage, Storage, StorageErrorKind};

    use super::*;

    #[derive(Debug)]
    struct InstantClock;

    #[async_trait]
    impl SimClock for InstantClock {
        fn now_instant(&self) -> Instant {
            Instant::now()
        }

        fn now_system(&self) -> SystemTime {
            SystemTime::now()
        }

        async fn sleep(&self, _duration: Duration) {}
    }

    #[tokio::test]
    async fn test_faulty_storage_counters_and_outage() {
        let ram = Arc::new(RamStorage::default());
        let controller = FaultController::new(SimSeed(42));
        let storage = FaultyStorage::new(ram, controller.clone(), Arc::new(InstantClock));

        storage
            .put(Path::new("split-1"), Box::new(b"hello-world".to_vec()))
            .await
            .unwrap();
        let data = storage.get_all(Path::new("split-1")).await.unwrap();
        assert_eq!(data.as_slice(), b"hello-world");

        let stats = controller.stats().snapshot();
        assert_eq!(stats.put_requests, 1);
        assert_eq!(stats.put_bytes, 11);
        assert_eq!(stats.get_requests, 1);
        assert_eq!(stats.get_bytes, 11);
        assert_eq!(stats.injected_faults, 0);

        controller.set_unavailable(true);
        let err = storage.get_all(Path::new("split-1")).await.unwrap_err();
        assert_eq!(err.kind(), StorageErrorKind::Service);
        assert_eq!(controller.stats().snapshot().injected_faults, 1);
    }

    #[test]
    fn test_fault_controller_is_deterministic_for_seed() {
        let profile = FaultProfile {
            unavailable: false,
            error_rate: 0.3,
            timeout_rate: 0.2,
            min_latency: Duration::from_millis(1),
            max_latency: Duration::from_millis(20),
        };
        let controller_a = FaultController::new(SimSeed(1337));
        let controller_b = FaultController::new(SimSeed(1337));
        controller_a.set_profile(profile.clone());
        controller_b.set_profile(profile);

        let decisions_a: Vec<FaultDecision> = (0..50).map(|_| controller_a.decide()).collect();
        let decisions_b: Vec<FaultDecision> = (0..50).map(|_| controller_b.decide()).collect();
        assert_eq!(decisions_a, decisions_b);
    }
}
