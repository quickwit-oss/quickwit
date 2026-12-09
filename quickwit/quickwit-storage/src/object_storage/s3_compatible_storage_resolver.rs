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

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use aws_sdk_s3::Client as S3Client;
use lru::LruCache;
use quickwit_common::uri::Uri;
use quickwit_config::{S3StorageConfig, StorageBackend};
use tokio::sync::OnceCell;

use super::s3_compatible_storage::create_s3_client;
use crate::storage_factory::STORAGE_CACHE_CAPACITY;
use crate::{
    DebouncedStorage, S3CompatibleObjectStorage, Storage, StorageFactory, StorageResolverError,
};

/// S3 compatible object storage resolver.
pub struct S3CompatibleObjectStorageFactory {
    storage_config: S3StorageConfig,
    // we cache the S3Client so we don't rebuild one every time we build a new Storage (for
    // every search query).
    // We don't build it in advance because we don't know if this factory is one that will
    // end up being used, or if something like azure, gcs, or even local files, will be used
    // instead.
    s3_client: OnceCell<S3Client>,
    // Bounded LRU cache of per-URI `DebouncedStorage` instances so concurrent requests targeting
    // the same S3 URI share a debouncer without retaining unbounded entries for transient
    // prefixes.
    storage_cache: Mutex<LruCache<Uri, Arc<DebouncedStorage<S3CompatibleObjectStorage>>>>,
}

impl S3CompatibleObjectStorageFactory {
    /// Creates a new S3-compatible storage factory.
    pub fn new(storage_config: S3StorageConfig) -> Self {
        Self {
            storage_config,
            s3_client: OnceCell::new(),
            storage_cache: Mutex::new(LruCache::new(STORAGE_CACHE_CAPACITY)),
        }
    }
}

#[async_trait]
impl StorageFactory for S3CompatibleObjectStorageFactory {
    fn backend(&self) -> StorageBackend {
        StorageBackend::S3
    }

    async fn resolve(&self, uri: &Uri) -> Result<Arc<dyn Storage>, StorageResolverError> {
        if let Some(storage) = self
            .storage_cache
            .lock()
            .expect("lock poisoned")
            .get(uri)
            .cloned()
        {
            return Ok(storage);
        }
        let s3_client = self
            .s3_client
            .get_or_init(|| create_s3_client(&self.storage_config))
            .await
            .clone();
        let storage =
            S3CompatibleObjectStorage::from_uri_and_client(&self.storage_config, uri, s3_client)
                .await?;
        let storage = self
            .storage_cache
            .lock()
            .expect("lock poisoned")
            .get_or_insert(uri.clone(), || Arc::new(DebouncedStorage::new(storage)))
            .clone();
        Ok(storage)
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    fn test_factory() -> S3CompatibleObjectStorageFactory {
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version_latest()
                .build(),
        );
        S3CompatibleObjectStorageFactory {
            storage_config: S3StorageConfig::default(),
            s3_client: OnceCell::from(s3_client),
            storage_cache: Mutex::new(LruCache::new(STORAGE_CACHE_CAPACITY)),
        }
    }

    #[tokio::test]
    async fn test_s3_factory_caches_debounced_storage_per_uri() {
        let factory = test_factory();

        let uri_a = Uri::from_str("s3://bucket/index-a").unwrap();
        let uri_b = Uri::from_str("s3://bucket/index-b").unwrap();

        let storage_a1 = factory.resolve(&uri_a).await.unwrap();
        let storage_a2 = factory.resolve(&uri_a).await.unwrap();
        let storage_b = factory.resolve(&uri_b).await.unwrap();

        assert!(Arc::ptr_eq(&storage_a1, &storage_a2));
        assert!(!Arc::ptr_eq(&storage_a1, &storage_b));
    }

    #[tokio::test]
    async fn test_s3_factory_lru_evicts_oldest_uri() {
        let factory = test_factory();

        let first_uri = Uri::from_str("s3://bucket/index-0").unwrap();
        let first_storage = factory.resolve(&first_uri).await.unwrap();

        for i in 1..=STORAGE_CACHE_CAPACITY.get() {
            let uri = Uri::from_str(&format!("s3://bucket/index-{i}")).unwrap();
            factory.resolve(&uri).await.unwrap();
        }
        assert_eq!(
            factory.storage_cache.lock().unwrap().len(),
            STORAGE_CACHE_CAPACITY.get()
        );

        let re_resolved = factory.resolve(&first_uri).await.unwrap();
        assert!(!Arc::ptr_eq(&first_storage, &re_resolved));
    }
}
