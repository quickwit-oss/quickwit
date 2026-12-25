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

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use aws_sdk_s3::Client as S3Client;
use lru::LruCache;
use quickwit_common::uri::Uri;
use quickwit_config::{S3StorageConfig, StorageBackend};
use tokio::sync::OnceCell;

use super::s3_compatible_storage::{create_s3_client, parse_s3_uri};
use crate::storage_factory::STORAGE_CACHE_CAPACITY;
use crate::{
    DebouncedStorage, S3CompatibleObjectStorage, Storage, StorageFactory, StorageResolverError,
};

/// S3 compatible object storage resolver.
pub struct S3CompatibleObjectStorageFactory {
    default_backend: LazyS3Client,
    // Backends for the buckets listed under `storage.s3.buckets`, keyed by bucket name.
    bucket_backends: HashMap<String, LazyS3Client>,
}

struct LazyS3Client {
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

impl LazyS3Client {
    fn new(storage_config: S3StorageConfig) -> Self {
        Self {
            storage_config,
            s3_client: OnceCell::new(),
            storage_cache: Mutex::new(LruCache::new(STORAGE_CACHE_CAPACITY)),
        }
    }
}

impl S3CompatibleObjectStorageFactory {
    /// Creates a new S3-compatible storage factory.
    pub fn new(mut storage_config: S3StorageConfig) -> Self {
        let bucket_backends = storage_config
            .bucket_configs()
            .map(|(bucket, bucket_config)| (bucket.to_string(), LazyS3Client::new(bucket_config)))
            .collect();
        storage_config.buckets.clear();
        Self {
            default_backend: LazyS3Client::new(storage_config),
            bucket_backends,
        }
    }

    /// Returns the backend serving `uri`: the `storage.s3.buckets.<bucket>` entry whose key
    /// exactly matches the URI's bucket, or the primary backend otherwise.
    fn backend_for_uri(&self, uri: &Uri) -> &LazyS3Client {
        if self.bucket_backends.is_empty() {
            return &self.default_backend;
        }
        parse_s3_uri(uri)
            .and_then(|(bucket, _prefix)| self.bucket_backends.get(&bucket))
            .unwrap_or(&self.default_backend)
    }
}

#[async_trait]
impl StorageFactory for S3CompatibleObjectStorageFactory {
    fn backend(&self) -> StorageBackend {
        StorageBackend::S3
    }

    async fn resolve(&self, uri: &Uri) -> Result<Arc<dyn Storage>, StorageResolverError> {
        let backend = self.backend_for_uri(uri);
        if let Some(storage) = backend
            .storage_cache
            .lock()
            .expect("lock poisoned")
            .get(uri)
            .cloned()
        {
            return Ok(storage);
        }
        let s3_client = backend
            .s3_client
            .get_or_init(|| create_s3_client(&backend.storage_config))
            .await
            .clone();
        let storage =
            S3CompatibleObjectStorage::from_uri_and_client(&backend.storage_config, uri, s3_client)
                .await?;
        let storage = backend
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
    use std::collections::BTreeMap;
    use std::str::FromStr;

    use super::*;

    fn test_factory() -> S3CompatibleObjectStorageFactory {
        S3CompatibleObjectStorageFactory {
            default_backend: test_backend(S3StorageConfig::default()),
            bucket_backends: HashMap::new(),
        }
    }

    fn test_backend(storage_config: S3StorageConfig) -> LazyS3Client {
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version_latest()
                .build(),
        );
        LazyS3Client {
            storage_config,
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
            factory.default_backend.storage_cache.lock().unwrap().len(),
            STORAGE_CACHE_CAPACITY.get()
        );

        let re_resolved = factory.resolve(&first_uri).await.unwrap();
        assert!(!Arc::ptr_eq(&first_storage, &re_resolved));
    }

    #[tokio::test]
    async fn test_s3_factory_caches_storage_in_the_routed_backend() {
        let mut factory = test_factory();
        factory.bucket_backends.insert(
            "logs-bucket-eu".to_string(),
            test_backend(bucket_config("https://eu.example.com")),
        );
        let cache_len = |backend: &LazyS3Client| backend.storage_cache.lock().unwrap().len();

        let bucket_uri = Uri::from_str("s3://logs-bucket-eu/index-a").unwrap();
        let bucket_storage1 = factory.resolve(&bucket_uri).await.unwrap();
        let bucket_storage2 = factory.resolve(&bucket_uri).await.unwrap();
        assert!(Arc::ptr_eq(&bucket_storage1, &bucket_storage2));
        assert_eq!(cache_len(&factory.bucket_backends["logs-bucket-eu"]), 1);
        assert_eq!(cache_len(&factory.default_backend), 0);

        let default_uri = Uri::from_str("s3://other-bucket/index-a").unwrap();
        factory.resolve(&default_uri).await.unwrap();
        assert_eq!(cache_len(&factory.bucket_backends["logs-bucket-eu"]), 1);
        assert_eq!(cache_len(&factory.default_backend), 1);
    }

    fn bucket_config(endpoint: &str) -> S3StorageConfig {
        S3StorageConfig {
            endpoint: Some(endpoint.to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn test_s3_factory_routes_by_exact_bucket_name() {
        let storage_config = S3StorageConfig {
            endpoint: Some("https://primary.example.com".to_string()),
            buckets: BTreeMap::from([
                (
                    "logs-bucket-eu".to_string(),
                    bucket_config("https://eu.example.com"),
                ),
                (
                    "my.dotted.bucket".to_string(),
                    bucket_config("https://dotted.example.com"),
                ),
            ]),
            ..Default::default()
        };
        let factory = S3CompatibleObjectStorageFactory::new(storage_config);
        assert!(factory.default_backend.storage_config.buckets.is_empty());

        let endpoint_for = |uri: &'static str| -> (Option<String>, bool) {
            let backend = factory.backend_for_uri(&Uri::for_test(uri));
            (
                backend.storage_config.endpoint.clone(),
                backend.storage_config.is_bucket_config,
            )
        };
        assert_eq!(
            endpoint_for("s3://logs-bucket-eu/indexes/logs"),
            (Some("https://eu.example.com".to_string()), true)
        );
        assert_eq!(
            endpoint_for("s3://logs-bucket-eu"),
            (Some("https://eu.example.com".to_string()), true)
        );
        assert_eq!(
            endpoint_for("s3://my.dotted.bucket/indexes"),
            (Some("https://dotted.example.com".to_string()), true)
        );
        assert_eq!(
            endpoint_for("s3://logs-bucket-eu-2/indexes"),
            (Some("https://primary.example.com".to_string()), false)
        );
        assert_eq!(
            endpoint_for("s3://other-bucket/indexes"),
            (Some("https://primary.example.com".to_string()), false)
        );
    }
}
