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
use quickwit_common::uri::Uri;
use quickwit_config::{S3StorageConfig, StorageBackend};
use tokio::sync::OnceCell;

use super::s3_compatible_storage::create_s3_client;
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
    // This is technically an unbounded cache, the bound is the number of indexes that have existed
    // since node start, which should be low enough this isn't catastrophic.
    storage_cache: Mutex<HashMap<Uri, Arc<DebouncedStorage<S3CompatibleObjectStorage>>>>,
}

impl S3CompatibleObjectStorageFactory {
    /// Creates a new S3-compatible storage factory.
    pub fn new(storage_config: S3StorageConfig) -> Self {
        Self {
            storage_config,
            s3_client: OnceCell::new(),
            storage_cache: Mutex::new(HashMap::new()),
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
            .entry(uri.clone())
            .or_insert_with(|| Arc::new(DebouncedStorage::new(storage)))
            .clone();
        Ok(storage)
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    #[tokio::test]
    async fn test_s3_factory_caches_debounced_storage_per_uri() {
        let s3_client = S3Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version_latest()
                .build(),
        );
        let factory = S3CompatibleObjectStorageFactory {
            storage_config: S3StorageConfig::default(),
            s3_client: OnceCell::from(s3_client),
            storage_cache: Mutex::new(HashMap::new()),
        };

        let uri_a = Uri::from_str("s3://bucket/index-a").unwrap();
        let uri_b = Uri::from_str("s3://bucket/index-b").unwrap();

        let storage_a1 = factory.resolve(&uri_a).await.unwrap();
        let storage_a2 = factory.resolve(&uri_a).await.unwrap();
        let storage_b = factory.resolve(&uri_b).await.unwrap();

        assert!(Arc::ptr_eq(&storage_a1, &storage_a2));
        assert!(!Arc::ptr_eq(&storage_a1, &storage_b));
    }
}
