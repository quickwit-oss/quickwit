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
use std::sync::Arc;
use std::time::{Duration, Instant};

use quickwit_config::{IndexConfig, build_doc_mapper};
use quickwit_indexing::merge_policy::{MergePolicy, merge_policy_from_settings};
use quickwit_metastore::{IndexMetadataResponseExt, SplitMaturity, SplitMetadata};
use quickwit_metrics::{counter, label_values};
use quickwit_proto::metastore::{IndexMetadataRequest, MetastoreService, MetastoreServiceClient};
use quickwit_proto::types::{DocMappingUid, IndexUid};
use tracing::error;

use crate::planner::metrics::{METASTORE_ERRORS, OPERATION};

const MAX_UNKNOWN_DOC_MAPPING_UIDS: usize = 1024;
pub(crate) const UNKNOWN_DOC_MAPPING_RETRY_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug)]
struct CachedDocMapping {
    doc_mapping_json: String,
    search_settings_json: String,
}

/// Everything the planner needs to know about a single index.
#[derive(Debug)]
pub struct IndexEntry {
    config: IndexConfig,
    merge_policy: Arc<dyn MergePolicy>,
    doc_mappings: HashMap<DocMappingUid, CachedDocMapping>,
    unknown_doc_mapping_uids: HashMap<DocMappingUid, Instant>,
}

impl IndexEntry {
    pub fn is_split_mature(&self, split: &SplitMetadata) -> bool {
        matches!(
            self.merge_policy
                .split_maturity(split.num_docs, split.num_merge_ops),
            SplitMaturity::Mature
        )
    }

    pub fn merge_policy(&self) -> &dyn MergePolicy {
        &*self.merge_policy
    }

    pub fn has_doc_mapping(&self, doc_mapping_uid: &DocMappingUid) -> bool {
        self.doc_mappings.contains_key(doc_mapping_uid)
    }

    pub fn doc_mapping_json_for(&self, doc_mapping_uid: &DocMappingUid) -> Option<String> {
        self.doc_mappings
            .get(doc_mapping_uid)
            .map(|cached| cached.doc_mapping_json.clone())
    }

    pub fn search_settings_json_for(&self, doc_mapping_uid: &DocMappingUid) -> Option<String> {
        self.doc_mappings
            .get(doc_mapping_uid)
            .map(|cached| cached.search_settings_json.clone())
    }

    pub fn indexing_settings_json(&self) -> String {
        serde_json::to_string(&self.config.indexing_settings)
            .expect("indexing settings serialization should not fail")
    }

    pub fn retention_policy_json(&self) -> String {
        match &self.config.retention_policy_opt {
            Some(policy) => serde_json::to_string(policy)
                .expect("retention policy serialization should not fail"),
            None => String::new(),
        }
    }

    pub fn index_storage_uri(&self) -> String {
        self.config.index_uri.to_string()
    }
}

/// Caches per-index configuration, merge policies, and doc mappers.
/// Fetches from the metastore on demand. All accessors panic if called
/// for an index that hasn't been loaded.
#[derive(Debug)]
pub struct IndexConfigMetastore {
    indexes: HashMap<IndexUid, IndexEntry>,
    metastore_client: MetastoreServiceClient,
}

impl IndexConfigMetastore {
    pub fn new(metastore_client: MetastoreServiceClient) -> Self {
        IndexConfigMetastore {
            indexes: HashMap::new(),
            metastore_client,
        }
    }

    /// Fetches an index config from the metastore and builds the derived
    /// artifacts.
    async fn fetch_index_config(
        &mut self,
        index_uid: &IndexUid,
        doc_mapping_uid: &DocMappingUid,
        now: Instant,
    ) -> anyhow::Result<()> {
        let response = self
            .metastore_client
            .index_metadata(IndexMetadataRequest {
                index_uid: Some(index_uid.clone()),
                index_id: None,
            })
            .await
            .inspect_err(|error| {
                error!(%error, "failed to get index metadata from metastore");
                let labels = label_values!(OPERATION => "index_metadata");
                counter!(parent: METASTORE_ERRORS, labels: [labels]).inc();
            })?;

        let index_metadata = response.deserialize_index_metadata()?;

        let _doc_mapper = build_doc_mapper(
            &index_metadata.index_config.doc_mapping,
            &index_metadata.index_config.search_settings,
        )?;
        let merge_policy =
            merge_policy_from_settings(&index_metadata.index_config.indexing_settings);
        let fetched_uid = index_metadata.index_config.doc_mapping.doc_mapping_uid;
        let cached_doc_mapping = CachedDocMapping {
            doc_mapping_json: serde_json::to_string(&index_metadata.index_config.doc_mapping)
                .expect("doc mapping serialization should not fail"),
            search_settings_json: serde_json::to_string(
                &index_metadata.index_config.search_settings,
            )
            .expect("search settings serialization should not fail"),
        };

        let entry = self
            .indexes
            .entry(index_uid.clone())
            .or_insert_with(|| IndexEntry {
                config: index_metadata.index_config.clone(),
                merge_policy: merge_policy.clone(),
                doc_mappings: HashMap::new(),
                unknown_doc_mapping_uids: HashMap::new(),
            });
        entry.config = index_metadata.index_config;
        entry.merge_policy = merge_policy;
        entry.doc_mappings.insert(fetched_uid, cached_doc_mapping);
        entry.unknown_doc_mapping_uids.remove(&fetched_uid);
        if !entry.doc_mappings.contains_key(doc_mapping_uid) {
            if entry.unknown_doc_mapping_uids.len() >= MAX_UNKNOWN_DOC_MAPPING_UIDS {
                entry
                    .unknown_doc_mapping_uids
                    .retain(|_, retry_at| now < *retry_at);
            }
            if entry.unknown_doc_mapping_uids.contains_key(doc_mapping_uid)
                || entry.unknown_doc_mapping_uids.len() < MAX_UNKNOWN_DOC_MAPPING_UIDS
            {
                entry
                    .unknown_doc_mapping_uids
                    .insert(*doc_mapping_uid, now + UNKNOWN_DOC_MAPPING_RETRY_INTERVAL);
            }
        }
        Ok(())
    }

    /// Gets the index entry, fetching from the metastore if `doc_mapping_uid`
    /// has not been observed yet or its negative cache entry has expired.
    #[cfg(test)]
    pub async fn get_or_fetch(
        &mut self,
        index_uid: &IndexUid,
        doc_mapping_uid: &DocMappingUid,
    ) -> anyhow::Result<&IndexEntry> {
        self.get_or_fetch_at(index_uid, doc_mapping_uid, Instant::now())
            .await
    }

    pub(crate) async fn get_or_fetch_at(
        &mut self,
        index_uid: &IndexUid,
        doc_mapping_uid: &DocMappingUid,
        now: Instant,
    ) -> anyhow::Result<&IndexEntry> {
        let should_fetch = match self.indexes.get(index_uid) {
            Some(entry) => {
                !entry.doc_mappings.contains_key(doc_mapping_uid)
                    && match entry.unknown_doc_mapping_uids.get(doc_mapping_uid) {
                        Some(retry_at) => now >= *retry_at,
                        None => true,
                    }
            }
            None => true,
        };
        if should_fetch {
            self.fetch_index_config(index_uid, doc_mapping_uid, now)
                .await?;
        }
        Ok(&self.indexes[index_uid])
    }

    #[cfg(test)]
    pub async fn get_for_split(&mut self, split: &SplitMetadata) -> anyhow::Result<&IndexEntry> {
        self.get_or_fetch(&split.index_uid, &split.doc_mapping_uid)
            .await
    }

    pub fn get(&self, index_uid: &IndexUid) -> Option<&IndexEntry> {
        self.indexes.get(index_uid)
    }
}

#[cfg(test)]
mod tests {
    use quickwit_metastore::{IndexMetadata, IndexMetadataResponseExt};
    use quickwit_proto::metastore::{IndexMetadataResponse, MetastoreError, MockMetastoreService};
    use quickwit_proto::types::SplitId;

    use super::*;

    fn test_index_metadata() -> IndexMetadata {
        IndexMetadata::for_test("test-index", "ram:///test-index")
    }

    fn test_index_metadata_response(index_metadata: &IndexMetadata) -> IndexMetadataResponse {
        IndexMetadataResponse::try_from_index_metadata(index_metadata).unwrap()
    }

    #[tokio::test]
    async fn test_get_or_fetch_loads_and_caches() {
        let index_metadata = test_index_metadata();
        let response = test_index_metadata_response(&index_metadata);
        let index_uid = index_metadata.index_uid.clone();
        let doc_mapping_uid = DocMappingUid::default();

        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata()
            .times(1)
            .returning(move |_| Ok(response.clone()));

        let mut store = IndexConfigMetastore::new(MetastoreServiceClient::from_mock(mock));

        // First call fetches from metastore.
        let entry = store
            .get_or_fetch(&index_uid, &doc_mapping_uid)
            .await
            .unwrap();
        assert!(entry.doc_mapping_json_for(&doc_mapping_uid).is_some());
        assert!(
            !entry
                .search_settings_json_for(&doc_mapping_uid)
                .unwrap()
                .is_empty()
        );
        assert!(!entry.indexing_settings_json().is_empty());
        assert!(!entry.index_storage_uri().is_empty());

        // Second call hits cache (times(1) would panic otherwise).
        store
            .get_or_fetch(&index_uid, &doc_mapping_uid)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_get_or_fetch_metastore_error() {
        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata().returning(|_| {
            Err(MetastoreError::Internal {
                message: "test error".to_string(),
                cause: String::new(),
            })
        });

        let mut store = IndexConfigMetastore::new(MetastoreServiceClient::from_mock(mock));
        let result = store
            .get_or_fetch(&IndexUid::for_test("missing", 0), &DocMappingUid::default())
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_get_returns_none_before_fetch() {
        let mock = MockMetastoreService::new();
        let store = IndexConfigMetastore::new(MetastoreServiceClient::from_mock(mock));
        assert!(store.get(&IndexUid::for_test("test-index", 0)).is_none());
    }

    #[tokio::test]
    async fn test_get_returns_some_after_fetch() {
        let index_metadata = test_index_metadata();
        let response = test_index_metadata_response(&index_metadata);
        let index_uid = index_metadata.index_uid.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata()
            .returning(move |_| Ok(response.clone()));

        let mut store = IndexConfigMetastore::new(MetastoreServiceClient::from_mock(mock));
        store
            .get_or_fetch(&index_uid, &DocMappingUid::default())
            .await
            .unwrap();

        assert!(store.get(&index_uid).is_some());
    }

    #[tokio::test]
    async fn test_get_for_split() {
        let index_metadata = test_index_metadata();
        let response = test_index_metadata_response(&index_metadata);
        let index_uid = index_metadata.index_uid.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata()
            .returning(move |_| Ok(response.clone()));

        let mut store = IndexConfigMetastore::new(MetastoreServiceClient::from_mock(mock));
        let split = SplitMetadata {
            split_id: SplitId::from("split-1"),
            index_uid: index_uid.clone(),
            ..Default::default()
        };

        let entry = store.get_for_split(&split).await.unwrap();
        assert!(!entry.index_storage_uri().is_empty());
    }

    #[tokio::test]
    async fn test_is_split_mature() {
        let index_metadata = test_index_metadata();
        let response = test_index_metadata_response(&index_metadata);
        let index_uid = index_metadata.index_uid.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata()
            .returning(move |_| Ok(response.clone()));

        let mut store = IndexConfigMetastore::new(MetastoreServiceClient::from_mock(mock));
        let entry = store
            .get_or_fetch(&index_uid, &DocMappingUid::default())
            .await
            .unwrap();

        let small_split = SplitMetadata {
            num_docs: 100,
            num_merge_ops: 0,
            ..Default::default()
        };
        assert!(!entry.is_split_mature(&small_split));

        let large_split = SplitMetadata {
            num_docs: 20_000_000,
            num_merge_ops: 0,
            ..Default::default()
        };
        assert!(entry.is_split_mature(&large_split));
    }

    #[tokio::test]
    async fn test_retention_policy_json_empty_when_none() {
        let index_metadata = test_index_metadata();
        let response = test_index_metadata_response(&index_metadata);
        let index_uid = index_metadata.index_uid.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata()
            .returning(move |_| Ok(response.clone()));

        let mut store = IndexConfigMetastore::new(MetastoreServiceClient::from_mock(mock));
        let entry = store
            .get_or_fetch(&index_uid, &DocMappingUid::default())
            .await
            .unwrap();

        // Default test index has no retention policy.
        assert!(entry.retention_policy_json().is_empty());
    }

    #[tokio::test]
    async fn test_preserves_previous_doc_mapping_versions_in_memory() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use quickwit_doc_mapper::DocMapping;

        let uid_v1 = DocMappingUid::for_test(1);
        let uid_v2 = DocMappingUid::for_test(2);

        let mut meta_v1 = test_index_metadata();
        meta_v1.index_config.doc_mapping.doc_mapping_uid = uid_v1;
        meta_v1.index_config.search_settings.default_search_fields = Vec::new();
        let resp_v1 = test_index_metadata_response(&meta_v1);

        let mut meta_v2 = test_index_metadata();
        meta_v2.index_config.doc_mapping.doc_mapping_uid = uid_v2;
        meta_v2.index_config.search_settings.default_search_fields = vec!["body".to_string()];
        let resp_v2 = test_index_metadata_response(&meta_v2);

        let index_uid = meta_v1.index_uid.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = calls.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata().times(2).returning(move |_| {
            match calls_clone.fetch_add(1, Ordering::Relaxed) {
                0 => Ok(resp_v1.clone()),
                _ => Ok(resp_v2.clone()),
            }
        });

        let mut store = IndexConfigMetastore::new(MetastoreServiceClient::from_mock(mock));

        store.get_or_fetch(&index_uid, &uid_v1).await.unwrap();
        store.get_or_fetch(&index_uid, &uid_v2).await.unwrap();

        let entry = store.get(&index_uid).unwrap();
        assert!(entry.has_doc_mapping(&uid_v1));
        assert!(entry.has_doc_mapping(&uid_v2));
        let dm_v1: DocMapping =
            serde_json::from_str(&entry.doc_mapping_json_for(&uid_v1).unwrap()).unwrap();
        let dm_v2: DocMapping =
            serde_json::from_str(&entry.doc_mapping_json_for(&uid_v2).unwrap()).unwrap();
        let ss_v1: quickwit_config::SearchSettings =
            serde_json::from_str(&entry.search_settings_json_for(&uid_v1).unwrap()).unwrap();
        let ss_v2: quickwit_config::SearchSettings =
            serde_json::from_str(&entry.search_settings_json_for(&uid_v2).unwrap()).unwrap();
        assert_eq!(dm_v1.doc_mapping_uid, uid_v1);
        assert_eq!(dm_v2.doc_mapping_uid, uid_v2);
        assert!(ss_v1.default_search_fields.is_empty());
        assert_eq!(ss_v2.default_search_fields, vec!["body".to_string()]);
    }

    #[tokio::test]
    async fn test_unknown_doc_mapping_uid_is_not_aliased_to_latest() {
        let uid_latest = DocMappingUid::for_test(2);
        let uid_missing = DocMappingUid::for_test(99);

        let mut metadata = test_index_metadata();
        metadata.index_config.doc_mapping.doc_mapping_uid = uid_latest;
        let response = test_index_metadata_response(&metadata);
        let index_uid = metadata.index_uid.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata()
            .times(1)
            .returning(move |_| Ok(response.clone()));

        let mut store = IndexConfigMetastore::new(MetastoreServiceClient::from_mock(mock));

        let entry = store.get_or_fetch(&index_uid, &uid_missing).await.unwrap();
        assert!(!entry.has_doc_mapping(&uid_missing));
        assert!(entry.doc_mapping_json_for(&uid_missing).is_none());
        assert!(entry.doc_mapping_json_for(&uid_latest).is_some());

        // Second lookup for the same missing UID does not re-query metastore.
        let entry = store.get_or_fetch(&index_uid, &uid_missing).await.unwrap();
        assert!(entry.doc_mapping_json_for(&uid_missing).is_none());
    }

    #[tokio::test]
    async fn test_rechecks_unknown_doc_mapping_uid_after_ttl() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let uid_v2 = DocMappingUid::for_test(2);
        let uid_v1 = DocMappingUid::for_test(1);

        let mut meta_v2 = test_index_metadata();
        meta_v2.index_config.doc_mapping.doc_mapping_uid = uid_v2;
        let resp_v2 = test_index_metadata_response(&meta_v2);

        let mut meta_v1 = test_index_metadata();
        meta_v1.index_config.doc_mapping.doc_mapping_uid = uid_v1;
        let resp_v1 = test_index_metadata_response(&meta_v1);

        let index_uid = meta_v2.index_uid.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = calls.clone();

        let mut mock = MockMetastoreService::new();
        mock.expect_index_metadata().times(2).returning(move |_| {
            match calls_clone.fetch_add(1, Ordering::Relaxed) {
                0 => Ok(resp_v2.clone()),
                _ => Ok(resp_v1.clone()),
            }
        });

        let mut store = IndexConfigMetastore::new(MetastoreServiceClient::from_mock(mock));
        let start = Instant::now();

        let entry = store
            .get_or_fetch_at(&index_uid, &uid_v1, start)
            .await
            .unwrap();
        assert!(!entry.has_doc_mapping(&uid_v1));

        // Before TTL expires, cached miss avoids another RPC.
        let entry = store
            .get_or_fetch_at(
                &index_uid,
                &uid_v1,
                start + UNKNOWN_DOC_MAPPING_RETRY_INTERVAL - Duration::from_secs(1),
            )
            .await
            .unwrap();
        assert!(!entry.has_doc_mapping(&uid_v1));

        // After TTL expires, schema rollback to uid_v1 is discovered.
        let entry = store
            .get_or_fetch_at(
                &index_uid,
                &uid_v1,
                start + UNKNOWN_DOC_MAPPING_RETRY_INTERVAL,
            )
            .await
            .unwrap();
        assert!(entry.has_doc_mapping(&uid_v1));
    }
}
