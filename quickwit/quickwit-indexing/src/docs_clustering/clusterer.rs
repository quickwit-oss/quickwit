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

//! Document sorting from per-document fingerprints.
//!
//! `DocIdClusterer` is the bridge between per-document fingerprints and Tantivy doc ID remapping.
//! The `Indexer` pushes each document's original doc ID with its optional fingerprint. During
//! split finalization, the clusterer turns those groups into the `DocIdMapping` used to write the
//! final segment layout.
//!
//! ```text
//! incoming docs in indexing order:
//!     doc 0 -> hashes [A, X]
//!     doc 1 -> hashes [A, Y]
//!     doc 2 -> hashes [B, X]
//!     doc 3 -> no fingerprint
//!     doc 4 -> hashes [A, X]
//!
//! sort groups:
//!     A:
//!       X: [0, 4]
//!       Y: [1]
//!     B:
//!       X: [2]
//!     unsorted: [3]
//!
//! final mapping:
//!     [0, 4, 1, 2, 3]
//! ```
//!
//! Groups are emitted largest first at every fingerprint level. Documents without a fingerprint are
//! kept in insertion order after the fingerprinted sort groups.

use std::cmp::Reverse;
use std::mem;

use fnv::FnvHashMap;
use quickwit_metrics::{counter, histogram, label_values};
use smallvec::SmallVec;
use tantivy::DocId;
use tantivy::indexer::DocIdMapping;

use super::Fingerprint;
use crate::metrics::{
    DOCS_CLUSTER_BUCKET, DOCS_CLUSTER_BYTES_TOTAL, DOCS_CLUSTER_DOCS_TOTAL,
    DOCS_CLUSTER_GROUP_SIZE, DOCS_CLUSTER_LEVEL, DOCS_CLUSTER_LEVEL_GROUPS_TOTAL,
    DOCS_CLUSTER_POLICY_ABSENT_DOCS_TOTAL, INDEX_SOURCE,
};

const CLUSTER_SIZE_BUCKETS: [&str; 6] = ["1", "2..8", "9..64", "65..256", "257..1024", "1025+"];

fn size_bucket_index(group_size: usize) -> usize {
    match group_size {
        0..=1 => 0,
        2..=8 => 1,
        9..=64 => 2,
        65..=256 => 3,
        257..=1024 => 4,
        _ => 5,
    }
}

// We inline as many DocIds as possible to avoid heap allocations.
// This is done by calculating the inline capacity based on the size of the Vec<DocId> and the
// SmallVec<[DocId; 0]> overhead.
const DOC_IDS_INLINE_CAPACITY: usize = (mem::size_of::<Vec<DocId>>()
    - mem::size_of::<SmallVec<[DocId; 0]>>())
    / mem::size_of::<DocId>();
type ClusterDocIds = SmallVec<[DocId; DOC_IDS_INLINE_CAPACITY]>;
const _: () = assert!(mem::size_of::<ClusterDocIds>() == mem::size_of::<Vec<DocId>>());

#[derive(Default)]
pub struct DocIdClusterer {
    root: ClusterGroup,
    unclustered_docs: ClusterDocIds,
    unclustered_bytes: u64,
    /// Number of documents whose policy level `i` had no present fields (indexed by level).
    absent_docs_by_level: SmallVec<[u64; 4]>,
}

/// Summary of clustering behavior for a single split, used to emit metrics at finalization.
#[derive(Debug, Default, Eq, PartialEq)]
struct ClusterMetricsSummary {
    docs_by_bucket: [u64; CLUSTER_SIZE_BUCKETS.len()],
    bytes_by_bucket: [u64; CLUSTER_SIZE_BUCKETS.len()],
    groups_by_level: SmallVec<[u64; 4]>,
}

/// A group of documents that share the same fingerprint prefix.
///
/// The root contains all documents. Each successive tree level groups them by the next hash in
/// their fingerprint.
#[derive(Default)]
struct ClusterGroup {
    num_docs: usize,
    uncompressed_bytes: u64,
    doc_ids: ClusterDocIds,
    children: FnvHashMap<u64, ClusterGroup>,
}

impl DocIdClusterer {
    pub fn push(&mut self, fingerprint_opt: Option<Fingerprint>, doc_id: DocId, num_bytes: u64) {
        match fingerprint_opt {
            Some(fingerprint) => {
                let mut mask = fingerprint.absent_levels_mask();
                while mask != 0 {
                    let level = mask.trailing_zeros() as usize;
                    if self.absent_docs_by_level.len() <= level {
                        self.absent_docs_by_level.resize(level + 1, 0);
                    }
                    self.absent_docs_by_level[level] += 1;
                    mask &= mask - 1;
                }
                self.root.push(&fingerprint, doc_id, num_bytes);
            }
            None => {
                self.unclustered_docs.push(doc_id);
                self.unclustered_bytes += num_bytes;
            }
        }
    }

    pub fn into_doc_id_mapping(self) -> anyhow::Result<DocIdMapping> {
        let doc_ids = self.into_sorted_doc_ids();
        let doc_id_mapping = DocIdMapping::new_permutation(doc_ids)?;
        Ok(doc_id_mapping)
    }

    fn summarize(&self) -> ClusterMetricsSummary {
        let mut summary = ClusterMetricsSummary::default();
        self.root.collect_summary(0, &mut summary);
        summary
    }

    pub(crate) fn observe_cluster_metrics(&self, index: &str, source: &str) {
        let hist_labels = label_values!(INDEX_SOURCE => index.to_string(), source.to_string());
        let h = histogram!(parent: DOCS_CLUSTER_GROUP_SIZE, labels: [hist_labels]);
        self.root.for_each_leaf(&mut |cluster_group_doc_ids| {
            h.observe(cluster_group_doc_ids.len() as f64);
        });

        let summary = self.summarize();
        for (bucket_idx, bucket_label) in CLUSTER_SIZE_BUCKETS.iter().enumerate() {
            let docs = summary.docs_by_bucket[bucket_idx];
            if docs > 0 {
                let labels = label_values!(
                    DOCS_CLUSTER_BUCKET =>
                    index.to_string(),
                    source.to_string(),
                    (*bucket_label).to_string()
                );
                counter!(parent: DOCS_CLUSTER_DOCS_TOTAL, labels: [labels.clone()]).inc_by(docs);
                counter!(parent: DOCS_CLUSTER_BYTES_TOTAL, labels: [labels])
                    .inc_by(summary.bytes_by_bucket[bucket_idx]);
            }
        }
        if !self.unclustered_docs.is_empty() {
            let labels = label_values!(
                DOCS_CLUSTER_BUCKET =>
                index.to_string(),
                source.to_string(),
                "unclustered".to_string()
            );
            counter!(parent: DOCS_CLUSTER_DOCS_TOTAL, labels: [labels.clone()])
                .inc_by(self.unclustered_docs.len() as u64);
            counter!(parent: DOCS_CLUSTER_BYTES_TOTAL, labels: [labels])
                .inc_by(self.unclustered_bytes);
        }
        for (level, &num_groups) in summary.groups_by_level.iter().enumerate() {
            if num_groups > 0 {
                let labels = label_values!(
                    DOCS_CLUSTER_LEVEL =>
                    index.to_string(),
                    source.to_string(),
                    level.to_string()
                );
                counter!(parent: DOCS_CLUSTER_LEVEL_GROUPS_TOTAL, labels: [labels])
                    .inc_by(num_groups);
            }
        }
        for (level, &absent_docs) in self.absent_docs_by_level.iter().enumerate() {
            if absent_docs > 0 {
                let labels = label_values!(
                    DOCS_CLUSTER_LEVEL =>
                    index.to_string(),
                    source.to_string(),
                    level.to_string()
                );
                counter!(parent: DOCS_CLUSTER_POLICY_ABSENT_DOCS_TOTAL, labels: [labels])
                    .inc_by(absent_docs);
            }
        }
    }

    fn into_sorted_doc_ids(self) -> Vec<DocId> {
        let mut doc_ids = Vec::with_capacity(self.root.num_docs + self.unclustered_docs.len());
        self.root.append_sorted_doc_ids(&mut doc_ids);
        doc_ids.extend_from_slice(&self.unclustered_docs);
        doc_ids
    }
}

impl ClusterGroup {
    fn push(&mut self, fingerprint: &[u64], doc_id: DocId, num_bytes: u64) {
        self.num_docs += 1;
        self.uncompressed_bytes += num_bytes;
        match fingerprint.split_first() {
            Some((fingerprint_hash, rest)) => {
                self.children
                    .entry(*fingerprint_hash)
                    .or_default()
                    .push(rest, doc_id, num_bytes);
            }
            None => self.doc_ids.push(doc_id),
        }
    }

    fn append_sorted_doc_ids(self, doc_ids: &mut Vec<DocId>) {
        doc_ids.extend_from_slice(&self.doc_ids);
        let mut children: Vec<ClusterGroup> = self.children.into_values().collect();
        // Larger groups are emitted first.
        children.sort_unstable_by_key(|child| Reverse(child.num_docs));
        for child in children {
            child.append_sorted_doc_ids(doc_ids);
        }
    }

    fn for_each_leaf(&self, f: &mut impl FnMut(&[DocId])) {
        if !self.doc_ids.is_empty() {
            f(&self.doc_ids);
        }
        for child in self.children.values() {
            child.for_each_leaf(f);
        }
    }

    fn collect_summary(&self, depth: usize, summary: &mut ClusterMetricsSummary) {
        if !self.doc_ids.is_empty() {
            let bucket = size_bucket_index(self.doc_ids.len());
            summary.docs_by_bucket[bucket] += self.doc_ids.len() as u64;
            // For pure leaf nodes (`children.is_empty()`), `self.uncompressed_bytes` equals the
            // exact uncompressed byte total of `self.doc_ids`.
            let leaf_bytes = if self.children.is_empty() {
                self.uncompressed_bytes
            } else {
                let child_bytes: u64 = self.children.values().map(|c| c.uncompressed_bytes).sum();
                self.uncompressed_bytes.saturating_sub(child_bytes)
            };
            summary.bytes_by_bucket[bucket] += leaf_bytes;
        }
        if !self.children.is_empty() {
            if summary.groups_by_level.len() <= depth {
                summary.groups_by_level.resize(depth + 1, 0);
            }
            summary.groups_by_level[depth] += self.children.len() as u64;
            for child in self.children.values() {
                child.collect_summary(depth + 1, summary);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ClusterMetricsSummary, DocIdClusterer, Fingerprint, size_bucket_index};

    fn fingerprint<const N: usize>(hashes: [u64; N]) -> Fingerprint {
        Fingerprint::new(hashes)
    }

    #[test]
    fn emits_largest_schema_groups_first() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(Some(fingerprint([1, 1])), 0, 100);
        clusterer.push(Some(fingerprint([2, 1])), 1, 100);
        clusterer.push(Some(fingerprint([1, 2])), 2, 100);
        clusterer.push(Some(fingerprint([2, 1])), 3, 100);
        clusterer.push(Some(fingerprint([1, 1])), 4, 100);

        assert_eq!(clusterer.into_sorted_doc_ids(), [0, 4, 2, 1, 3]);
    }

    #[test]
    fn emits_largest_sort_groups_first_within_schema() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(Some(fingerprint([1, 1])), 0, 100);
        clusterer.push(Some(fingerprint([1, 2])), 1, 100);
        clusterer.push(Some(fingerprint([1, 2])), 2, 100);
        clusterer.push(Some(fingerprint([1, 1])), 3, 100);
        clusterer.push(Some(fingerprint([1, 2])), 4, 100);

        assert_eq!(clusterer.into_sorted_doc_ids(), [1, 2, 4, 0, 3]);
    }

    #[test]
    fn emits_largest_groups_first_with_one_fingerprint_level() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(Some(fingerprint([1])), 0, 100);
        clusterer.push(Some(fingerprint([2])), 1, 100);
        clusterer.push(Some(fingerprint([1])), 2, 100);
        clusterer.push(Some(fingerprint([3])), 3, 100);
        clusterer.push(Some(fingerprint([3])), 4, 100);
        clusterer.push(Some(fingerprint([3])), 5, 100);

        assert_eq!(clusterer.into_sorted_doc_ids(), [3, 4, 5, 0, 2, 1]);
    }

    #[test]
    fn emits_largest_groups_first_at_each_fingerprint_level() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(Some(fingerprint([1, 1, 1])), 0, 100);
        clusterer.push(Some(fingerprint([1, 1, 2])), 1, 100);
        clusterer.push(Some(fingerprint([1, 2, 1])), 2, 100);
        clusterer.push(Some(fingerprint([1, 2, 1])), 3, 100);
        clusterer.push(Some(fingerprint([2, 1, 1])), 4, 100);
        clusterer.push(Some(fingerprint([1, 2, 2])), 5, 100);
        clusterer.push(Some(fingerprint([1, 2, 1])), 6, 100);
        clusterer.push(Some(fingerprint([1, 1, 1])), 7, 100);

        assert_eq!(clusterer.into_sorted_doc_ids(), [2, 3, 6, 5, 0, 7, 1, 4]);
    }

    #[test]
    fn appends_unsorted_docs_in_insertion_order() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(None, 0, 100);
        clusterer.push(Some(fingerprint([1, 1])), 1, 100);
        clusterer.push(None, 2, 100);
        clusterer.push(Some(fingerprint([1, 1])), 3, 100);
        clusterer.push(None, 4, 100);

        assert_eq!(clusterer.into_sorted_doc_ids(), [1, 3, 0, 2, 4]);
    }

    #[test]
    fn preserves_order_when_all_docs_are_unsorted() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(None, 0, 100);
        clusterer.push(None, 1, 100);
        clusterer.push(None, 2, 100);

        assert_eq!(clusterer.into_sorted_doc_ids(), [0, 1, 2]);
    }

    #[test]
    fn preserves_split_doc_ids_across_batches() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(Some(fingerprint([1, 1])), 0, 100);
        clusterer.push(Some(fingerprint([2, 1])), 1, 100);
        // Simulate a second batch appended to the same split: doc IDs must keep increasing.
        clusterer.push(Some(fingerprint([1, 1])), 2, 100);
        clusterer.push(None, 3, 100);

        assert_eq!(clusterer.into_sorted_doc_ids(), [0, 2, 1, 3]);
    }

    #[test]
    fn summarizes_buckets_bytes_levels_and_absent_docs() {
        let mut clusterer = DocIdClusterer::default();
        // Group [1, 10, 100] has 3 docs (bucket "2..8", idx 1), bytes = 100 + 200 + 300 = 600.
        clusterer.push(
            Some(Fingerprint::with_absent_levels_mask([1, 10, 100], 1 << 2)),
            0,
            100,
        );
        clusterer.push(
            Some(Fingerprint::with_absent_levels_mask([1, 10, 100], 1 << 2)),
            1,
            200,
        );
        clusterer.push(
            Some(Fingerprint::with_absent_levels_mask([1, 10, 100], 0)),
            2,
            300,
        );
        // Singleton [1, 10, 101] has 1 doc (bucket "1", idx 0), bytes = 4096.
        clusterer.push(
            Some(Fingerprint::with_absent_levels_mask([1, 10, 101], 1 << 0)),
            3,
            4096,
        );
        // Singleton [2, 20, 200] has 1 doc (bucket "1", idx 0), bytes = 512.
        clusterer.push(Some(fingerprint([2, 20, 200])), 4, 512);
        // Unclustered doc: 256 bytes.
        clusterer.push(None, 5, 256);

        let summary = clusterer.summarize();
        let mut expected = ClusterMetricsSummary::default();
        expected.docs_by_bucket[size_bucket_index(1)] = 2;
        expected.bytes_by_bucket[size_bucket_index(1)] = 4096 + 512;
        expected.docs_by_bucket[size_bucket_index(3)] = 3;
        expected.bytes_by_bucket[size_bucket_index(3)] = 600;
        // Level 0: {1, 2} = 2 groups; Level 1: {10, 20} = 2 groups; Level 2: {100, 101, 200} = 3.
        expected.groups_by_level = smallvec::smallvec![2, 2, 3];

        assert_eq!(summary, expected);
        assert_eq!(clusterer.unclustered_docs.len(), 1);
        assert_eq!(clusterer.unclustered_bytes, 256);
        assert_eq!(clusterer.absent_docs_by_level.as_slice(), &[1, 0, 2]);
    }
}
