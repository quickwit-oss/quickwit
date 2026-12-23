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
use quickwit_metrics::Labels;
use smallvec::SmallVec;
use tantivy::DocId;
use tantivy::indexer::DocIdMapping;

use super::Fingerprint;
use crate::metrics::{DocsClusterBucketTotals, record_docs_cluster_bucket};

const CLUSTER_SIZE_BUCKETS: [&str; 10] = [
    "1",
    "2..4",
    "5..16",
    "17..64",
    "65..256",
    "257..1024",
    "1025..4096",
    "4097..16384",
    "16385..65536",
    "65537+",
];

fn size_bucket_index(group_size: usize) -> usize {
    debug_assert!(group_size > 0);
    match group_size {
        0..=1 => 0,
        2..=4 => 1,
        5..=16 => 2,
        17..=64 => 3,
        65..=256 => 4,
        257..=1024 => 5,
        1025..=4096 => 6,
        4097..=16384 => 7,
        16385..=65536 => 8,
        _ => 9,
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
}

/// A group of documents that share the same fingerprint prefix.
///
/// The root contains all documents. Each successive tree level groups them by the next hash in
/// their fingerprint.
#[derive(Default)]
struct ClusterGroup {
    num_docs: usize,
    /// Leaf-only uncompressed byte total for `doc_ids` (not aggregated into ancestor nodes).
    uncompressed_bytes: u64,
    doc_ids: ClusterDocIds,
    children: FnvHashMap<u64, ClusterGroup>,
}

impl DocIdClusterer {
    pub fn push(&mut self, fingerprint_opt: Option<Fingerprint>, doc_id: DocId, num_bytes: u64) {
        match fingerprint_opt {
            Some(fingerprint) => self.root.push(&fingerprint, doc_id, num_bytes),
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

    fn summarize(&self) -> [DocsClusterBucketTotals; CLUSTER_SIZE_BUCKETS.len()] {
        let mut buckets = [DocsClusterBucketTotals::default(); CLUSTER_SIZE_BUCKETS.len()];
        self.root.for_each_leaf(&mut |doc_ids, uncompressed_bytes| {
            let bucket = &mut buckets[size_bucket_index(doc_ids.len())];
            bucket.groups += 1;
            bucket.docs += doc_ids.len() as u64;
            bucket.bytes += uncompressed_bytes;
        });
        buckets
    }

    pub(crate) fn observe_cluster_metrics(&self, index_source: &Labels<2>) {
        let buckets = self.summarize();
        for (&bucket_label, totals) in CLUSTER_SIZE_BUCKETS.iter().zip(buckets) {
            record_docs_cluster_bucket(index_source, bucket_label, totals);
        }
        record_docs_cluster_bucket(
            index_source,
            "unclustered",
            DocsClusterBucketTotals {
                groups: 0,
                docs: self.unclustered_docs.len() as u64,
                bytes: self.unclustered_bytes,
            },
        );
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
        match fingerprint.split_first() {
            Some((fingerprint_hash, rest)) => {
                self.children
                    .entry(*fingerprint_hash)
                    .or_default()
                    .push(rest, doc_id, num_bytes);
            }
            None => {
                self.doc_ids.push(doc_id);
                self.uncompressed_bytes += num_bytes;
            }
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

    fn for_each_leaf(&self, f: &mut impl FnMut(&[DocId], u64)) {
        if !self.doc_ids.is_empty() {
            f(&self.doc_ids, self.uncompressed_bytes);
        }
        for child in self.children.values() {
            child.for_each_leaf(f);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CLUSTER_SIZE_BUCKETS, DocIdClusterer, DocsClusterBucketTotals, Fingerprint,
        size_bucket_index,
    };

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
    fn summarizes_buckets_and_bytes() {
        let mut clusterer = DocIdClusterer::default();
        // Group [1, 10, 100] has 3 docs (bucket "2..4"), bytes = 100 + 200 + 300 = 600.
        clusterer.push(Some(fingerprint([1, 10, 100])), 0, 100);
        clusterer.push(Some(fingerprint([1, 10, 100])), 1, 200);
        clusterer.push(Some(fingerprint([1, 10, 100])), 2, 300);
        // Singleton [1, 10, 101] has 1 doc (bucket "1"), bytes = 4096.
        clusterer.push(Some(fingerprint([1, 10, 101])), 3, 4096);
        // Singleton [2, 20, 200] has 1 doc (bucket "1"), bytes = 512.
        clusterer.push(Some(fingerprint([2, 20, 200])), 4, 512);
        // Unclustered doc: 256 bytes.
        clusterer.push(None, 5, 256);

        let summary = clusterer.summarize();
        let mut expected = [DocsClusterBucketTotals::default(); CLUSTER_SIZE_BUCKETS.len()];
        expected[size_bucket_index(1)] = DocsClusterBucketTotals {
            groups: 2,
            docs: 2,
            bytes: 4096 + 512,
        };
        expected[size_bucket_index(3)] = DocsClusterBucketTotals {
            groups: 1,
            docs: 3,
            bytes: 600,
        };

        assert_eq!(summary, expected);
        assert_eq!(clusterer.unclustered_docs.len(), 1);
        assert_eq!(clusterer.unclustered_bytes, 256);
    }

    #[test]
    fn size_bucket_boundaries() {
        for (size, expected_label) in [
            (1, "1"),
            (2, "2..4"),
            (4, "2..4"),
            (5, "5..16"),
            (16, "5..16"),
            (17, "17..64"),
            (64, "17..64"),
            (65, "65..256"),
            (256, "65..256"),
            (257, "257..1024"),
            (1024, "257..1024"),
            (1025, "1025..4096"),
            (4096, "1025..4096"),
            (4097, "4097..16384"),
            (16384, "4097..16384"),
            (16385, "16385..65536"),
            (65536, "16385..65536"),
            (65537, "65537+"),
            (1_000_000, "65537+"),
        ] {
            assert_eq!(
                CLUSTER_SIZE_BUCKETS[size_bucket_index(size)],
                expected_label,
                "size={size}"
            );
        }
    }
}
