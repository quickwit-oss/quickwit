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

//! Custom Tantivy [`tantivy::Directory`] implementations used by Quickwit.
//!
//! - [`SplitDirectory`] provides a static search-path directory over a
//!   [`quickwit_storage::SplitBundle`], consulting the hotcache first, an optional short-lived
//!   per-split cache second, and streaming ranges directly through the bundle.
//! - [`BundleDirectory`] reads files bundled inside a local split file (used by indexing).
//! - [`UnionDirectory`] merges multiple read-only directories.

#![warn(missing_docs)]
#![deny(clippy::disallowed_methods)]

mod bundle_directory;
mod byte_range_cache;
mod coalesced_range_stream;
mod hotcache;
mod split_directory;
mod union_directory;
mod whole_file_read;

pub use self::bundle_directory::{BundleDirectory, get_hotcache_from_split};
pub use self::hotcache::write_hotcache;
pub use self::split_directory::{
    MemoryReservation, MemoryReserver, OutOfMemoryError, ShortLivedCache, SplitDirectory,
};
pub use self::union_directory::UnionDirectory;

macro_rules! read_only_directory {
    () => {
        fn atomic_write(&self, _path: &Path, _data: &[u8]) -> io::Result<()> {
            unimplemented!("read-only")
        }

        fn delete(&self, _path: &Path) -> Result<(), tantivy::directory::error::DeleteError> {
            unimplemented!("read-only")
        }

        fn open_write(
            &self,
            _path: &Path,
        ) -> Result<tantivy::directory::WritePtr, tantivy::directory::error::OpenWriteError> {
            unimplemented!("read-only")
        }

        fn sync_directory(&self) -> io::Result<()> {
            unimplemented!("read-only")
        }

        fn watch(
            &self,
            _watch_callback: tantivy::directory::WatchCallback,
        ) -> tantivy::Result<tantivy::directory::WatchHandle> {
            Ok(tantivy::directory::WatchHandle::empty())
        }

        fn acquire_lock(
            &self,
            _lock: &tantivy::directory::Lock,
        ) -> Result<tantivy::directory::DirectoryLock, tantivy::directory::error::LockError> {
            Ok(tantivy::directory::DirectoryLock::from(Box::new(|| {})))
        }
    };
}
pub(crate) use read_only_directory;
