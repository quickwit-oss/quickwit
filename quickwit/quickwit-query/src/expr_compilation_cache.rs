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

use std::sync::LazyLock;

use tantivy::jitexpr::compile::ExprCompilationCache;

const DEFAULT_EXPR_COMPILATION_CACHE_CAPACITY: usize = 256;

static GLOBAL_EXPR_COMPILATION_CACHE: LazyLock<ExprCompilationCache> = LazyLock::new(|| {
    let capacity: usize = quickwit_common::get_from_env(
        "QW_EXPR_COMPILATION_CACHE_CAPACITY",
        DEFAULT_EXPR_COMPILATION_CACHE_CAPACITY,
        false,
    );
    ExprCompilationCache::with_capacity(capacity)
});

/// Returns the process-wide expression compilation cache.
///
/// Its capacity can be overridden via the `QW_EXPR_COMPILATION_CACHE_CAPACITY`
/// environment variable. Compilation is cheap. The main point of this cache is to
/// avoid recompiling the same expression across the splits of a leaf search request,
/// and across the documents returned by a request with calculated fields.
pub fn global_expr_compilation_cache() -> &'static ExprCompilationCache {
    &GLOBAL_EXPR_COMPILATION_CACHE
}
