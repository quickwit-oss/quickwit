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

use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock, OnceLock};

use atomic_float::AtomicF64;
use dashmap::DashMap;
use metrics::GaugeFn;

use crate::MetricInfo;

/// Global deduplication map: cache-key hash → shared gauge handle.
///
/// All threads that declare the same metric (same name + labels) share
/// a single `GaugeInner` behind an `Arc`. The `DashMap` entry is
/// created once; subsequent lookups just `Arc::clone` the value.
static GAUGES: LazyLock<DashMap<u64, Arc<GaugeInner>>> = LazyLock::new(DashMap::new);

/// Looks up or creates a `Gauge` in the global `GAUGES` map.
///
/// `build` is called at most once per unique `hash` — it constructs
/// the static metadata and key that live for the lifetime of the process.
/// The returned gauge is not registered with the recorder yet.
///
/// # Recorder-binding invariant
///
/// The `metrics::Gauge` handle is registered on first write, or on
/// creation for children derived at runtime with `gauge!(parent: ...)`,
/// and then stays bound to whichever [`metrics::Recorder`] was active at
/// that time. If that happens before the production recorder is installed
/// (e.g. while the noop default is still active), the cached handle will
/// silently discard all subsequent mutations.
///
/// **Callers must ensure that the global recorder is installed before
/// any metric is first accessed.** In Quickwit this is guaranteed by
/// `init_telemetry()` running before any `LazyLock<Gauge>` is forced.
///
/// Prefer the `gauge!` macro over calling this directly.
#[doc(hidden)]
pub fn __gauge_get_or_create(
    hash: u64,
    build: impl FnOnce() -> (&'static MetricInfo, metrics::Key),
) -> Gauge {
    let gauge_arc = GAUGES
        .entry(hash)
        .or_insert_with(|| {
            let (info, key) = build();
            Arc::new(GaugeInner::new(hash, info, key, OnceLock::new()))
        })
        .value()
        .clone(); // Arc::clone — cheap reference count bump.
    Gauge(gauge_arc)
}

/// Internal storage for a single gauge metric.
///
/// Held behind an `Arc` so that all handles (`Gauge` clones, thread-local
/// caches, parent extensions with matching labels) point to the same data.
struct GaugeInner {
    /// Static metadata (name, subsystem, description).
    info: &'static MetricInfo,
    /// Full metric key: qualified name + all labels.
    key: metrics::Key,
    /// Recorder-provided gauge handle, registered lazily so that a
    /// gauge only used as a parent never exports a series of its own.
    inner: OnceLock<metrics::Gauge>,
    /// Shadow atomic that mirrors every mutation so `get()` can read
    /// the current value without querying the recorder.
    shadow: AtomicF64,
    /// Pre-computed cache key used for DashMap lookups, thread-local
    /// comparisons, and the `Hash` / `Eq` impls on `Gauge`.
    hash: u64,
}

impl GaugeInner {
    fn new(
        hash: u64,
        info: &'static MetricInfo,
        key: metrics::Key,
        inner: OnceLock<metrics::Gauge>,
    ) -> Self {
        Self {
            info,
            key,
            inner,
            shadow: AtomicF64::new(0.0),
            hash,
        }
    }

    /// Returns the recorder handle, registering it on first call.
    fn recorder_gauge(&self) -> &metrics::Gauge {
        self.inner.get_or_init(|| {
            metrics::with_recorder(|recorder| {
                recorder.register_gauge(&self.key, self.info.metadata)
            })
        })
    }
}

/// A registered gauge metric backed by [`metrics::Gauge`].
///
/// Created via the `gauge!` macro, either as a base declaration with
/// static labels or as a child that extends a parent's labels at runtime.
///
/// Unlike counters, gauges can go **up and down** — they represent a
/// point-in-time value such as active connections or queue depth.
///
/// Every gauge maintains an `AtomicF64` shadow so that [`get()`](Self::get)
/// can read the current value without querying the recorder. All clones
/// share the same shadow via `Arc<GaugeInner>`.
#[derive(Clone)]
#[repr(transparent)]
pub struct Gauge(Arc<GaugeInner>);

impl std::fmt::Debug for Gauge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Gauge").field("key", &self.0.key).finish()
    }
}

/// Two gauges are equal when they point to the same `Arc` allocation,
/// i.e. they were produced by cloning the same handle. The global
/// `DashMap` guarantees that all call sites with identical name + labels
/// share one `Arc`, so identity equality implies semantic equality.
impl PartialEq for Gauge {
    fn eq(&self, other: &Self) -> bool {
        Arc::as_ptr(&self.0) == Arc::as_ptr(&other.0)
    }
}

impl Eq for Gauge {}

impl std::hash::Hash for Gauge {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state);
    }
}

impl Gauge {
    // NOTE: never call it directly, use the macro instead because it ensures the hash is
    // pre-computed correctly.
    #[doc(hidden)]
    pub fn __new(
        hash: u64,
        info: &'static MetricInfo,
        key: metrics::Key,
        inner: metrics::Gauge,
    ) -> Self {
        Self(Arc::new(GaugeInner::new(
            hash,
            info,
            key,
            OnceLock::from(inner),
        )))
    }

    #[doc(hidden)]
    pub fn __info(&self) -> &'static MetricInfo {
        self.0.info
    }

    #[doc(hidden)]
    pub fn __hash(&self) -> u64 {
        self.0.hash
    }

    /// Registers the gauge with the recorder if it is not registered yet.
    #[doc(hidden)]
    pub fn __register(&self) {
        self.0.recorder_gauge();
    }

    /// Returns the [`metrics::Key`] (name + labels) this gauge is
    /// registered with.
    pub fn key(&self) -> &metrics::Key {
        &self.0.key
    }

    /// Adds `value` to the current gauge reading and its shadow atomic.
    pub fn inc_by(&self, value: f64) {
        self.0.shadow.fetch_add(value, Ordering::Relaxed);
        self.0.recorder_gauge().increment(value);
    }

    /// Increments the gauge by 1 and its shadow atomic.
    pub fn inc(&self) {
        self.inc_by(1.0);
    }

    /// Subtracts `value` from the current gauge reading and its shadow atomic.
    pub fn dec_by(&self, value: f64) {
        self.0.shadow.fetch_sub(value, Ordering::Relaxed);
        self.0.recorder_gauge().decrement(value);
    }

    /// Decrements the gauge by 1 and its shadow atomic.
    pub fn dec(&self) {
        self.dec_by(1.0);
    }

    /// Replaces the current gauge reading and its shadow atomic with `value`.
    pub fn set(&self, value: f64) {
        self.0.shadow.store(value, Ordering::Relaxed);
        self.0.recorder_gauge().set(value);
    }

    /// Returns the current gauge value from the shadow atomic.
    pub fn get(&self) -> f64 {
        self.0.shadow.load(Ordering::Relaxed)
    }
}

/// Bridges `Gauge` into the `metrics` recorder trait so it can be
/// used wherever a `GaugeFn` is expected.
impl GaugeFn for Gauge {
    fn increment(&self, value: f64) {
        Self::inc_by(self, value);
    }

    fn decrement(&self, value: f64) {
        Self::dec_by(self, value);
    }

    fn set(&self, value: f64) {
        Self::set(self, value);
    }
}

impl Gauge {
    /// Returns a detached gauge with a noop recorder and its own shadow atomic.
    pub fn local() -> Gauge {
        // Static key from empty parts — clone is free (Cow::Borrowed).
        static KEY: metrics::Key = metrics::Key::from_static_parts("", &[]);
        static METADATA: metrics::Metadata<'static> =
            metrics::Metadata::new("local", metrics::Level::DEBUG, None);
        static INFO: MetricInfo = MetricInfo {
            key_name: "",
            description: "local gauge",
            kind: crate::MetricKind::Gauge,
            metadata: &METADATA,
            static_labels: &[],
        };
        // Hash is irrelevant: equality is based on Arc identity (see
        // PartialEq impl), and local gauges never enter the DashMap.
        let inner = GaugeInner::new(
            0,
            &INFO,
            KEY.clone(),
            OnceLock::from(metrics::Gauge::noop()),
        );
        Gauge(Arc::new(inner))
    }
}

/// Declares or extends a gauge metric.
///
/// # Base declaration
///
/// Creates a new gauge with a static name, description, subsystem, and
/// optional static labels. Every gauge maintains a shadow `AtomicF64`
/// so [`get()`](Gauge::get) always returns the current value.
///
/// ```ignore
/// let g = gauge!(
///     name: "active_connections",
///     description: "Number of currently active HTTP connections",
///     subsystem: "http",
///     "region" => "us-east-1",
/// );
/// g.set(42.0);
/// ```
///
/// # Parent extension
///
/// Derives a child gauge from an existing one, inheriting its name and
/// labels while appending additional (possibly dynamic) labels. The child is
/// registered with the recorder on creation, so it exports 0 until its first
/// write. The parent is not registered.
///
/// ```ignore
/// let child = gauge!(parent: base, "method" => method);
/// let guard = GaugeGuard::new(&child, 1.0);
/// ```
///
/// Prefix with `register_eagerly: false` to defer registration to the first
/// write, for a child that is only used as a parent:
///
/// ```ignore
/// let per_service = gauge!(register_eagerly: false, parent: base, labels: [service]);
/// ```
#[macro_export]
macro_rules! gauge {
    // Base declaration with explicit separator, system, and subsystem prefix - zero allocations.
    (
        name: $name:literal,
        description: $description:literal,
        system: $system:expr,
        subsystem: $subsystem:expr,
        separator: $separator:expr
        $(, $label:literal => $value:literal)* $(,)?
    ) => {{
        $crate::__key_info_metadata!(
            kind: $crate::MetricKind::Gauge,
            name: $name,
            description: $description,
            system: $system,
            subsystem: $subsystem,
            separator: $separator
            $(, $label => $value)*
        );
        $crate::__metric_declaration!(
            metric_type: $crate::Gauge,
            get_or_create_fn: $crate::__gauge_get_or_create,
            metric_info: &INFO
            $(, $label => $value)*
        )
    }};

    // Base declaration with explicit system and subsystem prefix - zero allocations.
    (
        name: $name:literal,
        description: $description:literal,
        system: $system:expr,
        subsystem: $subsystem:expr
        $(, $label:literal => $value:literal)* $(,)?
    ) => {{
        $crate::gauge!(
            name: $name,
            description: $description,
            system: $system,
            subsystem: $subsystem,
            separator: $crate::SEPARATOR
            $(, $label => $value)*
        )
    }};

    // Base declaration with subsystem only — system defaults to SYSTEM.
    (
        name: $name:literal,
        description: $description:literal,
        subsystem: $subsystem:expr,
        separator: $separator:expr
        $(, $label:literal => $value:literal)* $(,)?
    ) => {{
        $crate::gauge!(
            name: $name,
            description: $description,
            system: $crate::SYSTEM,
            subsystem: $subsystem,
            separator: $separator
            $(, $label => $value)*
        )
    }};

    // Base declaration with subsystem only — system defaults to SYSTEM.
    (
        name: $name:literal,
        description: $description:literal,
        subsystem: $subsystem:expr
        $(, $label:literal => $value:literal)* $(,)?
    ) => {{
        $crate::gauge!(
            name: $name,
            description: $description,
            system: $crate::SYSTEM,
            subsystem: $subsystem
            $(, $label => $value)*
        )
    }};

    // Parent extension with inline dynamic labels.
    // Derives a child gauge by inheriting the parent's name and labels,
    // appending new (possibly dynamic) key => value pairs.
    (
        parent: $parent:expr,
        $($label:literal => $value:expr),+ $(,)?
    ) => {
        $crate::gauge!(register_eagerly: true, parent: $parent, $($label => $value),+)
    };

    // Parent extension via one or more pre-built Labels<N> bundles.
    (
        parent: $parent:expr,
        labels: [$($labels:expr),+ $(,)?] $(,)?
    ) => {
        $crate::gauge!(register_eagerly: true, parent: $parent, labels: [$($labels),+])
    };

    // Parent extension with an explicit registration mode, in both label forms.
    (
        register_eagerly: $register_eagerly:literal,
        parent: $parent:expr,
        $($label:literal => $value:expr),+ $(,)?
    ) => {
        $crate::__metric_extension!(
            metric_type: $crate::Gauge,
            get_or_create_fn: $crate::__gauge_get_or_create,
            register_eagerly: $register_eagerly,
            parent: $parent,
            metric_info: $parent.__info(),
            // Seed with parent hash, fold in each (name, value) pair.
            hash: $crate::__key_hash!($parent.__hash(), $(($label, $value)),+),
            label_count: $crate::__count!($($label)*),
            labels_iter: [$($crate::__metrics::Label::new($label, $value)),+].into_iter()
        )
    };

    (
        register_eagerly: $register_eagerly:literal,
        parent: $parent:expr,
        labels: [$($labels:expr),+ $(,)?] $(,)?
    ) => {
        $crate::__metric_extension!(
            metric_type: $crate::Gauge,
            get_or_create_fn: $crate::__gauge_get_or_create,
            register_eagerly: $register_eagerly,
            parent: $parent,
            metric_info: $parent.__info(),
            hash: $crate::__key_hash(
                $parent.__hash(),
                std::iter::empty()$(.chain($labels.iter()))+,
            ),
            label_count: 0usize $(+ $labels.len())+,
            labels_iter: std::iter::empty()$(.chain($labels.__to_labels()))+
        )
    };
}

/// A lazily-initialized [`Gauge`].
///
/// The gauge is registered with the recorder on first write, so a static
/// only used as a parent never exports a series of its own.
/// See [`lazy_gauge!`][macro@crate::lazy_gauge] for the recommended way to construct this type.
pub type LazyGauge = LazyLock<Gauge>;

/// Wraps a [`gauge!`] invocation in a [`LazyGauge`].
///
/// Accepts exactly the same arguments as [`gauge!`] and produces a
/// `LazyGauge` (i.e. `LazyLock<Gauge>`). Unlike `gauge!(parent: ...)`,
/// a lazy child is registered with the recorder on first write rather than
/// on creation.
///
/// # Example
///
/// ```ignore
/// static ACTIVE_CONNS: LazyGauge = lazy_gauge!(
///     name: "active_connections",
///     description: "Currently active HTTP connections",
///     subsystem: "http",
/// );
///
/// // Equivalent to:
/// static ACTIVE_CONNS: LazyGauge = LazyLock::new(|| {
///     gauge!(
///         name: "active_connections",
///         description: "Currently active HTTP connections",
///         subsystem: "http",
///     )
/// });
/// ```
#[macro_export]
macro_rules! lazy_gauge {
    // Forcing the static does not mean it will be written: it may only be used as a parent.
    (parent: $($arg:tt)+) => {
        $crate::LazyGauge::new(|| {
            $crate::gauge!(register_eagerly: false, parent: $($arg)+)
        })
    };
    ($($arg:tt)*) => {
        $crate::LazyGauge::new(|| {
            $crate::gauge!($($arg)*)
        })
    };
}
