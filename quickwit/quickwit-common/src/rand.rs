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

use std::convert::Infallible;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use rand::distr::Alphanumeric;
use rand::rngs::{StdRng, ThreadRng};
use rand::seq::IteratorRandom;
use rand::{Rng, RngExt, SeedableRng, TryRng};

/// Internal state of a deterministic seeded [`RngProvider`].
///
/// Retaining `seed` alongside the mutex-guarded [`StdRng`] lets [`RngProvider::derive`]
/// produce independent child streams whose seeds depend only on `(seed, label)` and never on
/// how many draws occurred on the parent stream.
#[derive(Clone)]
pub struct SeededRngState {
    seed: u64,
    rng: Arc<Mutex<StdRng>>,
}

/// Injectable source of randomness allowing production code to use OS entropy with zero
/// synchronization overhead while Deterministic Simulation Testing (DST) injects a seeded
/// [`StdRng`].
#[derive(Clone, Default)]
pub enum RngProvider {
    /// Production default backed by `rand::rng()`.
    #[default]
    Os,
    /// Deterministic PRNG backed by a shared seeded [`StdRng`].
    Seeded(SeededRngState),
}

impl fmt::Debug for RngProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Os => formatter.write_str("RngProvider::Os"),
            Self::Seeded(state) => formatter
                .debug_tuple("RngProvider::Seeded")
                .field(&state.seed)
                .finish(),
        }
    }
}

/// Borrowed RNG handle passed to [`RngProvider::with_rng`] closures.
pub enum ProviderRng<'a> {
    /// Production OS-backed thread-local RNG.
    Os(ThreadRng),
    /// Deterministic seeded RNG guarded by a mutex.
    Seeded(MutexGuard<'a, StdRng>),
}

impl TryRng for ProviderRng<'_> {
    type Error = Infallible;

    fn try_next_u32(&mut self) -> Result<u32, Self::Error> {
        Ok(match self {
            Self::Os(rng) => rng.next_u32(),
            Self::Seeded(rng) => rng.next_u32(),
        })
    }

    fn try_next_u64(&mut self) -> Result<u64, Self::Error> {
        Ok(match self {
            Self::Os(rng) => rng.next_u64(),
            Self::Seeded(rng) => rng.next_u64(),
        })
    }

    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> Result<(), Self::Error> {
        match self {
            Self::Os(rng) => rng.fill_bytes(dest),
            Self::Seeded(rng) => rng.fill_bytes(dest),
        }
        Ok(())
    }
}

impl RngProvider {
    /// Returns the production OS-backed RNG provider.
    pub fn os() -> Self {
        Self::Os
    }

    /// Returns a deterministic RNG provider seeded with `seed`.
    pub fn seeded(seed: u64) -> Self {
        Self::Seeded(SeededRngState {
            seed,
            rng: Arc::new(Mutex::new(StdRng::seed_from_u64(seed))),
        })
    }

    /// Deterministically derives an independent 64-bit sub-seed from `root_seed` and `label`.
    ///
    /// Uses FNV-1a followed by a SplitMix64 finalizer so derived seeds are stable across Rust
    /// compiler versions and platforms (unlike `DefaultHasher`) and exhibit full 64-bit
    /// avalanche even for closely related labels such as `"node-0"` and `"node-1"`.
    pub fn derive_sub_seed(root_seed: u64, label: &str) -> u64 {
        const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
        const FNV_PRIME: u64 = 0x100000001b3;

        let mut hash = FNV_OFFSET_BASIS;
        for byte in root_seed.to_le_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        // Domain separator between seed bytes and label bytes.
        hash ^= 0xff;
        hash = hash.wrapping_mul(FNV_PRIME);
        for &byte in label.as_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        // SplitMix64 finalizer.
        hash ^= hash >> 30;
        hash = hash.wrapping_mul(0xbf58476d1ce4e5b9);
        hash ^= hash >> 27;
        hash = hash.wrapping_mul(0x94d049bb133111eb);
        hash ^ (hash >> 31)
    }

    /// Derives an independent child [`RngProvider`] scoped to `label`.
    ///
    /// Returns [`RngProvider::Os`] with zero overhead in production, or a fresh seeded stream
    /// derived from `(self.seed, label)` in DST.
    pub fn derive(&self, label: &str) -> Self {
        match self {
            Self::Os => Self::Os,
            Self::Seeded(state) => Self::seeded(Self::derive_sub_seed(state.seed, label)),
        }
    }

    /// Runs `callback` with mutable access to the underlying RNG.
    pub fn with_rng<T>(&self, callback: impl FnOnce(&mut ProviderRng<'_>) -> T) -> T {
        match self {
            Self::Os => {
                let mut rng = ProviderRng::Os(rand::rng());
                callback(&mut rng)
            }
            Self::Seeded(state) => {
                let guard = state.rng.lock().expect("seeded RNG mutex poisoned");
                let mut rng = ProviderRng::Seeded(guard);
                callback(&mut rng)
            }
        }
    }

    /// Samples up to `amount` elements uniformly at random from `iter`.
    pub fn sample_iter<I, T>(&self, iter: I, amount: usize) -> Vec<T>
    where I: IntoIterator<Item = T> {
        self.with_rng(|rng| iter.into_iter().sample(rng, amount))
    }
}

/// Appends a random suffix composed of a hyphen and five random alphanumeric characters.
pub fn append_random_suffix(string: &str) -> String {
    let rng = rand::rng();
    let mut randomized_string = String::with_capacity(string.len() + 6);
    randomized_string.push_str(string);
    randomized_string.push('-');

    for random_byte in rng.sample_iter(&Alphanumeric).take(5) {
        randomized_string.push(char::from(random_byte));
    }
    randomized_string
}

#[cfg(test)]
mod tests {
    use super::{RngProvider, append_random_suffix};

    #[test]
    fn test_append_random_suffix() -> anyhow::Result<()> {
        let randomized = append_random_suffix("");
        let mut chars = randomized.chars();
        assert_eq!(chars.next(), Some('-'));
        assert_eq!(chars.clone().count(), 5);
        assert!(chars.all(|ch| ch.is_ascii_alphanumeric()));
        Ok(())
    }

    #[test]
    fn test_seeded_rng_provider_is_deterministic() {
        let rng_a = RngProvider::seeded(99);
        let rng_b = RngProvider::seeded(99);
        let sample_a = rng_a.sample_iter(0..100, 10);
        let sample_b = rng_b.sample_iter(0..100, 10);
        assert_eq!(sample_a, sample_b);
    }

    #[test]
    fn test_derive_sub_seed_is_stable_and_distinct() {
        let seed_0 = RngProvider::derive_sub_seed(42, "node-0");
        let seed_1 = RngProvider::derive_sub_seed(42, "node-1");
        assert_ne!(seed_0, seed_1);
        assert_eq!(seed_0, RngProvider::derive_sub_seed(42, "node-0"));
    }
}
