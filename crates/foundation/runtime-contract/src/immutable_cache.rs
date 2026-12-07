//! Process memory for values that never change once their key exists.
//!
//! A process cache may hold only a value whose key names it for all time: a
//! content digest, or the identity of a record that is never updated. Such an
//! entry is never stale, so the cache has no expiry and no time parameter at
//! all: every replica that holds an entry holds the right one, however long
//! ago it was filled. A value whose validity depends on time or on a mutable
//! row does not belong here; key it by the row's durable version instead, or
//! read it.
//!
//! Entries leave only when the byte or entry budget needs room (least
//! recently used first) or when the value's source is erased
//! ([`ImmutableCache::remove`], [`ImmutableCache::retain`]).

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// A key that names exactly one value forever.
///
/// Implementing it is the promise the cache relies on: the value for a key
/// never changes. Implement it for a content digest, or for the identity of
/// an immutable record (a Snapshot body key scoped by its tenant). Never
/// implement it for a mutable identity such as an account or Agent id.
pub trait ImmutableKey: Eq + Hash + Clone + Send + Sync + 'static {}

/// A SHA-256 digest names the bytes it was computed over.
impl ImmutableKey for [u8; 32] {}

/// How much a cache may hold.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct ImmutableCacheBudget {
    max_entries: NonZeroUsize,
    max_bytes: NonZeroUsize,
}

impl ImmutableCacheBudget {
    /// At most `max_entries` values whose declared sizes sum to at most
    /// `max_bytes`.
    #[must_use]
    pub const fn new(max_entries: NonZeroUsize, max_bytes: NonZeroUsize) -> Self {
        Self {
            max_entries,
            max_bytes,
        }
    }

    #[must_use]
    pub const fn max_entries(self) -> usize {
        self.max_entries.get()
    }

    #[must_use]
    pub const fn max_bytes(self) -> usize {
        self.max_bytes.get()
    }
}

/// Counters since the cache was created, and its current occupancy.
#[derive(Debug, Copy, Clone, Default, Eq, PartialEq)]
pub struct ImmutableCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub entries: usize,
    pub bytes: usize,
}

/// A bounded, shared map from [`ImmutableKey`] to an immutable value.
pub struct ImmutableCache<K, V> {
    budget: ImmutableCacheBudget,
    state: Mutex<State<K, V>>,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
}

struct State<K, V> {
    entries: HashMap<K, Entry<V>>,
    /// Use order: the smallest tick is the least recently used entry.
    recency: BTreeMap<u64, K>,
    next_tick: u64,
    bytes: usize,
}

struct Entry<V> {
    value: Arc<V>,
    bytes: usize,
    tick: u64,
}

impl<K: ImmutableKey, V: Send + Sync> ImmutableCache<K, V> {
    #[must_use]
    pub fn new(budget: ImmutableCacheBudget) -> Self {
        Self {
            budget,
            state: Mutex::new(State {
                entries: HashMap::new(),
                recency: BTreeMap::new(),
                next_tick: 0,
                bytes: 0,
            }),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    /// The value named by `key`, if this process holds it.
    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        let mut state = self.lock();
        let found = state.touch(key);
        drop(state);
        let counter = if found.is_some() {
            &self.hits
        } else {
            &self.misses
        };
        counter.fetch_add(1, Ordering::Relaxed);
        found
    }

    /// Keeps `value`, which occupies `bytes`, under `key` and returns the
    /// value the cache now holds for it.
    ///
    /// If the key is already present its value is returned and `value` is
    /// dropped: by the [`ImmutableKey`] contract the two are the same value,
    /// so concurrent loaders that both missed converge on one copy. A value
    /// larger than the whole byte budget is returned without being kept.
    pub fn insert(&self, key: K, value: V, bytes: usize) -> Arc<V> {
        let value = Arc::new(value);
        if bytes > self.budget.max_bytes() {
            return value;
        }
        let mut state = self.lock();
        if let Some(existing) = state.touch(&key) {
            return existing;
        }
        let mut evicted = 0_u64;
        while state.entries.len() >= self.budget.max_entries()
            || state.bytes + bytes > self.budget.max_bytes()
        {
            if !state.evict_least_recent() {
                break;
            }
            evicted += 1;
        }
        let tick = state.tick();
        state.recency.insert(tick, key.clone());
        state.bytes += bytes;
        state.entries.insert(
            key,
            Entry {
                value: Arc::clone(&value),
                bytes,
                tick,
            },
        );
        drop(state);
        if evicted > 0 {
            self.evictions.fetch_add(evicted, Ordering::Relaxed);
        }
        value
    }

    /// The value named by `key`, loading and keeping it on a miss.
    ///
    /// `load` runs outside the cache's lock and returns the value with the
    /// bytes it occupies. Concurrent misses for one key may each load; the
    /// first value kept wins (see [`Self::insert`]).
    pub fn get_or_try_insert_with<E>(
        &self,
        key: &K,
        load: impl FnOnce() -> Result<(V, usize), E>,
    ) -> Result<Arc<V>, E> {
        if let Some(value) = self.get(key) {
            return Ok(value);
        }
        let (value, bytes) = load()?;
        Ok(self.insert(key.clone(), value, bytes))
    }

    /// Drops the value named by `key`, because its source was erased.
    pub fn remove(&self, key: &K) -> bool {
        self.lock().remove(key)
    }

    /// Drops every value whose key `keep` rejects (for example every key of
    /// an erased tenant) and returns how many were dropped.
    pub fn retain(&self, mut keep: impl FnMut(&K) -> bool) -> usize {
        let mut state = self.lock();
        let rejected: Vec<K> = state
            .entries
            .keys()
            .filter(|key| !keep(key))
            .cloned()
            .collect();
        for key in &rejected {
            state.remove(key);
        }
        rejected.len()
    }

    #[must_use]
    pub fn stats(&self) -> ImmutableCacheStats {
        let state = self.lock();
        ImmutableCacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            entries: state.entries.len(),
            bytes: state.bytes,
        }
    }

    #[must_use]
    pub const fn budget(&self) -> ImmutableCacheBudget {
        self.budget
    }

    fn lock(&self) -> MutexGuard<'_, State<K, V>> {
        // A panic while holding the lock leaves a consistent map: every
        // mutation completes before the next statement can panic.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<K: ImmutableKey, V> State<K, V> {
    fn tick(&mut self) -> u64 {
        let tick = self.next_tick;
        self.next_tick += 1;
        tick
    }

    /// The value for `key`, marked most recently used.
    fn touch(&mut self, key: &K) -> Option<Arc<V>> {
        let tick = self.tick();
        let entry = self.entries.get_mut(key)?;
        self.recency.remove(&entry.tick);
        entry.tick = tick;
        self.recency.insert(tick, key.clone());
        Some(Arc::clone(&entry.value))
    }

    fn evict_least_recent(&mut self) -> bool {
        let Some((_, key)) = self.recency.pop_first() else {
            return false;
        };
        if let Some(entry) = self.entries.remove(&key) {
            self.bytes -= entry.bytes;
        }
        true
    }

    fn remove(&mut self, key: &K) -> bool {
        let Some(entry) = self.entries.remove(key) else {
            return false;
        };
        self.recency.remove(&entry.tick);
        self.bytes -= entry.bytes;
        true
    }
}

impl<K, V> fmt::Debug for ImmutableCache<K, V> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ImmutableCache")
            .field("budget", &self.budget)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct BodyKey {
        tenant: u8,
        digest: [u8; 32],
    }

    impl ImmutableKey for BodyKey {}

    fn key(tenant: u8, digest: u8) -> BodyKey {
        BodyKey {
            tenant,
            digest: [digest; 32],
        }
    }

    fn cache(max_entries: usize, max_bytes: usize) -> ImmutableCache<BodyKey, String> {
        ImmutableCache::new(ImmutableCacheBudget::new(
            NonZeroUsize::new(max_entries).expect("entries"),
            NonZeroUsize::new(max_bytes).expect("bytes"),
        ))
    }

    #[test]
    fn a_kept_value_is_shared_and_counted_as_hits_and_misses() {
        let cache = cache(4, 1_000);
        assert_eq!(cache.get(&key(1, 1)), None);
        let kept = cache.insert(key(1, 1), "body".to_owned(), 4);
        let found = cache.get(&key(1, 1)).expect("kept value");
        assert!(Arc::ptr_eq(&kept, &found));
        assert_eq!(
            cache.stats(),
            ImmutableCacheStats {
                hits: 1,
                misses: 1,
                evictions: 0,
                entries: 1,
                bytes: 4,
            }
        );
    }

    #[test]
    fn the_first_value_kept_for_a_key_wins() {
        let cache = cache(4, 1_000);
        let first = cache.insert(key(1, 1), "first".to_owned(), 5);
        let second = cache.insert(key(1, 1), "second load".to_owned(), 11);
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(cache.stats().bytes, 5);
    }

    #[test]
    fn the_least_recently_used_value_leaves_when_a_budget_needs_room() {
        let cache = cache(2, 1_000);
        cache.insert(key(1, 1), "a".to_owned(), 1);
        cache.insert(key(1, 2), "b".to_owned(), 1);
        // Using the older entry makes the newer one the eviction candidate.
        assert!(cache.get(&key(1, 1)).is_some());
        cache.insert(key(1, 3), "c".to_owned(), 1);
        assert!(cache.get(&key(1, 1)).is_some());
        assert!(cache.get(&key(1, 2)).is_none());
        assert!(cache.get(&key(1, 3)).is_some());

        let cache = self::cache(10, 10);
        cache.insert(key(1, 1), "a".to_owned(), 6);
        cache.insert(key(1, 2), "b".to_owned(), 3);
        cache.insert(key(1, 3), "c".to_owned(), 5);
        assert!(cache.get(&key(1, 1)).is_none());
        assert_eq!(cache.stats().bytes, 8);
        assert_eq!(cache.stats().evictions, 1);
    }

    #[test]
    fn a_value_larger_than_the_budget_is_returned_but_not_kept() {
        let cache = cache(4, 10);
        let value = cache.insert(key(1, 1), "too large".to_owned(), 11);
        assert_eq!(*value, "too large");
        assert!(cache.get(&key(1, 1)).is_none());
        assert_eq!(cache.stats().entries, 0);
    }

    #[test]
    fn a_miss_loads_once_and_a_failed_load_keeps_nothing() {
        let cache = cache(4, 1_000);
        let mut loads = 0;
        for _ in 0..3 {
            let value = cache
                .get_or_try_insert_with(&key(1, 1), || {
                    loads += 1;
                    Ok::<_, ()>(("decoded".to_owned(), 7))
                })
                .expect("load");
            assert_eq!(*value, "decoded");
        }
        assert_eq!(loads, 1);
        assert_eq!(
            cache.get_or_try_insert_with(&key(1, 2), || Err::<(String, usize), _>("corrupt")),
            Err("corrupt")
        );
        assert!(cache.get(&key(1, 2)).is_none());
    }

    #[test]
    fn erasure_removes_one_value_or_every_value_of_a_tenant() {
        let cache = cache(8, 1_000);
        for digest in 0..3 {
            cache.insert(key(1, digest), "tenant one".to_owned(), 10);
            cache.insert(key(2, digest), "tenant two".to_owned(), 10);
        }
        assert!(cache.remove(&key(2, 0)));
        assert!(!cache.remove(&key(2, 0)));
        assert_eq!(cache.retain(|key| key.tenant != 1), 3);
        assert_eq!(cache.stats().entries, 2);
        assert_eq!(cache.stats().bytes, 20);
        assert!(cache.get(&key(1, 1)).is_none());
        assert!(cache.get(&key(2, 1)).is_some());
        // Removed entries no longer occupy the eviction order either.
        for digest in 10..16 {
            cache.insert(key(3, digest), "fill".to_owned(), 1);
        }
        assert_eq!(cache.stats().entries, 8);
        assert_eq!(cache.stats().evictions, 0);
    }

    #[test]
    fn a_digest_is_an_immutable_key() {
        let cache: ImmutableCache<[u8; 32], Vec<u8>> = ImmutableCache::new(
            ImmutableCacheBudget::new(NonZeroUsize::MIN, NonZeroUsize::MIN),
        );
        cache.insert([1; 32], vec![1], 1);
        assert_eq!(cache.get(&[1; 32]).as_deref(), Some(&vec![1]));
    }
}
