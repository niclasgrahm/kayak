//! The state buckets themselves — what `remember` writes into and `recall`
//! reads out of.
//!
//! The declaration is in `kayak_core::state`; this is the live thing. It is
//! **in-process and in-memory, and deliberately so.** The store is touched on
//! every message, which rules out anything with a network round trip in it; and
//! durability without checkpointed input positions would be worse than none,
//! because restoring a half-finished piece of work whose remaining messages were
//! never replayed produces an answer that is wrong in a way nothing downstream
//! can see. See "state" in the readme for the whole argument.
//!
//! Durability is therefore not this store's job: under checkpointing
//! (`--state-dir`, see `docs/durability.md`) a bucket is *copied* at a
//! consistent cut together with the inputs' positions — [`Buckets::snapshot`]
//! and [`Buckets::restore`] — and the store itself stays exactly as it is, with
//! nothing added to the per-message path. The write version a [`Slot`] already
//! carries is what lets a checkpoint skip a bucket nothing has touched.
//!
//! Two properties are load-bearing:
//!
//! - **Every bucket is bounded, and there is no way to ask for an unbounded
//!   one.** A keyed store with no limit is a leak with a week-long fuse. Both
//!   limits are enforced here rather than by the transforms, so a new stateful
//!   component cannot forget them.
//! - **Eviction is lazy — there is no sweeper task.** Expiry is applied when a
//!   bucket is touched, which is what lets this work at all: transforms are
//!   only ever driven by arriving batches and get no tick of their own. A
//!   bucket nothing touches holds its memory until something does, which is a
//!   bounded amount by the rule above.
//!
//! Locking follows the house rule: a `std::sync::Mutex` per bucket, taken and
//! released inside [`Buckets::with`], never held across an `.await`. `with`
//! takes a closure for exactly that reason — there is no way to get a guard out
//! of here and hold it over one.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;
use tokio::sync::watch;

use kayak_core::state::{BucketContents, BucketEntry, BucketSummary, StateBucketConfig, StateBuckets};
use serde_json::Value;

/// One key's worth of remembered values.
struct Entry {
    values: BTreeMap<String, Value>,
    /// For expiry and for choosing what to evict. Monotonic, so a clock that
    /// steps backwards can't make an entry immortal.
    updated: Instant,
    /// The same moment as a wall clock, for showing in the UI. Kept beside the
    /// `Instant` rather than derived from it because the two answer different
    /// questions and neither can be turned into the other.
    updated_at: chrono::DateTime<chrono::Utc>,
    /// Where this entry is in [`Entries::order`].
    seq: u64,
}

/// The entries of one bucket, by key and by when they were last written.
///
/// The order is what keeps a write from costing more the more keys there are.
/// Both bounds ask about the stalest entries — which have timed out, and which
/// goes when the bucket is full — and a bucket is written once per message, so
/// answering either by walking every key made one write cost the whole bucket.
///
/// The two maps always hold the same keys, which is why they are only changed
/// together, in here. The key is an `Arc<str>` so that it is stored once.
#[derive(Default)]
struct Entries {
    by_key: HashMap<Arc<str>, Entry>,
    /// Keys by write number, so the first one is the stalest. A number rather
    /// than the `Instant` because two writes can share an `Instant`.
    order: BTreeMap<u64, Arc<str>>,
    next_seq: u64,
}

impl Entries {
    fn len(&self) -> usize {
        self.by_key.len()
    }

    fn get(&self, key: &str) -> Option<&Entry> {
        self.by_key.get(key)
    }

    fn iter(&self) -> impl Iterator<Item = (&Arc<str>, &Entry)> {
        self.by_key.iter()
    }

    /// The entry under `key`, made if there is none, as the newest one.
    fn touch(
        &mut self,
        key: &str,
        updated: Instant,
        updated_at: chrono::DateTime<chrono::Utc>,
    ) -> &mut Entry {
        let seq = self.next_seq;
        self.next_seq += 1;
        let key = self
            .by_key
            .get(key)
            .and_then(|entry| self.order.remove(&entry.seq))
            .unwrap_or_else(|| Arc::from(key));
        self.order.insert(seq, Arc::clone(&key));
        let entry = self.by_key.entry(key).or_insert_with(|| Entry {
            values: BTreeMap::new(),
            updated,
            updated_at,
            seq,
        });
        entry.updated = updated;
        entry.updated_at = updated_at;
        entry.seq = seq;
        entry
    }

    /// The entry written longest ago.
    fn stalest(&self) -> Option<&Entry> {
        let (_, key) = self.order.first_key_value()?;
        self.by_key.get(key)
    }

    /// Drop the entry written longest ago. `false` when there was none.
    fn drop_stalest(&mut self) -> bool {
        let Some((_, key)) = self.order.pop_first() else {
            return false;
        };
        self.by_key.remove(&key);
        true
    }
}

/// One bucket's contents and the bounds on them.
struct Bucket {
    config: StateBucketConfig,
    entries: Entries,
}

impl Bucket {
    fn new(config: StateBucketConfig) -> Self {
        Self {
            config,
            entries: Entries::default(),
        }
    }

    /// Whether an entry is old enough to count as gone.
    fn expired(&self, entry: &Entry, now: Instant) -> bool {
        self.config
            .idle_timeout()
            .is_some_and(|timeout| now.duration_since(entry.updated) >= timeout)
    }

    /// Drop what has timed out. Called before a write rather than on a timer —
    /// see the module docs on why there is no sweeper.
    ///
    /// Stalest first, stopping at the first entry that is still live: everything
    /// after it was written later.
    fn expire(&mut self, now: Instant) {
        if self.config.idle_timeout().is_none() {
            return;
        }
        while self
            .entries
            .stalest()
            .is_some_and(|entry| self.expired(entry, now))
        {
            self.entries.drop_stalest();
        }
    }

    /// Make room for one more key, by dropping the one written longest ago.
    ///
    /// Least *recently written* rather than least recently read: a bucket is a
    /// cache of what is currently active, and something nothing has written for
    /// an hour has stopped being active whether or not it is still being asked
    /// about.
    fn make_room(&mut self) {
        while self.entries.len() >= self.config.max_keys() {
            if !self.entries.drop_stalest() {
                return;
            }
        }
    }

    /// The entry a write to `key` happening now goes into, within both bounds.
    fn touch(&mut self, key: &str) -> &mut Entry {
        let now = Instant::now();
        self.expire(now);
        if self.entries.get(key).is_none() {
            self.make_room();
        }
        self.entries.touch(key, now, chrono::Utc::now())
    }

    fn remember(&mut self, key: &str, values: impl IntoIterator<Item = (String, Value)>) {
        self.touch(key).values.extend(values);
    }

    /// One remembered value, or `None` when there is nothing under that key —
    /// including when what was there has expired but not yet been dropped.
    fn recall(&self, key: &str, name: &str) -> Option<&Value> {
        let entry = self.entries.get(key)?;
        if self.expired(entry, Instant::now()) {
            return None;
        }
        entry.values.get(name)
    }
}

/// How many entries one read of a bucket returns.
pub const MAX_ENTRIES_SHOWN: usize = 200;

/// One bucket's lock and the signal that says it changed.
///
/// The signal is a `watch` channel carrying a version number, and it is what
/// lets a `buffer` transform *wait* on a bucket instead of asking about it. A
/// `watch` rather than a `Notify` because it cannot lose an update: a receiver
/// remembers the version it last saw, so a write that lands while the waiter's
/// future is momentarily dropped — which the run loop does on every pass — is
/// still seen the next time it looks. It also coalesces, so a bucket written a
/// million times a second wakes a waiter once per poll rather than a million
/// times.
///
/// The version is bumped on every write, not on every *change of value*:
/// deciding whether a write actually changed anything would mean comparing the
/// values under the lock on the hot path, to save a wakeup that costs one
/// condition evaluation.
struct Slot {
    bucket: Mutex<Bucket>,
    changed: watch::Sender<u64>,
}

impl Slot {
    fn new(bucket: Bucket) -> Self {
        Self {
            bucket: Mutex::new(bucket),
            changed: watch::Sender::new(0),
        }
    }
}

/// One bucket's contents as a checkpoint holds them — see
/// `docs/durability.md`.
///
/// Entries carry the **wall clock** they were last written at, because that is
/// the one clock that means anything after a restart: an `Instant` is
/// monotonic only within one process. Restoring measures each entry's age
/// against it, so downtime counts toward the idle timeout.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct BucketSnapshot {
    /// The declaration the contents were held under. A bucket whose
    /// declaration has changed since is restored empty, the rule
    /// [`Buckets::rebuilt`] applies on a revert.
    pub config: StateBucketConfig,
    pub entries: Vec<SnapshotEntry>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct SnapshotEntry {
    pub key: String,
    pub values: BTreeMap<String, Value>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

/// Tells one [`Buckets`] from another, so a write version read off one is
/// never compared with a version read off its replacement after a revert.
static INSTANCES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// The live buckets, by name.
///
/// The *set* of buckets is fixed at construction — they are declared in the
/// config, not created by running pipelines — which is what lets each one carry
/// its own lock with no map-wide one above it.
pub struct Buckets {
    inner: HashMap<String, Slot>,
    instance: u64,
}

impl Default for Buckets {
    fn default() -> Self {
        Self::with_slots(HashMap::new())
    }
}

impl Buckets {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn with_slots(inner: HashMap<String, Slot>) -> Self {
        Self {
            inner,
            instance: INSTANCES.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        }
    }

    /// The buckets a config declares, empty.
    #[must_use]
    pub fn from_config(config: &StateBuckets) -> Self {
        Self::with_slots(
            config
                .iter()
                .map(|(name, bucket)| (name.clone(), Slot::new(Bucket::new(bucket.clone()))))
                .collect(),
        )
    }

    /// Which set of buckets this is — see [`INSTANCES`].
    #[must_use]
    pub fn instance(&self) -> u64 {
        self.instance
    }

    /// The bucket's contents for a checkpoint, and the write version they are
    /// as of. `None` for an undeclared bucket.
    ///
    /// Copied under the bucket's lock, which is held for as long as the copy
    /// takes — the one cost a checkpoint puts on a bucket's writers. The
    /// version is read under the same lock and a write bumps it only *after*
    /// releasing it, so the copy is never older than the version says: at
    /// worst the next checkpoint copies a bucket that had not in fact moved.
    #[must_use]
    pub fn snapshot(&self, name: &str) -> Option<(u64, BucketSnapshot)> {
        let slot = self.inner.get(name)?;
        let mut bucket = Self::lock(slot, name);
        bucket.expire(Instant::now());
        let version = *slot.changed.borrow();
        let entries = bucket
            .entries
            .iter()
            .map(|(key, entry)| SnapshotEntry {
                key: key.to_string(),
                values: entry.values.clone(),
                updated_at: entry.updated_at,
            })
            .collect();
        Some((
            version,
            BucketSnapshot {
                config: bucket.config.clone(),
                entries,
            },
        ))
    }

    /// The bucket's write version, without copying anything — what decides
    /// whether a checkpoint copies it at all.
    #[must_use]
    pub fn version(&self, name: &str) -> Option<u64> {
        Some(*self.inner.get(name)?.changed.borrow())
    }

    /// Put a checkpoint's contents back. Returns whether anything was
    /// restored: `false` for an undeclared bucket, or one whose declaration
    /// has changed since the snapshot (its contents may not satisfy the new
    /// bounds — the same rule as [`Buckets::rebuilt`]).
    ///
    /// Each entry's age is measured from the wall clock it was written at, so
    /// one idle past the bucket's timeout — downtime included — is not
    /// restored at all, and the rest expire on the schedule they would have.
    #[must_use]
    pub fn restore(&self, name: &str, snapshot: BucketSnapshot) -> bool {
        let Some(slot) = self.inner.get(name) else {
            return false;
        };
        {
            let mut bucket = Self::lock(slot, name);
            if bucket.config != snapshot.config {
                return false;
            }
            let now = Instant::now();
            let wall = chrono::Utc::now();
            let timeout = bucket.config.idle_timeout();
            let mut live: Vec<(Instant, SnapshotEntry)> = snapshot
                .entries
                .into_iter()
                .filter_map(|entry| {
                    let age = (wall - entry.updated_at).to_std().unwrap_or_default();
                    if timeout.is_some_and(|timeout| age >= timeout) {
                        return None;
                    }
                    Some((now.checked_sub(age).unwrap_or(now), entry))
                })
                .collect();
            // Stalest first, because a snapshot is in no order and the order
            // they go in is the order they will be dropped in.
            live.sort_by_key(|(updated, _)| *updated);
            bucket.entries = Entries::default();
            let max_keys = bucket.config.max_keys();
            for (updated, entry) in live.into_iter().take(max_keys) {
                bucket
                    .entries
                    .touch(&entry.key, updated, entry.updated_at)
                    .values = entry.values;
            }
        }
        slot.changed.send_modify(|version| *version = version.wrapping_add(1));
        true
    }

    /// The buckets a config declares, keeping what the previous set already
    /// held wherever the declaration is **unchanged**.
    ///
    /// This is what a revert calls, and the rule is the one that makes state
    /// survivable without being unaccountable: reloading the config rebuilds
    /// every pipeline, and resetting the machines someone has been watching for
    /// an hour because of an edit to an unrelated pipeline would be its own
    /// kind of data loss. A bucket whose *bounds* changed is a different bucket
    /// — its contents may not satisfy the new limits — so that one starts
    /// empty.
    #[must_use]
    pub fn rebuilt(&self, config: &StateBuckets) -> Self {
        let mut inner = HashMap::new();
        for (name, declared) in config.iter() {
            let carried = self
                .inner
                .get(name)
                .map(|slot| Self::lock(slot, name))
                .filter(|bucket| &bucket.config == declared)
                .map(|mut bucket| std::mem::take(&mut bucket.entries));
            inner.insert(
                name.clone(),
                Slot::new(Bucket {
                    config: declared.clone(),
                    entries: carried.unwrap_or_default(),
                }),
            );
        }
        Self::with_slots(inner)
    }

    /// A poisoned lock means a thread panicked while holding it. Nothing under
    /// it can leave a bucket half-updated, so recovering the guard is safe —
    /// the same rule `AppState`'s locks follow.
    fn lock<'a>(slot: &'a Slot, name: &str) -> MutexGuard<'a, Bucket> {
        slot.bucket.lock().unwrap_or_else(|poisoned| {
            tracing::warn!("the lock on state bucket '{name}' was poisoned; recovering");
            poisoned.into_inner()
        })
    }

    /// Do something with one bucket, holding its lock for exactly that long.
    ///
    /// A closure rather than a returned guard on purpose: there is then no way
    /// to hold the lock across an `.await`, which is the rule the rest of the
    /// runtime follows and the one that is easiest to break by accident.
    ///
    /// `None` when no bucket of that name is declared. Components resolve the
    /// name at build time, so at run time that means the config changed under a
    /// pipeline that is still running.
    fn with<R>(&self, name: &str, f: impl FnOnce(&mut Bucket) -> R) -> Option<R> {
        let slot = self.inner.get(name)?;
        let mut guard = Self::lock(slot, name);
        Some(f(&mut guard))
    }

    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.inner.contains_key(name)
    }

    /// Write values under a key. Silently does nothing for an undeclared
    /// bucket — see [`Buckets::with`].
    pub fn remember(&self, bucket: &str, key: &str, values: Vec<(String, Value)>) {
        if self.with(bucket, |b| b.remember(key, values)).is_none() {
            return;
        }
        // After the write and outside the lock. `send_modify` on a channel
        // with no receivers is a pair of atomics and nothing else, which is
        // what a bucket nothing is waiting on pays.
        if let Some(slot) = self.inner.get(bucket) {
            slot.changed.send_modify(|version| *version = version.wrapping_add(1));
        }
    }

    /// Change one value under a key **in place**, under the lock, and say it
    /// changed. `None` for an undeclared bucket.
    ///
    /// This is what the streaming transforms keep their per-key state through:
    /// a rolling window is a thousand numbers, and `recall` + `remember` would
    /// clone it out and clone it back on every message. The closure gets the
    /// value as it is (`Null` when there is nothing under that name yet) and
    /// edits it where it lies. Same bounds as `remember`: an expired entry is
    /// gone before the closure sees it, so a series that went idle past the
    /// bucket's timeout starts again from nothing, and a new key evicts the
    /// stalest when the bucket is full.
    ///
    /// The closure runs under the bucket's lock and cannot await, which is
    /// the point of it being a closure — see [`Buckets::with`].
    pub fn update<R>(
        &self,
        bucket: &str,
        key: &str,
        name: &str,
        f: impl FnOnce(&mut Value) -> R,
    ) -> Option<R> {
        let out = self.with(bucket, |b| {
            let entry = b.touch(key);
            let value = entry.values.entry(name.to_string()).or_insert(Value::Null);
            f(value)
        })?;
        if let Some(slot) = self.inner.get(bucket) {
            slot.changed.send_modify(|version| *version = version.wrapping_add(1));
        }
        Some(out)
    }

    /// Watch a bucket for writes. `None` for an undeclared bucket.
    ///
    /// What comes down the channel is a version number nothing should read: it
    /// says *that* the bucket was written, never what to. The waiter looks.
    #[must_use]
    pub fn watch(&self, bucket: &str) -> Option<watch::Receiver<u64>> {
        Some(self.inner.get(bucket)?.changed.subscribe())
    }

    /// One key's whole entry as a JSON object, or `None` when there is nothing
    /// live under that key.
    ///
    /// The object is what a bucket condition is evaluated against, which is
    /// what lets [`crate::fields::get`] and `Condition` be reused unchanged
    /// rather than growing bucket-flavoured twins: a remembered name is a
    /// field of this object, and a dotted path reaches into a remembered value
    /// exactly as it reaches into a message.
    #[must_use]
    pub fn entry(&self, bucket: &str, key: &str) -> Option<Value> {
        self.with(bucket, |b| {
            let entry = b.entries.get(key)?;
            if b.expired(entry, Instant::now()) {
                return None;
            }
            Some(Value::Object(entry.values.iter().map(|(k, v)| (k.clone(), v.clone())).collect()))
        })?
    }

    /// Read several names under one key, in the order asked for. A name with
    /// nothing under it comes back as `None` rather than being left out, so the
    /// caller can tell "not remembered" from "remembered as null" and can
    /// answer for each name separately.
    #[must_use]
    pub fn recall(&self, bucket: &str, key: &str, names: &[String]) -> Vec<Option<Value>> {
        self.with(bucket, |b| {
            names
                .iter()
                .map(|name| b.recall(key, name).cloned())
                .collect()
        })
        .unwrap_or_else(|| names.iter().map(|_| None).collect())
    }

    /// Everything remembered under one key, or `None` when nothing is.
    ///
    /// The counterpart of [`Buckets::recall`] for a caller that does not know
    /// the names in advance — which is the `script` transform, since what a
    /// script asks for is decided by the script rather than by a config field
    /// this could be handed. `None` and an empty map are deliberately
    /// distinguishable: a script's warm-up check is "is there an entry at all",
    /// and an empty map for a missing key would answer it wrong.
    #[must_use]
    pub fn recall_all(&self, bucket: &str, key: &str) -> Option<BTreeMap<String, Value>> {
        self.with(bucket, |b| {
            b.expire(Instant::now());
            b.entries.get(key).map(|entry| entry.values.clone())
        })
        .flatten()
    }

    /// Every bucket, in name order, with what it is holding.
    #[must_use]
    pub fn summaries(&self) -> Vec<BucketSummary> {
        let mut out: Vec<BucketSummary> = self
            .inner
            .iter()
            .map(|(name, slot)| {
                let bucket = Self::lock(slot, name);
                BucketSummary {
                    name: name.clone(),
                    keys: bucket.entries.len(),
                    max_keys: bucket.config.max_keys(),
                    idle_timeout_secs: bucket.config.idle_timeout_secs,
                }
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    /// One bucket's contents, newest first and capped.
    ///
    /// Newest first because a bucket is watched to see what is *happening* —
    /// the key that just changed is the one worth showing — and capped because
    /// the cap is the whole reason the count is reported beside it.
    #[must_use]
    pub fn contents(&self, name: &str) -> Option<BucketContents> {
        self.with(name, |bucket| {
            let keys = bucket.entries.len();
            let mut entries: Vec<(&Arc<str>, &Entry)> = bucket.entries.iter().collect();
            entries.sort_by(|(a_key, a), (b_key, b)| {
                b.updated.cmp(&a.updated).then_with(|| a_key.cmp(b_key))
            });
            let shown: Vec<BucketEntry> = entries
                .into_iter()
                .take(MAX_ENTRIES_SHOWN)
                .map(|(key, entry)| BucketEntry {
                    key: key.to_string(),
                    values: entry.values.clone(),
                    updated_at: entry.updated_at.to_rfc3339(),
                })
                .collect();
            BucketContents {
                name: name.to_string(),
                keys,
                truncated: shown.len() < keys,
                entries: shown,
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{BucketSnapshot, Buckets, SnapshotEntry};
    use kayak_core::state::{StateBucketConfig, StateBuckets};
    use serde_json::{Value, json};

    fn buckets(config: StateBucketConfig) -> Buckets {
        let mut declared = StateBuckets::new();
        declared.insert("b", config);
        Buckets::from_config(&declared)
    }

    fn pairs(name: &str, value: Value) -> Vec<(String, Value)> {
        vec![(name.to_string(), value)]
    }

    #[test]
    fn what_was_remembered_can_be_recalled() {
        let buckets = buckets(StateBucketConfig::default());
        buckets.remember("b", "machine_1", pairs("unit_id", json!("u-7")));

        assert_eq!(
            buckets.recall("b", "machine_1", &["unit_id".to_string()]),
            vec![Some(json!("u-7"))]
        );
    }

    /// `update` edits in place and obeys the same bounds `remember` does: a
    /// new key evicts the stalest when the bucket is full, and what it wrote
    /// is what `recall` and `entry` then see.
    #[test]
    fn an_update_edits_in_place_within_the_bounds() {
        let buckets = buckets(StateBucketConfig {
            max_keys: Some(2),
            idle_timeout_secs: None,
        });
        let push = |key: &str, n: i64| {
            buckets.update("b", key, "window", |value| {
                if !value.is_array() {
                    *value = json!([]);
                }
                if let Some(items) = value.as_array_mut() {
                    items.push(json!(n));
                }
                value.as_array().map_or(0, Vec::len)
            })
        };
        assert_eq!(push("a", 1), Some(1));
        assert_eq!(push("a", 2), Some(2), "the second edit sees the first");
        assert_eq!(
            buckets.recall("b", "a", &["window".to_string()]),
            vec![Some(json!([1, 2]))]
        );

        push("b", 1);
        push("c", 1);
        assert_eq!(
            buckets.recall("b", "a", &["window".to_string()]),
            vec![None],
            "the third key evicted the stalest"
        );
        assert_eq!(buckets.update("nope", "a", "x", |_| ()), None);
    }

    /// The live keys of bucket `b`, stalest first — read off the write order,
    /// after checking that it and the map agree about which keys there are.
    fn stalest_first(buckets: &Buckets) -> Vec<String> {
        buckets
            .with("b", |bucket| {
                let keys: Vec<String> =
                    bucket.entries.order.values().map(ToString::to_string).collect();
                assert_eq!(keys.len(), bucket.entries.len(), "the two maps disagree");
                for (seq, key) in &bucket.entries.order {
                    assert_eq!(
                        bucket.entries.get(key).map(|entry| entry.seq),
                        Some(*seq),
                        "'{key}' is not where its entry says it is"
                    );
                }
                keys
            })
            .unwrap_or_default()
    }

    /// Which key is dropped is decided by the last write and not the first,
    /// however the write was made: a key kept busy through `update` outlives
    /// one `remember` made later.
    #[test]
    fn rewriting_a_key_moves_it_to_the_back_of_the_queue() {
        let buckets = buckets(StateBucketConfig {
            max_keys: Some(3),
            idle_timeout_secs: Some(3600),
        });
        for key in ["a", "b", "c"] {
            buckets.remember("b", key, pairs("n", json!(key)));
        }
        buckets.update("b", "a", "n", |value| *value = json!("again"));
        buckets.remember("b", "b", pairs("n", json!("again")));
        assert_eq!(stalest_first(&buckets), ["c", "a", "b"]);

        buckets.remember("b", "d", pairs("n", json!("d")));
        assert_eq!(stalest_first(&buckets), ["a", "b", "d"], "'c' was the stalest");
        buckets.remember("b", "e", pairs("n", json!("e")));
        assert_eq!(stalest_first(&buckets), ["b", "d", "e"], "then 'a'");
    }

    /// Expiry stops at the first live key, so it has to have been past every
    /// dead one by then — a rewritten key must not shelter the ones behind it.
    #[tokio::test]
    async fn a_write_drops_every_expired_key_and_no_live_one() {
        let buckets = buckets(StateBucketConfig {
            max_keys: None,
            idle_timeout_secs: Some(1),
        });
        for key in ["busy", "idle_1", "idle_2"] {
            buckets.remember("b", key, pairs("n", json!(1)));
        }
        tokio::time::sleep(std::time::Duration::from_millis(700)).await;
        buckets.remember("b", "busy", pairs("n", json!(2)));
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        buckets.remember("b", "new", pairs("n", json!(3)));

        assert_eq!(stalest_first(&buckets), ["busy", "new"]);
    }

    /// A snapshot is in no order at all, so restoring one has to work out which
    /// key is the stalest from when each was written.
    #[test]
    fn a_restored_bucket_drops_the_key_that_was_stalest_before() {
        let config = StateBucketConfig {
            max_keys: Some(3),
            idle_timeout_secs: Some(3600),
        };
        let now = chrono::Utc::now();
        let entry = |key: &str, age_secs: i64| SnapshotEntry {
            key: key.to_string(),
            values: [("v".to_string(), json!(key))].into_iter().collect(),
            updated_at: now - chrono::Duration::seconds(age_secs),
        };
        let restored = buckets(config.clone());
        assert!(restored.restore(
            "b",
            BucketSnapshot {
                config,
                entries: vec![entry("middle", 20), entry("newest", 1), entry("oldest", 60)],
            }
        ));
        assert_eq!(stalest_first(&restored), ["oldest", "middle", "newest"]);

        restored.remember("b", "after", pairs("v", json!(1)));
        assert_eq!(stalest_first(&restored), ["middle", "newest", "after"]);
    }

    /// A revert carries the write order over with the contents.
    #[test]
    fn a_rebuilt_bucket_keeps_its_write_order() {
        let mut declared = StateBuckets::new();
        declared.insert(
            "b",
            StateBucketConfig {
                max_keys: Some(2),
                idle_timeout_secs: None,
            },
        );
        let buckets = Buckets::from_config(&declared);
        for key in ["a", "b", "a"] {
            buckets.remember("b", key, pairs("n", json!(1)));
        }
        let rebuilt = buckets.rebuilt(&declared);
        rebuilt.remember("b", "c", pairs("n", json!(1)));
        assert_eq!(stalest_first(&rebuilt), ["a", "c"], "'b' was the stalest");
    }

    /// Keys are separate: that is the whole point of the key.
    #[test]
    fn one_key_does_not_see_anothers_values() {
        let buckets = buckets(StateBucketConfig::default());
        buckets.remember("b", "machine_1", pairs("unit_id", json!("u-7")));

        assert_eq!(
            buckets.recall("b", "machine_2", &["unit_id".to_string()]),
            vec![None]
        );
    }

    /// A name nothing has written is `None`, told apart from a name written as
    /// `null` — the caller answers for each separately.
    #[test]
    fn an_unwritten_name_is_told_apart_from_one_written_as_null() {
        let buckets = buckets(StateBucketConfig::default());
        buckets.remember("b", "k", pairs("written", json!(null)));

        assert_eq!(
            buckets.recall(
                "b",
                "k",
                &["written".to_string(), "never_written".to_string()]
            ),
            vec![Some(json!(null)), None]
        );
    }

    /// Remembering under a key that already has values adds to it rather than
    /// replacing it — a recipe and a unit id are written by two different
    /// transforms and both have to survive.
    #[test]
    fn a_second_write_merges_rather_than_replacing() {
        let buckets = buckets(StateBucketConfig::default());
        buckets.remember("b", "k", pairs("unit_id", json!("u-7")));
        buckets.remember("b", "k", pairs("recipe", json!("fast")));

        assert_eq!(
            buckets.recall("b", "k", &["unit_id".to_string(), "recipe".to_string()]),
            vec![Some(json!("u-7")), Some(json!("fast"))]
        );
    }

    #[test]
    fn writing_the_same_name_twice_keeps_the_newer_value() {
        let buckets = buckets(StateBucketConfig::default());
        buckets.remember("b", "k", pairs("unit_id", json!("u-7")));
        buckets.remember("b", "k", pairs("unit_id", json!("u-8")));

        assert_eq!(
            buckets.recall("b", "k", &["unit_id".to_string()]),
            vec![Some(json!("u-8"))]
        );
    }

    /// The bound is not advisory. Past it the least recently written key goes,
    /// which is what makes a bucket a cache of the active keys.
    #[test]
    fn past_max_keys_the_oldest_key_is_dropped() {
        let buckets = buckets(StateBucketConfig {
            max_keys: Some(2),
            idle_timeout_secs: None,
        });
        for key in ["a", "b", "c"] {
            // the resolution of `Instant` is fine enough that these order, but
            // the write below re-touches `a` to make the intent explicit
            buckets.remember("b", key, pairs("n", json!(key)));
        }

        assert_eq!(buckets.recall("b", "a", &["n".to_string()]), vec![None]);
        assert_eq!(
            buckets.recall("b", "c", &["n".to_string()]),
            vec![Some(json!("c"))]
        );
        let summary = buckets.summaries();
        assert_eq!(summary[0].keys, 2, "the bound is not exceeded");
    }

    /// Writing to a key that is already there must not evict anything — it
    /// needs no room made for it.
    #[test]
    fn updating_a_key_at_the_limit_evicts_nothing() {
        let buckets = buckets(StateBucketConfig {
            max_keys: Some(2),
            idle_timeout_secs: None,
        });
        buckets.remember("b", "a", pairs("n", json!(1)));
        buckets.remember("b", "b", pairs("n", json!(2)));
        buckets.remember("b", "a", pairs("n", json!(3)));

        assert_eq!(
            buckets.recall("b", "b", &["n".to_string()]),
            vec![Some(json!(2))],
            "'b' was evicted by an update that needed no room"
        );
    }

    /// Naming a bucket that isn't declared can't panic and can't invent a
    /// value: a running pipeline outliving its config is the case.
    #[test]
    fn an_undeclared_bucket_reads_as_empty_and_swallows_writes() {
        let buckets = Buckets::new();
        buckets.remember("nope", "k", pairs("n", json!(1)));
        assert_eq!(buckets.recall("nope", "k", &["n".to_string()]), vec![None]);
        assert!(!buckets.contains("nope"));
    }

    #[test]
    fn contents_report_the_keys_and_their_values() {
        let buckets = buckets(StateBucketConfig::default());
        buckets.remember("b", "machine_1", pairs("unit_id", json!("u-7")));

        let Some(contents) = buckets.contents("b") else {
            panic!("bucket 'b' is declared")
        };
        assert_eq!(contents.keys, 1);
        assert!(!contents.truncated);
        assert_eq!(contents.entries[0].key, "machine_1");
        assert_eq!(contents.entries[0].values["unit_id"], json!("u-7"));
        assert_ne!(contents.entries[0].updated_at, "");
        assert!(buckets.contents("nope").is_none());
    }

    /// A revert rebuilds every pipeline; it must not empty the buckets someone
    /// has been watching fill for an hour.
    #[test]
    fn a_rebuild_keeps_what_an_unchanged_bucket_held() {
        let mut declared = StateBuckets::new();
        declared.insert("b", StateBucketConfig::default());
        let buckets = Buckets::from_config(&declared);
        buckets.remember("b", "k", pairs("n", json!(1)));

        let rebuilt = buckets.rebuilt(&declared);
        assert_eq!(
            rebuilt.recall("b", "k", &["n".to_string()]),
            vec![Some(json!(1))]
        );
    }

    /// ...but a bucket whose bounds changed is a different bucket: what it
    /// holds may not satisfy the new limits, so it starts empty.
    #[test]
    fn a_rebuild_empties_a_bucket_whose_declaration_changed() {
        let mut declared = StateBuckets::new();
        declared.insert("b", StateBucketConfig::default());
        let buckets = Buckets::from_config(&declared);
        buckets.remember("b", "k", pairs("n", json!(1)));

        let mut changed = StateBuckets::new();
        changed.insert(
            "b",
            StateBucketConfig {
                max_keys: Some(5),
                idle_timeout_secs: None,
            },
        );
        let rebuilt = buckets.rebuilt(&changed);
        assert_eq!(rebuilt.recall("b", "k", &["n".to_string()]), vec![None]);
    }

    /// A bucket taken out of the config goes, contents and all.
    #[test]
    fn a_rebuild_drops_a_bucket_that_is_no_longer_declared() {
        let mut declared = StateBuckets::new();
        declared.insert("b", StateBucketConfig::default());
        let buckets = Buckets::from_config(&declared);
        buckets.remember("b", "k", pairs("n", json!(1)));

        let rebuilt = buckets.rebuilt(&StateBuckets::new());
        assert!(!rebuilt.contains("b"));
        assert_eq!(rebuilt.summaries(), [] as [kayak_core::state::BucketSummary; 0]);
    }

    #[tokio::test]
    async fn an_expired_key_reads_as_absent() {
        let buckets = buckets(StateBucketConfig {
            max_keys: None,
            idle_timeout_secs: Some(1),
        });
        buckets.remember("b", "k", pairs("n", json!(1)));
        assert_eq!(
            buckets.recall("b", "k", &["n".to_string()]),
            vec![Some(json!(1))]
        );

        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        assert_eq!(
            buckets.recall("b", "k", &["n".to_string()]),
            vec![None],
            "a key past its idle timeout is gone"
        );

        // and the next write is what actually reclaims it
        buckets.remember("b", "other", pairs("n", json!(2)));
        assert_eq!(buckets.summaries()[0].keys, 1);
    }

    /// The checkpoint round trip: what one set of buckets held is what a fresh
    /// set holds after restoring the snapshot.
    #[test]
    fn a_snapshot_restores_into_a_fresh_bucket() {
        let config = StateBucketConfig {
            max_keys: Some(10),
            idle_timeout_secs: Some(3600),
        };
        let before = buckets(config.clone());
        before.remember("b", "m1", pairs("recipe", json!("r-42")));
        before.remember("b", "m2", pairs("recipe", json!("r-7")));
        let Some((_, snapshot)) = before.snapshot("b") else {
            panic!("a declared bucket had no snapshot");
        };

        let after = buckets(config);
        assert!(after.restore("b", snapshot));
        assert_eq!(
            after.recall("b", "m1", &["recipe".to_string()]),
            vec![Some(json!("r-42"))]
        );
        assert_eq!(
            after.recall("b", "m2", &["recipe".to_string()]),
            vec![Some(json!("r-7"))]
        );
    }

    /// Downtime counts toward the idle timeout: an entry last written longer
    /// ago than the timeout is not restored, however recently the process was
    /// running. This is what keeps a `derive` from computing across a gap of
    /// hours after a restart.
    #[test]
    fn an_entry_idle_past_its_timeout_is_not_restored() {
        let config = StateBucketConfig {
            max_keys: None,
            idle_timeout_secs: Some(60),
        };
        let now = chrono::Utc::now();
        let snapshot = BucketSnapshot {
            config: config.clone(),
            entries: vec![
                SnapshotEntry {
                    key: "stale".into(),
                    values: [("v".to_string(), json!(1))].into_iter().collect(),
                    updated_at: now - chrono::Duration::seconds(120),
                },
                SnapshotEntry {
                    key: "fresh".into(),
                    values: [("v".to_string(), json!(2))].into_iter().collect(),
                    updated_at: now - chrono::Duration::seconds(5),
                },
            ],
        };
        let restored = buckets(config);
        assert!(restored.restore("b", snapshot));
        assert_eq!(restored.recall("b", "stale", &["v".to_string()]), vec![None]);
        assert_eq!(
            restored.recall("b", "fresh", &["v".to_string()]),
            vec![Some(json!(2))]
        );
    }

    /// A bucket whose declaration changed is restored empty — the revert rule.
    #[test]
    fn a_changed_declaration_is_not_restored() {
        let before = buckets(StateBucketConfig::default());
        before.remember("b", "m1", pairs("v", json!(1)));
        let Some((_, snapshot)) = before.snapshot("b") else {
            panic!("a declared bucket had no snapshot");
        };
        let after = buckets(StateBucketConfig {
            max_keys: Some(5),
            idle_timeout_secs: None,
        });
        assert!(!after.restore("b", snapshot));
        assert_eq!(after.recall("b", "m1", &["v".to_string()]), vec![None]);
    }

    /// The version a snapshot reports moves with every write and not
    /// otherwise — what lets a checkpoint skip a bucket nothing touched.
    #[test]
    fn the_snapshot_version_moves_only_with_writes() {
        let buckets = buckets(StateBucketConfig::default());
        let v0 = buckets.version("b");
        let _ = buckets.snapshot("b");
        assert_eq!(buckets.version("b"), v0, "taking a snapshot is not a write");
        buckets.remember("b", "k", pairs("v", json!(1)));
        assert_ne!(buckets.version("b"), v0);
        let after_write = buckets.version("b");
        assert_eq!(buckets.snapshot("b").map(|(v, _)| v), after_write);
    }
}
