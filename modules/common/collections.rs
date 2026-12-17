//! Fixed-capacity collections for Lattice modules.
//!
//! All structures here are `no_std` and heap-free. They are pulled into
//! each module via `#[path = "../../common/collections.rs"]` and into
//! the host-side test/bench harness via the same pattern.
//!
//! Mirrors `clustor/modules/common/collections.rs::RingBuf` for the
//! per-tenant queues, lease deadline lists, watch backlogs, and
//! correlation tables Lattice modules need.

use core::mem::MaybeUninit;

/// Fixed-capacity ring buffer. `N` is the slot count; the buffer holds
/// up to `N - 1` items at a time (one slot is reserved for the
/// full/empty distinction, mirroring the clustor pattern).
pub struct RingBuf<T, const N: usize> {
    slots: [MaybeUninit<T>; N],
    head: usize,
    tail: usize,
}

impl<T, const N: usize> Default for RingBuf<T, N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T, const N: usize> RingBuf<T, N> {
    /// Create an empty ring buffer.
    pub const fn new() -> Self {
        // SAFETY: An array of `MaybeUninit<T>` does not require
        // initialisation, by definition.
        let slots = unsafe { MaybeUninit::<[MaybeUninit<T>; N]>::uninit().assume_init() };
        Self {
            slots,
            head: 0,
            tail: 0,
        }
    }

    /// Number of items currently stored.
    pub fn len(&self) -> usize {
        if self.head >= self.tail {
            self.head - self.tail
        } else {
            N - self.tail + self.head
        }
    }

    pub fn is_empty(&self) -> bool {
        self.head == self.tail
    }

    pub fn is_full(&self) -> bool {
        (self.head + 1) % N == self.tail
    }

    pub fn capacity(&self) -> usize {
        N - 1
    }

    /// Push an item to the head. Returns `Err(item)` if full.
    pub fn push(&mut self, item: T) -> Result<(), T> {
        if self.is_full() {
            return Err(item);
        }
        self.slots[self.head].write(item);
        self.head = (self.head + 1) % N;
        Ok(())
    }

    /// Pop the oldest item. Returns `None` if empty.
    pub fn pop(&mut self) -> Option<T> {
        if self.is_empty() {
            return None;
        }
        // SAFETY: slot was written by `push` and not yet read.
        let item = unsafe { self.slots[self.tail].assume_init_read() };
        self.tail = (self.tail + 1) % N;
        Some(item)
    }

    /// Peek the oldest item without removing it.
    pub fn peek(&self) -> Option<&T> {
        if self.is_empty() {
            return None;
        }
        // SAFETY: slot was written by `push` and not yet read.
        Some(unsafe { self.slots[self.tail].assume_init_ref() })
    }

    /// Drop all items.
    pub fn clear(&mut self) {
        while self.pop().is_some() {}
    }
}

impl<T, const N: usize> Drop for RingBuf<T, N> {
    fn drop(&mut self) {
        self.clear();
    }
}

/// Fixed-capacity append-only ordered map keyed by `u64`. Used by
/// anchors to map `(corr_id) → (conn_id, request_metadata)` while
/// requests are in flight. Linear scan on lookup; intended for
/// in-flight tables of bounded size (typically `MAX_CONCURRENT_CONNS *
/// pipeline_depth`, on the order of 256–4096 entries).
pub struct InflightTable<V, const N: usize> {
    keys: [u64; N],
    vals: [MaybeUninit<V>; N],
    used: [bool; N],
    len: usize,
}

impl<V, const N: usize> Default for InflightTable<V, N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V, const N: usize> InflightTable<V, N> {
    pub const fn new() -> Self {
        // SAFETY: see `RingBuf::new`.
        let vals = unsafe { MaybeUninit::<[MaybeUninit<V>; N]>::uninit().assume_init() };
        Self {
            keys: [0; N],
            vals,
            used: [false; N],
            len: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn capacity(&self) -> usize {
        N
    }
    pub fn is_full(&self) -> bool {
        self.len == N
    }

    /// Insert or replace. Returns the previous value if the key already
    /// existed, else `None`. Returns `Err(value)` if the table is full
    /// AND the key is new.
    pub fn insert(&mut self, key: u64, value: V) -> Result<Option<V>, V> {
        if let Some(idx) = self.index_of(key) {
            // SAFETY: slot is marked used.
            let prev = unsafe { self.vals[idx].assume_init_read() };
            self.vals[idx].write(value);
            return Ok(Some(prev));
        }
        let Some(idx) = self.find_free() else {
            return Err(value);
        };
        self.keys[idx] = key;
        self.vals[idx].write(value);
        self.used[idx] = true;
        self.len += 1;
        Ok(None)
    }

    /// Remove and return the value associated with `key`, if any.
    pub fn remove(&mut self, key: u64) -> Option<V> {
        let idx = self.index_of(key)?;
        // SAFETY: slot is marked used.
        let value = unsafe { self.vals[idx].assume_init_read() };
        self.used[idx] = false;
        self.len -= 1;
        Some(value)
    }

    /// Look up without removing.
    pub fn get(&self, key: u64) -> Option<&V> {
        let idx = self.index_of(key)?;
        // SAFETY: slot is marked used.
        Some(unsafe { self.vals[idx].assume_init_ref() })
    }

    /// Iterate over live values (unordered). Used by consumers that must
    /// scan outstanding entries — e.g. the router's per-key dependency
    /// barrier checking same-conn cross-path conflicts.
    /// Iterate over live `(key, value)` pairs (unordered).
    ///
    /// Distinct from [`InflightTable::iter`] because a sweep that
    /// EXPIRES entries needs the key to answer the caller — the key is
    /// the correlation identity, and a reply without it reaches nobody.
    pub fn iter_entries(&self) -> impl Iterator<Item = (u64, &V)> + '_ {
        self.used.iter().enumerate().filter_map(move |(i, used)| {
            if *used {
                // SAFETY: slot is marked used.
                Some((self.keys[i], unsafe { self.vals[i].assume_init_ref() }))
            } else {
                None
            }
        })
    }

    /// Iterate over live `(key, value)` pairs mutably (unordered): a sweep
    /// that renews entries in place.
    pub fn iter_entries_mut(&mut self) -> impl Iterator<Item = (u64, &mut V)> + '_ {
        self.used
            .iter()
            .zip(self.keys.iter().zip(self.vals.iter_mut()))
            .filter_map(|(used, (k, v))| {
                if *used {
                    // SAFETY: slot is marked used.
                    Some((*k, unsafe { v.assume_init_mut() }))
                } else {
                    None
                }
            })
    }

    pub fn iter(&self) -> impl Iterator<Item = &V> + '_ {
        self.used.iter().enumerate().filter_map(move |(i, used)| {
            if *used {
                // SAFETY: slot is marked used.
                Some(unsafe { self.vals[i].assume_init_ref() })
            } else {
                None
            }
        })
    }

    fn index_of(&self, key: u64) -> Option<usize> {
        for (i, used) in self.used.iter().enumerate() {
            if *used && self.keys[i] == key {
                return Some(i);
            }
        }
        None
    }

    fn find_free(&self) -> Option<usize> {
        self.used.iter().position(|u| !u)
    }
}

impl<V, const N: usize> Drop for InflightTable<V, N> {
    fn drop(&mut self) {
        for (i, used) in self.used.iter().enumerate() {
            if *used {
                // SAFETY: slot is marked used.
                unsafe { self.vals[i].assume_init_drop() };
            }
        }
    }
}

/// Fixed table of at most 256 values, each addressed by the slot it was
/// given: what a caller stamps into a message is found again when the
/// answer echoes it, without a search.
///
/// A slot's id is `[generation:u8][index:u8]`. The generation changes each
/// time the slot is reused and is never 0, so an id is never 0, and free
/// slots are reused oldest first, so an id comes round again only after
/// some `255 * N` inserts: an answer that arrives long after its value was
/// taken out finds nothing rather than a stranger.
pub struct SlotTable<V: Copy, const N: usize> {
    vals: [MaybeUninit<V>; N],
    used: [bool; N],
    gens: [u8; N],
    /// Free slots, a ring of `N - len` from `free_head`.
    free: [u8; N],
    free_head: usize,
    len: usize,
}

impl<V: Copy, const N: usize> SlotTable<V, N> {
    const FITS: () = assert!(N > 0 && N <= 256, "a slot index is one byte");

    /// Empty the table in place: a table of large values is never built on
    /// the stack. Zeroed memory is valid before it.
    pub fn reset(&mut self) {
        let () = Self::FITS;
        for (i, (used, f)) in self.used.iter_mut().zip(self.free.iter_mut()).enumerate() {
            *used = false;
            *f = i as u8;
        }
        self.free_head = 0;
        self.len = 0;
    }

    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Insert the value `make` builds for the id it is told. `None`, and
    /// `make` not called, when the table is full.
    pub fn insert_with(&mut self, make: impl FnOnce(u16) -> V) -> Option<usize> {
        if self.len >= N {
            return None;
        }
        let i = *self.free.get(self.free_head)? as usize;
        let gen = self.gens.get_mut(i)?;
        *gen = gen.wrapping_add(1).max(1);
        let id = u16::from_le_bytes([i as u8, *gen]);
        self.vals.get_mut(i)?.write(make(id));
        *self.used.get_mut(i)? = true;
        self.free_head = (self.free_head + 1) % N;
        self.len += 1;
        Some(i)
    }

    /// The slot `id` names, while the value inserted under it is there.
    pub fn find(&self, id: u16) -> Option<usize> {
        let [i, gen] = id.to_le_bytes();
        let i = i as usize;
        (*self.used.get(i)? && *self.gens.get(i)? == gen).then_some(i)
    }

    pub fn get(&self, i: usize) -> Option<&V> {
        if !*self.used.get(i)? {
            return None;
        }
        // SAFETY: the slot is marked used, so `insert_with` wrote it.
        Some(unsafe { self.vals.get(i)?.assume_init_ref() })
    }

    pub fn get_mut(&mut self, i: usize) -> Option<&mut V> {
        if !*self.used.get(i)? {
            return None;
        }
        // SAFETY: as `get`.
        Some(unsafe { self.vals.get_mut(i)?.assume_init_mut() })
    }

    pub fn remove(&mut self, i: usize) -> Option<V> {
        let v = *self.get(i)?;
        *self.used.get_mut(i)? = false;
        self.len -= 1;
        // The ring holds `N - len` free slots: this one goes last.
        let at = (self.free_head + (N - 1 - self.len)) % N;
        *self.free.get_mut(at)? = i as u8;
        Some(v)
    }

    /// Live values and their slots, in slot order.
    pub fn iter(&self) -> impl Iterator<Item = (usize, &V)> + '_ {
        (0..N).filter_map(move |i| Some((i, self.get(i)?)))
    }
}
