//! pubsub_core — the subscription table for Lattice's pub/sub worker.
//!
//! Redis pub/sub has no cursor: a message published while a subscriber
//! is disconnected is gone, and the subscriber cannot detect the gap.
//! Keeping the subscription state in a *worker* — not in the anchor's
//! per-connection slot — is what lets a subscriber's session survive a
//! worker move, so a maintenance window is not silent data loss.
//!
//! This core owns the exact-channel and glob-pattern matching and the
//! per-session subscription list. It is the application record a pub/sub
//! session carries across a handoff; `session_worker` owns the session
//! lifecycle around it. Dual-target: host-tested here, compiled into the
//! `pubsub_worker` module.

#[path = "glob.rs"]
mod glob;
pub use glob::glob_match;

/// Subscriptions per session (exact + pattern combined).
pub const MAX_SUBS_PER_SESSION: usize = 16;
/// Bytes per channel or pattern name a session subscribes to.
pub const SUB_NAME_MAX: usize = 64;
/// The largest envelope payload between the anchor and a worker, either
/// way.
pub const FRAME_MAX: usize = 4096;
/// What a delivery adds to the channel and message it carries: the session
/// header (20), kind and count (5), three lengths (6) and the pattern that
/// matched.
pub const DELIVERY_OVERHEAD: usize = 20 + 5 + 6 + SUB_NAME_MAX;
/// Channel and message bytes one PUBLISH carries together: what its
/// delivery, the larger of its two envelopes, has room for. The anchor
/// refuses a longer one, so neither side ever cuts one short.
pub const PUBLISH_MAX: usize = FRAME_MAX - DELIVERY_OVERHEAD;
/// The count an acknowledgement carries when the worker did not add the
/// subscription (the session holds [`MAX_SUBS_PER_SESSION`]).
pub const SUB_REFUSED: u32 = u32::MAX;

/// One subscription: an exact channel or a glob pattern.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Sub {
    /// Name bytes in `buf[..len]`. `len == 0` marks a free entry.
    len: u16,
    /// True for a `PSUBSCRIBE` glob pattern, false for an exact channel.
    is_pattern: bool,
    buf: [u8; SUB_NAME_MAX],
}

impl Sub {
    pub const fn free() -> Self {
        Self {
            len: 0,
            is_pattern: false,
            buf: [0; SUB_NAME_MAX],
        }
    }

    pub fn in_use(&self) -> bool {
        self.len != 0
    }

    pub fn name(&self) -> &[u8] {
        self.buf.get(..self.len as usize).unwrap_or(&[])
    }

    pub fn is_pattern(&self) -> bool {
        self.is_pattern
    }
}

/// A session's subscription set.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct SubTable {
    subs: [Sub; MAX_SUBS_PER_SESSION],
}

impl Default for SubTable {
    fn default() -> Self {
        Self::new()
    }
}

impl SubTable {
    pub const fn new() -> Self {
        Self {
            subs: [Sub::free(); MAX_SUBS_PER_SESSION],
        }
    }

    /// Active subscription count (exact + pattern).
    pub fn count(&self) -> usize {
        self.subs.iter().filter(|s| s.in_use()).count()
    }

    pub fn is_empty(&self) -> bool {
        self.count() == 0
    }

    fn find(&self, name: &[u8], is_pattern: bool) -> Option<usize> {
        self.subs
            .iter()
            .position(|s| s.in_use() && s.is_pattern == is_pattern && s.name() == name)
    }

    /// Add a subscription. Idempotent; returns the count afterwards, or
    /// `None` if the name is too long or the table is full.
    pub fn add(&mut self, name: &[u8], is_pattern: bool) -> Option<usize> {
        if name.is_empty() || name.len() > SUB_NAME_MAX {
            return None;
        }
        if self.find(name, is_pattern).is_some() {
            return Some(self.count());
        }
        let idx = self.subs.iter().position(|s| !s.in_use())?;
        self.subs[idx].len = name.len() as u16;
        self.subs[idx].is_pattern = is_pattern;
        self.subs[idx].buf[..name.len()].copy_from_slice(name);
        Some(self.count())
    }

    /// Remove a subscription. Idempotent; returns the count afterwards.
    pub fn remove(&mut self, name: &[u8], is_pattern: bool) -> usize {
        if let Some(idx) = self.find(name, is_pattern) {
            self.subs[idx] = Sub::free();
        }
        self.count()
    }

    /// Remove every subscription of the given kind. Returns the count
    /// afterwards.
    pub fn remove_all(&mut self, is_pattern: bool) -> usize {
        for s in self.subs.iter_mut() {
            if s.in_use() && s.is_pattern == is_pattern {
                *s = Sub::free();
            }
        }
        self.count()
    }

    /// Does this session receive a message on `channel`? Returns the
    /// matching pattern for a pattern hit (`pmessage` carries it), or
    /// an empty slice for an exact hit, or `None` for no match.
    pub fn delivery_for<'a>(&'a self, channel: &[u8]) -> Option<&'a [u8]> {
        // Exact channels first.
        for s in self.subs.iter() {
            if s.in_use() && !s.is_pattern && s.name() == channel {
                return Some(&[]);
            }
        }
        for s in self.subs.iter() {
            if s.in_use() && s.is_pattern && glob_match(s.name(), channel) {
                return Some(s.name());
            }
        }
        None
    }

    /// Serialise for a handoff blob: `[count:2]` then, per sub,
    /// `[is_pattern:1][len:2][name…]`. Returns bytes written, or 0 if
    /// `out` is too short.
    pub fn export(&self, out: &mut [u8]) -> usize {
        let mut n = 2usize;
        let mut count = 0u16;
        for s in self.subs.iter() {
            if !s.in_use() {
                continue;
            }
            let nm = s.name();
            if n + 3 + nm.len() > out.len() {
                return 0;
            }
            out[n] = s.is_pattern as u8;
            n += 1;
            out[n..n + 2].copy_from_slice(&(nm.len() as u16).to_le_bytes());
            n += 2;
            out[n..n + nm.len()].copy_from_slice(nm);
            n += nm.len();
            count += 1;
        }
        out[0..2].copy_from_slice(&count.to_le_bytes());
        n
    }

    /// Inverse of `export`. `None` on a malformed blob.
    pub fn import(src: &[u8]) -> Option<Self> {
        if src.len() < 2 {
            return None;
        }
        let count = u16::from_le_bytes([src[0], src[1]]) as usize;
        if count > MAX_SUBS_PER_SESSION {
            return None;
        }
        let mut t = SubTable::new();
        let mut at = 2usize;
        for _ in 0..count {
            if at + 3 > src.len() {
                return None;
            }
            let is_pattern = src[at] != 0;
            let len = u16::from_le_bytes([src[at + 1], src[at + 2]]) as usize;
            at += 3;
            if len == 0 || len > SUB_NAME_MAX || at + len > src.len() {
                return None;
            }
            t.add(&src[at..at + len], is_pattern)?;
            at += len;
        }
        Some(t)
    }
}
