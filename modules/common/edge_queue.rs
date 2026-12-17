//! edge_queue — the ordered queues of a client edge.
//!
//! - [`ReplyRing`]: one connection's replies, in the order its commands
//!   were issued. The router completes independent commands of one
//!   connection out of order (a direct read overtakes a replicated write
//!   on another key), while RESP and memcached ASCII clients match
//!   replies to commands by position alone. Each command takes an entry
//!   as it is issued, its reply fills the entry whenever it arrives, and
//!   bytes leave only from the head. An entry is found by the command's
//!   correlation id, so a reply to a command of a connection that is gone
//!   finds nothing: it can never reach the slot's next client.
//! - [`FrameQueue`]: whole frames waiting for room on a channel, or whole
//!   answers waiting for a session, first in first out.
//!
//! Pure logic over inline buffers: the anchors own the channels and the
//! connection tables. Byte moves are loops, not `copy_within`, whose panic
//! message is a table a PIC module cannot relocate.

/// One issued command's place in its connection's reply order.
#[derive(Clone, Copy)]
struct Entry {
    /// The command's correlation id; 0 for a reply given at once.
    corr: u64,
    /// The caller's note on how to render the reply.
    tag: u8,
    /// The reply is in the arena at `off..off + len`.
    ready: bool,
    /// The reply is an error that ends the whole batch the entry is in.
    failed: bool,
    /// The entry is not the last of its batch (a multi-key read answers
    /// with one entry per key).
    more: bool,
    off: u16,
    len: u16,
}

impl Entry {
    const fn empty() -> Self {
        Self {
            corr: 0,
            tag: 0,
            ready: false,
            failed: false,
            more: false,
            off: 0,
            len: 0,
        }
    }
}

/// What [`ReplyRing::fill`] did with a reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fill {
    /// It holds its command's place.
    Kept,
    /// No command of this connection waits for it: dropped.
    Unknown,
    /// The arena has no room: the entry still waits. A shorter reply (an
    /// error saying so) may fit.
    NoRoom,
}

/// A connection's replies in issue order: `DEPTH` entries whose bytes
/// share an arena of `ARENA` (at most `u16::MAX`) bytes.
pub struct ReplyRing<const DEPTH: usize, const ARENA: usize> {
    entries: [Entry; DEPTH],
    head: usize,
    count: usize,
    arena: [u8; ARENA],
    /// Arena bytes handed out, released ones below it included until
    /// [`Self::compact`].
    used: usize,
    /// Entries awaiting their reply, and the bytes of those that have it.
    waiting: usize,
    held: usize,
    /// How long the next reply is expected to be, from those before it.
    expect: usize,
    /// The batch at the head has failed: its remaining replies are dropped.
    skipping: bool,
}

/// A connection's first replies are taken to be this long: nothing is
/// known of them yet.
const EXPECT_FIRST: usize = 4096;

impl<const DEPTH: usize, const ARENA: usize> ReplyRing<DEPTH, ARENA> {
    const OFFSETS_FIT: () = assert!(ARENA <= u16::MAX as usize);

    pub const fn new() -> Self {
        let () = Self::OFFSETS_FIT;
        Self {
            entries: [Entry::empty(); DEPTH],
            head: 0,
            count: 0,
            arena: [0; ARENA],
            used: 0,
            waiting: 0,
            held: 0,
            expect: EXPECT_FIRST,
            skipping: false,
        }
    }

    /// Forget every entry (the connection ended, or cannot be answered).
    pub fn reset(&mut self) {
        let () = Self::OFFSETS_FIT;
        self.head = 0;
        self.count = 0;
        self.used = 0;
        self.waiting = 0;
        self.held = 0;
        self.expect = EXPECT_FIRST;
        self.skipping = false;
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Another command may be issued: there is an entry for it, and the
    /// arena is expected to hold its reply beside every one still owed, so
    /// a client that asks for more than it reads waits to ask rather than
    /// have answers refused.
    pub fn has_room(&self) -> bool {
        self.count == 0
            || (self.count < DEPTH && self.held + (self.waiting + 1) * self.expect <= ARENA)
    }

    /// The next reply owed has not arrived.
    pub fn head_waiting(&self) -> bool {
        self.count > 0 && !self.entries[self.head].ready
    }

    fn append(&mut self, e: Entry) -> Option<usize> {
        if self.count >= DEPTH {
            return None;
        }
        let i = (self.head + self.count) % DEPTH;
        self.entries[i] = e;
        self.count += 1;
        Some(i)
    }

    /// Take the next place for the command `corr`. `more`: further
    /// entries of the same batch follow. `false`: the ring is full.
    pub fn reserve(&mut self, corr: u64, tag: u8, more: bool) -> bool {
        self.append(Entry {
            corr,
            tag,
            more,
            ..Entry::empty()
        })
        .map(|_| self.waiting += 1)
        .is_some()
    }

    /// Take the next place with a reply already known. `false`: no room,
    /// and nothing was taken.
    pub fn push(&mut self, reply: &[u8]) -> bool {
        let Some(i) = self.append(Entry::empty()) else {
            return false;
        };
        if self.stash(i, reply) {
            return true;
        }
        self.count -= 1;
        false
    }

    fn awaited(&self, corr: u64) -> Option<usize> {
        (0..self.count)
            .map(|n| (self.head + n) % DEPTH)
            .find(|&i| self.entries[i].corr == corr && !self.entries[i].ready)
    }

    /// The tag of the command `corr`, while its reply is awaited here.
    pub fn tag(&self, corr: u64) -> Option<u8> {
        self.awaited(corr).map(|i| self.entries[i].tag)
    }

    /// The reply to the command `corr`. `failed`: an error that ends the
    /// batch the command is in, so nothing more of the batch is sent.
    pub fn fill(&mut self, corr: u64, reply: &[u8], failed: bool) -> Fill {
        let Some(i) = self.awaited(corr) else {
            return Fill::Unknown;
        };
        if !self.stash(i, reply) {
            return Fill::NoRoom;
        }
        self.entries[i].failed = failed;
        self.waiting -= 1;
        // A long reply is expected again at once, and forgotten slowly.
        self.expect = reply.len().max(self.expect - self.expect / 8);
        Fill::Kept
    }

    fn stash(&mut self, i: usize, reply: &[u8]) -> bool {
        if self.used + reply.len() > ARENA {
            self.compact();
        }
        let off = self.used;
        let Some(d) = self.arena.get_mut(off..off + reply.len()) else {
            return false;
        };
        d.copy_from_slice(reply);
        self.used += reply.len();
        self.held += reply.len();
        let e = &mut self.entries[i];
        e.off = off as u16;
        e.len = reply.len() as u16;
        e.ready = true;
        true
    }

    /// Release ready replies from the head into `out`, as far as it has
    /// room: a reply longer than the room left goes out in pieces, and
    /// nothing behind it is released before it. `true` when any entry
    /// was released or any byte moved.
    pub fn drain(&mut self, out: &mut [u8], out_len: &mut usize) -> bool {
        let mut moved = false;
        while self.count > 0 {
            let e = self.entries[self.head];
            if !e.ready {
                break;
            }
            let (off, len) = (e.off as usize, e.len as usize);
            if self.skipping {
                self.held -= len;
            } else {
                let n = len.min(out.len().saturating_sub(*out_len));
                let (Some(d), Some(s)) = (
                    out.get_mut(*out_len..*out_len + n),
                    self.arena.get(off..off + n),
                ) else {
                    break;
                };
                d.copy_from_slice(s);
                *out_len += n;
                self.held -= n;
                moved |= n > 0;
                if n < len {
                    let e = &mut self.entries[self.head];
                    e.off += n as u16;
                    e.len -= n as u16;
                    break;
                }
            }
            self.skipping = e.more && (self.skipping || e.failed);
            self.head = (self.head + 1) % DEPTH;
            self.count -= 1;
            moved = true;
        }
        if self.count == 0 {
            self.used = 0;
        }
        moved
    }

    /// Move the held replies down over released ones, lowest offset first,
    /// so each lands below where it was and over nothing still to move.
    fn compact(&mut self) {
        let mut used = 0usize;
        // Offsets of the entries still to move are at least `from`.
        let mut from = 0usize;
        loop {
            let next = (0..self.count)
                .map(|n| (self.head + n) % DEPTH)
                .filter(|&i| {
                    let e = &self.entries[i];
                    e.ready && e.len > 0 && e.off as usize >= from
                })
                .min_by_key(|&i| self.entries[i].off);
            let Some(i) = next else {
                break;
            };
            let (off, len) = (self.entries[i].off as usize, self.entries[i].len as usize);
            for k in 0..len {
                if let Some(&b) = self.arena.get(off + k) {
                    if let Some(d) = self.arena.get_mut(used + k) {
                        *d = b;
                    }
                }
            }
            self.entries[i].off = used as u16;
            from = off + len;
            used += len;
        }
        self.used = used;
    }
}

impl<const DEPTH: usize, const ARENA: usize> Default for ReplyRing<DEPTH, ARENA> {
    fn default() -> Self {
        Self::new()
    }
}

/// Bytes a queued frame's length takes ahead of it.
const FRAME_LEN: usize = 2;

/// Whole frames in arrival order, in `N` bytes.
pub struct FrameQueue<const N: usize> {
    buf: [u8; N],
    head: usize,
    tail: usize,
}

impl<const N: usize> FrameQueue<N> {
    pub const fn new() -> Self {
        Self {
            buf: [0; N],
            head: 0,
            tail: 0,
        }
    }

    pub fn reset(&mut self) {
        self.head = 0;
        self.tail = 0;
    }

    pub fn is_empty(&self) -> bool {
        self.head == self.tail
    }

    /// Queue one frame, given as the parts it is made of. `false`: no
    /// room, and nothing was queued.
    pub fn push(&mut self, parts: &[&[u8]]) -> bool {
        let len: usize = parts.iter().map(|p| p.len()).sum();
        if len > u16::MAX as usize {
            return false;
        }
        if self.tail + FRAME_LEN + len > N {
            self.compact();
        }
        let Some(d) = self.buf.get_mut(self.tail..self.tail + FRAME_LEN + len) else {
            return false;
        };
        // Byte by byte, as the moves below: a slice copy's length check
        // panics through a table a PIC module cannot relocate.
        let frame = (len as u16).to_le_bytes();
        let bytes = frame.iter().chain(parts.iter().flat_map(|p| p.iter()));
        for (d, b) in d.iter_mut().zip(bytes) {
            *d = *b;
        }
        self.tail += FRAME_LEN + len;
        true
    }

    /// The oldest frame, left in place.
    pub fn front(&mut self) -> Option<&mut [u8]> {
        if self.is_empty() {
            return None;
        }
        let h = self.head;
        let len = u16::from_le_bytes([*self.buf.get(h)?, *self.buf.get(h + 1)?]) as usize;
        self.buf.get_mut(h + FRAME_LEN..h + FRAME_LEN + len)
    }

    /// Drop the oldest frame.
    pub fn pop(&mut self) {
        let n = self.front().map_or(0, |f| FRAME_LEN + f.len());
        self.head += n;
        if self.head == self.tail {
            self.reset();
        }
    }

    fn compact(&mut self) {
        let (h, len) = (self.head, self.tail - self.head);
        if h == 0 {
            return;
        }
        for k in 0..len {
            if let Some(&b) = self.buf.get(h + k) {
                if let Some(d) = self.buf.get_mut(k) {
                    *d = b;
                }
            }
        }
        self.head = 0;
        self.tail = len;
    }
}

impl<const N: usize> Default for FrameQueue<N> {
    fn default() -> Self {
        Self::new()
    }
}
