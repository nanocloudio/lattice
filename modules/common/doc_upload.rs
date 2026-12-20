//! Document requests that arrive in parts (`wire::MSG_PART`).
//!
//! A receiver has many connections that may each send one, and their parts
//! come interleaved on one channel. Up to [`UPLOADS_MAX`] are put together
//! side by side, each in a buffer of its own; one that starts with all of
//! them taken is refused as busy, and the rest of its parts are passed over.
//! An upload keeps its buffer only while its parts arrive. One that stops
//! for [`UPLOAD_STALL_MS`] is refused, and one whose connection ends is
//! forgotten, so no buffer can be held by a client that will never finish.
//! One that is whole holds it until the receiver has dealt with it.
//!
//! Mounted beside the module's `wire`, `doc_buf` and `doc_exec` (reached
//! through `super`).

#[cfg(feature = "big")]
use super::doc_buf::DocArena;
use super::doc_buf::DocBuf;
use super::doc_exec::{
    conn_at, DOC_REQUEST_HEAD, OUT_BUSY, OUT_MALFORMED, OUT_TOO_LARGE, REQUEST_CONN_AT,
};
use super::wire::{PartError, Reassembly, PART_HEAD};

/// Uploads put together at once, each in a buffer the size of the largest
/// request.
pub const UPLOADS_MAX: usize = 4;
/// How long an upload may go without a part before it is given up. A part
/// is at most one channel frame, which a slow link still carries well
/// inside this.
pub const UPLOAD_STALL_MS: u64 = 10_000;

/// A request's head: what an answer to it needs.
pub type Head = [u8; DOC_REQUEST_HEAD];

/// What a part made of its upload.
pub enum Taken {
    /// Nothing to do yet.
    More,
    /// The request is whole, in this slot.
    Whole(usize),
    /// The request with this head is answered this outcome.
    Refused(u8, Head),
}

/// One upload, or room for one.
struct Slot<const N: usize> {
    parts: Reassembly,
    /// The channel its parts come on, and their stream there.
    src: u8,
    stream: u32,
    head: Head,
    /// When its last part came.
    at_ms: u64,
    /// The length of the whole request held, and its place among them (0:
    /// none is).
    len: usize,
    whole: u64,
    buf: DocBuf<N>,
}

/// The uploads under way. All zero is none.
pub struct Uploads<const N: usize> {
    slots: [Slot<N>; UPLOADS_MAX],
    /// How many have become whole.
    wholes: u64,
}

impl<const N: usize> Uploads<N> {
    /// The bytes the big build carves for them.
    pub const BYTES: usize = UPLOADS_MAX * N;

    /// Carve every buffer from `arena`: `false` when it is short.
    #[cfg(feature = "big")]
    pub fn carve(&mut self, arena: &mut DocArena) -> bool {
        self.slots.iter_mut().all(|s| s.buf.carve(arena))
    }

    /// Take one part of a `msg_type` message from channel `src`.
    pub fn take(&mut self, src: u8, msg_type: u8, part: &[u8], now_ms: u64) -> Taken {
        let word = |at: usize| -> Option<u32> {
            Some(u32::from_le_bytes(part.get(at..at + 4)?.try_into().ok()?))
        };
        let (Some(stream), Some(offset), Some(&kind)) = (word(0), word(4), part.get(12)) else {
            return Taken::More;
        };
        let own = self
            .slots
            .iter()
            .position(|s| s.parts.active() && s.src == src && s.stream == stream);
        let i = if offset == 0 {
            // The first part holds the whole head; without one there is no
            // one to answer.
            let Some(h) = part.get(PART_HEAD..PART_HEAD + DOC_REQUEST_HEAD) else {
                return Taken::More;
            };
            let mut head = [0u8; DOC_REQUEST_HEAD];
            head.copy_from_slice(h);
            if kind != msg_type {
                return Taken::More;
            }
            let free = |s: &Slot<N>| !s.parts.active() && s.whole == 0;
            let Some(i) = own.or_else(|| self.slots.iter().position(free)) else {
                return Taken::Refused(OUT_BUSY, head);
            };
            let s = &mut self.slots[i];
            s.src = src;
            s.stream = stream;
            s.head = head;
            i
        } else if let Some(i) = own {
            i
        } else {
            // The rest of an upload refused or given up.
            return Taken::More;
        };
        let s = &mut self.slots[i];
        s.at_ms = now_ms;
        match s.parts.take(part, &mut s.buf) {
            Ok(Some((_, n))) => {
                self.wholes += 1;
                s.whole = self.wholes;
                s.len = n;
                Taken::Whole(i)
            }
            Ok(None) => Taken::More,
            Err(PartError::TooLarge) => Taken::Refused(OUT_TOO_LARGE, s.head),
            Err(_) => Taken::Refused(OUT_MALFORMED, s.head),
        }
    }

    /// The whole request that has waited longest: its slot and channel.
    pub fn next(&self) -> Option<(usize, u8)> {
        let whole = self.slots.iter().enumerate().filter(|(_, s)| s.whole != 0);
        whole.min_by_key(|(_, s)| s.whole).map(|(i, s)| (i, s.src))
    }

    /// The whole request in slot `i`.
    pub fn request(&self, i: usize) -> &[u8] {
        let s = self.slots.get(i);
        s.and_then(|s| s.buf.get(..s.len)).unwrap_or(&[])
    }

    /// Slot `i`'s request has been dealt with.
    pub fn release(&mut self, i: usize) {
        if let Some(s) = self.slots.get_mut(i) {
            s.whole = 0;
        }
    }

    /// Give up an upload no part of has come for too long: the channel it
    /// came on and its head. Asked once what had arrived has been taken.
    pub fn stalled(&mut self, now_ms: u64) -> Option<(u8, Head)> {
        let over =
            |s: &&mut Slot<N>| s.parts.active() && now_ms.saturating_sub(s.at_ms) > UPLOAD_STALL_MS;
        let s = self.slots.iter_mut().find(over)?;
        s.parts.reset();
        Some((s.src, s.head))
    }

    /// When [`Self::stalled`] next gives an upload up, on the clock its
    /// parts were stamped with: `None` while no upload is part-way.
    pub fn stall_at(&self) -> Option<u64> {
        let active = self.slots.iter().filter(|s| s.parts.active());
        active
            .map(|s| s.at_ms.saturating_add(UPLOAD_STALL_MS + 1))
            .min()
    }

    /// Connection `conn` of channel `src` is gone, and its uploads with it.
    pub fn end(&mut self, src: u8, conn: u32) {
        for s in &mut self.slots {
            if s.src == src && conn_at(&s.head, REQUEST_CONN_AT) == Some(conn) {
                s.parts.reset();
            }
        }
    }
}
