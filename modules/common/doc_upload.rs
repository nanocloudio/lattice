//! A document request that arrives in parts (`wire::MSG_PART`).
//!
//! A receiver has one buffer to put such a request together in, and many
//! connections that may send one. One connection holds the buffer at a
//! time: another upload that starts meanwhile is refused as busy, and the
//! rest of its parts are passed over. The holder keeps the buffer only
//! while its parts arrive. One that stops for [`UPLOAD_STALL_MS`] is
//! refused, and one whose connection ends is forgotten, so the buffer
//! cannot be held by a client that will never finish.
//!
//! Mounted beside the module's `wire` and `doc_exec` (reached through
//! `super`).

use super::doc_exec::{
    conn_at, DOC_REQUEST_HEAD, OUT_BUSY, OUT_MALFORMED, OUT_TOO_LARGE, REQUEST_CONN_AT,
};
use super::wire::{PartError, Reassembly, PART_HEAD};

/// How long an upload may go without a part before it is given up. A part
/// is at most one channel frame, which a slow link still carries well
/// inside this.
pub const UPLOAD_STALL_MS: u64 = 10_000;

/// A request's head: what an answer to it needs.
pub type Head = [u8; DOC_REQUEST_HEAD];

/// What a part made of the upload.
pub enum Taken {
    /// Nothing to do yet.
    More,
    /// The request is whole in the buffer, this long.
    Whole(usize),
    /// The request with this head is answered this outcome.
    Refused(u8, Head),
}

/// The upload that holds the buffer, if any.
pub struct Upload {
    parts: Reassembly,
    /// The channel its parts come on, and their stream there.
    src: u8,
    stream: u32,
    head: Head,
    /// When its last part came.
    at_ms: u64,
}

impl Upload {
    /// Take one part of a `msg_type` message from channel `src` into
    /// `buf`. `free` is whether the buffer may be written at all: it is
    /// not while a whole request waits in it.
    pub fn take(
        &mut self,
        src: u8,
        msg_type: u8,
        part: &[u8],
        buf: &mut [u8],
        free: bool,
        now_ms: u64,
    ) -> Taken {
        let word = |at: usize| -> Option<u32> {
            Some(u32::from_le_bytes(part.get(at..at + 4)?.try_into().ok()?))
        };
        let (Some(stream), Some(offset), Some(&kind)) = (word(0), word(4), part.get(12)) else {
            return Taken::More;
        };
        if offset == 0 {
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
            if !free || self.parts.active() {
                return Taken::Refused(OUT_BUSY, head);
            }
            self.src = src;
            self.stream = stream;
            self.head = head;
        } else if !self.parts.active() || src != self.src || stream != self.stream {
            // The rest of an upload refused or given up.
            return Taken::More;
        }
        self.at_ms = now_ms;
        match self.parts.take(part, buf) {
            Ok(Some((_, n))) => Taken::Whole(n),
            Ok(None) => Taken::More,
            Err(PartError::TooLarge) => Taken::Refused(OUT_TOO_LARGE, self.head),
            Err(_) => Taken::Refused(OUT_MALFORMED, self.head),
        }
    }

    /// Give up an upload no part of has come for too long: the channel it
    /// came on and its head. Asked once what had arrived has been taken.
    pub fn stalled(&mut self, now_ms: u64) -> Option<(u8, Head)> {
        if !self.parts.active() || now_ms.saturating_sub(self.at_ms) <= UPLOAD_STALL_MS {
            return None;
        }
        self.parts.reset();
        Some((self.src, self.head))
    }

    /// Connection `conn` of channel `src` is gone, and its upload with it.
    pub fn end(&mut self, src: u8, conn: u32) {
        if src == self.src && conn_at(&self.head, REQUEST_CONN_AT) == Some(conn) {
            self.parts.reset();
        }
    }
}
