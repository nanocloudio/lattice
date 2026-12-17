//! A backup's records as one stream of bytes, cut into artifacts and put
//! back together.
//!
//! The stream is the snapshot's records in key order, each in
//! `KV_OP_RESTORE`'s form. An artifact is the next [`ARTIFACT_MAX`] bytes of
//! it, wherever that cuts: an artifact is written by one consensus command,
//! which is smaller than the largest record the store holds. A restore joins
//! the artifacts and sends whole records on, as many as one command carries,
//! or one that no command carries in parts (`KV_OP_PART`).
//!
//! No I/O, no allocation, no panic path. Mounted beside `types.rs` and
//! `span_wire.rs`.

use crate::span_wire::{Reader, Writer, IDENTITY_LEN, KEY_MAX, PART_BYTES_MAX, VALUE_MAX};
use crate::types::{KV_OP_PART, KV_OP_RESTORE, RESTORE_META_LEN};

/// The longest user key: the store keeps its identity in front of it.
pub const USER_KEY_MAX: usize = KEY_MAX - IDENTITY_LEN;
/// Bytes of one artifact: with its key and the PUT around it, within one
/// consensus command.
pub const ARTIFACT_MAX: usize = 1900;
/// The largest command body a restore sends, one consensus command less its
/// heads.
pub const COMMAND_MAX: usize = 1990;
/// A `KV_OP_RESTORE` body's head: `[fence:u64][snapshot:u64][count:u16]`.
const RESTORE_HEAD: usize = 8 + 8 + 2;
/// The largest record.
const RECORD_MAX: usize = 2 + USER_KEY_MAX + 4 + VALUE_MAX + RESTORE_META_LEN;
const STREAM_MAX: usize = ARTIFACT_MAX + RECORD_MAX;
/// This module's `KV_OP_PART` stream (the range supervisor's is 1).
const PART_STREAM: u64 = 2;

/// The least key after `key`, into `out`: its length, 0 when there is none.
/// A key of the greatest length has no successor by one more byte, so its
/// last byte that can go up does.
pub fn successor(key: &[u8], out: &mut [u8; USER_KEY_MAX]) -> usize {
    for (d, s) in out.iter_mut().zip(key) {
        *d = *s;
    }
    if key.len() < USER_KEY_MAX {
        if let Some(b) = out.get_mut(key.len()) {
            *b = 0;
        }
        return key.len() + 1;
    }
    for at in (0..USER_KEY_MAX).rev() {
        if let Some(b) = out.get_mut(at).filter(|b| **b < u8::MAX) {
            *b += 1;
            return at + 1;
        }
    }
    0
}

/// What [`RecordStream::command`] made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// `op` with a body of `len` bytes.
    Send { op: u8, len: usize },
    /// No whole record is here: the next artifact has the rest.
    More,
    /// What is here is no record.
    Corrupt,
}

/// The bytes of the stream held: read and not yet in an artifact, or out of
/// an artifact and not yet restored.
pub struct RecordStream {
    buf: [u8; STREAM_MAX],
    len: usize,
    /// The command under way covers this many bytes and records.
    covers: usize,
    records: u16,
    /// Its number, and the part to send next.
    seq: u64,
    part: u8,
    parts: u8,
}

impl Default for RecordStream {
    fn default() -> Self {
        Self::new()
    }
}

impl RecordStream {
    pub const fn new() -> Self {
        Self {
            buf: [0; STREAM_MAX],
            len: 0,
            covers: 0,
            records: 0,
            seq: 1,
            part: 0,
            parts: 1,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// `bytes` at the end. `false`, and nothing taken, when they do not fit.
    pub fn push(&mut self, bytes: &[u8]) -> bool {
        let end = self.len + bytes.len();
        let Some(to) = self.buf.get_mut(self.len..end) else {
            return false;
        };
        for (d, s) in to.iter_mut().zip(bytes) {
            *d = *s;
        }
        self.len = end;
        true
    }

    /// One entry of a `KV_OP_RANGE_META` answer: key, value and metadata,
    /// which is a `KV_OP_RESTORE` record but for its flags byte.
    pub fn push_entry(&mut self, entry: &[u8]) -> bool {
        self.len + entry.len() < STREAM_MAX && self.push(entry) && self.push(&[0])
    }

    /// The next artifact: none until there is a full one, then (`last`)
    /// whatever is left.
    pub fn artifact(&self, last: bool) -> Option<&[u8]> {
        match self.len {
            0 => None,
            n if n < ARTIFACT_MAX && !last => None,
            n => self.buf.get(..n.min(ARTIFACT_MAX)),
        }
    }

    /// Drop the first `n` bytes.
    pub fn drop_front(&mut self, n: usize) {
        let left = self.len.saturating_sub(n);
        for i in 0..left {
            let b = self.buf.get(n + i).copied().unwrap_or(0);
            if let Some(d) = self.buf.get_mut(i) {
                *d = b;
            }
        }
        self.len = left;
    }

    /// The records at the front that one command carries: their bytes and
    /// count. At least one, however large; `(0, 0)` when none is whole.
    fn front(&self) -> Option<(usize, u16)> {
        let held = self.buf.get(..self.len)?;
        let (mut at, mut count) = (0usize, 0u16);
        while at < held.len() {
            let rest = held.get(at..)?;
            let mut r = Reader::new(rest);
            let Some(klen) = r.u16().map(usize::from) else {
                break;
            };
            if klen == 0 || klen > USER_KEY_MAX {
                return None;
            }
            if r.bytes(klen).is_none() {
                break;
            }
            let Some(vlen) = r.u32().map(|v| v as usize) else {
                break;
            };
            if vlen > VALUE_MAX {
                return None;
            }
            let n = 2 + klen + 4 + vlen + RESTORE_META_LEN;
            if n > rest.len() || (count > 0 && RESTORE_HEAD + at + n > COMMAND_MAX) {
                break;
            }
            at += n;
            count += 1;
        }
        Some((at, count))
    }

    /// The next command of the restore into `out` ([`COMMAND_MAX`] bytes):
    /// the records at the front, under `fence` at `snapshot`. The same one
    /// until [`taken`](Self::taken).
    pub fn command(&mut self, fence: u64, snapshot: u64, out: &mut [u8]) -> Next {
        let Some((covers, records)) = self.front() else {
            return Next::Corrupt;
        };
        if records == 0 {
            return Next::More;
        }
        (self.covers, self.records) = (covers, records);
        match self.encode(fence, snapshot, out) {
            Some((op, len)) => Next::Send { op, len },
            None => Next::Corrupt,
        }
    }

    fn encode(&mut self, fence: u64, snapshot: u64, out: &mut [u8]) -> Option<(u8, usize)> {
        let body = self.buf.get(..self.covers)?;
        let whole = RESTORE_HEAD + body.len();
        let mut w = Writer::new(out);
        if whole <= COMMAND_MAX {
            self.parts = 1;
            head(&mut w, fence, snapshot, self.records)?;
            w.bytes(body)?;
            return Some((KV_OP_RESTORE, w.at));
        }
        self.parts = u8::try_from(whole.div_ceil(PART_BYTES_MAX)).ok()?;
        w.bytes(&PART_STREAM.to_le_bytes())?;
        w.bytes(&self.seq.to_le_bytes())?;
        w.bytes(&[self.part, self.parts, KV_OP_RESTORE])?;
        // The parts are of the head and the records together.
        let from = usize::from(self.part) * PART_BYTES_MAX;
        let to = (from + PART_BYTES_MAX).min(whole);
        if self.part == 0 {
            head(&mut w, fence, snapshot, self.records)?;
        }
        w.bytes(body.get(from.max(RESTORE_HEAD) - RESTORE_HEAD..to - RESTORE_HEAD)?)?;
        Some((KV_OP_PART, w.at))
    }

    /// The store took the command. The records it placed, when it was the
    /// last of its op: they are dropped here.
    pub fn taken(&mut self) -> Option<u16> {
        self.part += 1;
        if self.part < self.parts {
            return None;
        }
        self.part = 0;
        self.seq += 1;
        self.drop_front(self.covers);
        Some(self.records)
    }

    /// The store does not have the parts before this one: send them again.
    pub fn restart(&mut self) {
        self.part = 0;
    }
}

fn head(w: &mut Writer<'_>, fence: u64, snapshot: u64, records: u16) -> Option<()> {
    w.bytes(&fence.to_le_bytes())?;
    w.bytes(&snapshot.to_le_bytes())?;
    w.bytes(&records.to_le_bytes())
}

/// A restore's first command: no records, which fences a fresh store and
/// carries it past `snapshot`. Parts of a record may not come first, since
/// what they leave in the store would make it one that was written.
pub fn opening(fence: u64, snapshot: u64, out: &mut [u8]) -> Option<usize> {
    let mut w = Writer::new(out);
    head(&mut w, fence, snapshot, 0)?;
    Some(w.at)
}
