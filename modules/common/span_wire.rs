//! The wire forms of a span's move: what the range supervisor sends
//! (`range_move.rs`) and the store reads (`span_move.rs`, which says what
//! each op does). Mounted by both; no I/O, no allocation, no panic path.

/// Bytes of `[tenant][database][keyspace]` in front of a stored key.
pub const IDENTITY_LEN: usize = 12;
/// Longest stored key and value (`kv_store::MAX_KEY_LEN`, `MAX_VALUE_LEN`).
pub const KEY_MAX: usize = 2584;
pub const VALUE_MAX: usize = 4096;

/// The range supervisor's own records (`[KS_LIFECYCLE_OP][..]`). They live
/// in partition 0 whatever the map says, so no gate covers them and no move
/// carries them.
pub const KS_LIFECYCLE_OP: u32 = 0x8000_0008;

/// A page's head: `[src_revision:u64][src_clock_ms:u64][last:u8][count:u16]`.
pub const PAGE_HEAD: usize = 8 + 8 + 1 + 2;
/// A page record's bytes besides its key and value:
/// `[identity:12][key_len:u16][key][value_len:u32][value][version:u64]`
/// `[lease:u64][expiry_ms:u64][commit_ts:u64][flags:u8]`.
pub const PAGE_RECORD_FIXED: usize = IDENTITY_LEN + 2 + 4 + 8 + 8 + 8 + 8 + 1;
/// The largest op body `KV_OP_PART` assembles: a page of one record of
/// the largest key and value, in its `SPAN_WRITE` or `RESTORE`.
pub const PART_OP_MAX: usize = 32 + PAGE_HEAD + PAGE_RECORD_FIXED + KEY_MAX + VALUE_MAX;
/// Parts one op is cut into at most.
pub const PARTS_MAX: u8 = 8;
/// A `KV_OP_PART` body's head:
/// `[stream:u64][seq:u64][idx:u8][count:u8][inner_op:u8]`.
pub const PART_HEAD: usize = 8 + 8 + 1 + 1 + 1;
/// Bytes one part carries at most.
pub const PART_BYTES_MAX: usize = 1900;

/// `KV_OP_SPAN_GATE` actions: body `[action:u8][serial:u64]`
/// `[start_len:u16][start][end_len:u16][end][ts:u64]`, an empty bound
/// unbounded and `ts` 0 but for [`GATE_OPEN`].
/// Answered `KV_RESULT_OK` with
/// `[more:u8][seq:u64][done:u8][cursor_len:u16][cursor][ts:u64]`: `more` as
/// each action says, then how far this move's import has come (zeros when it
/// has none), then the commit timestamp of this command.
///
/// Open the import of a span here.
pub const GATE_IMPORT: u8 = 1;
/// Refuse writes to a span. Itself refused (`KV_RESULT_TXN_PENDING`, and no
/// fence is raised) while a transaction's intent is in the span: the
/// intent's outcome must be in the copy.
pub const GATE_FENCE: u8 = 2;
/// The fenced span has left for good. The answer's `ts` is above every
/// timestamp this store has stamped, and above all it has told a feed of the
/// span is closed: no reader is answered for the span after this command.
pub const GATE_MOVED: u8 = 3;
/// The import is complete and the span is served here. Refused unless the
/// second pass has been copied whole. `ts` is the source's at
/// [`GATE_MOVED`]: whatever is written here from now on is stamped above it.
pub const GATE_OPEN: u8 = 4;
/// Give the move up at its source: the fence falls.
pub const GATE_LIFT: u8 = 5;
/// Give the move up at its target: the span is not served here. `more`:
/// records of it may have been copied ([`GATE_DROP`] removes them).
pub const GATE_CANCEL: u8 = 6;
/// Delete a batch of records of a span that left, or was never served.
/// `more`: some remain.
pub const GATE_DROP: u8 = 7;

/// The passes of a copy: the high half of a `SPAN_WRITE`'s `seq`.
pub const PASS_OPEN: u32 = 1;
pub const PASS_FENCED: u32 = 2;

/// `seq` of page `n` (from 1) of `pass`.
pub const fn seq_of(pass: u32, n: u32) -> u64 {
    ((pass as u64) << 32) | n as u64
}

// ── Reading and writing bytes ─────────────────────────────────────────

/// Takes fields off the front of a body.
pub struct Reader<'a> {
    pub left: &'a [u8],
}

impl<'a> Reader<'a> {
    pub fn new(left: &'a [u8]) -> Self {
        Self { left }
    }

    pub fn bytes(&mut self, n: usize) -> Option<&'a [u8]> {
        let (a, b) = self.left.split_at_checked(n)?;
        self.left = b;
        Some(a)
    }

    pub fn u8(&mut self) -> Option<u8> {
        match self.bytes(1)? {
            [a] => Some(*a),
            _ => None,
        }
    }

    pub fn u16(&mut self) -> Option<u16> {
        match self.bytes(2)? {
            [a, b] => Some(u16::from_le_bytes([*a, *b])),
            _ => None,
        }
    }

    pub fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.bytes(4)?.try_into().ok()?))
    }

    pub fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.bytes(8)?.try_into().ok()?))
    }

    /// `[len:u16][bytes]`.
    pub fn key(&mut self) -> Option<&'a [u8]> {
        let n = self.u16()?;
        self.bytes(usize::from(n))
    }
}

/// Puts fields at the end of what a buffer holds.
pub struct Writer<'a> {
    pub buf: &'a mut [u8],
    pub at: usize,
}

impl<'a> Writer<'a> {
    pub fn new(buf: &'a mut [u8]) -> Self {
        Self { buf, at: 0 }
    }

    /// All of `b`, or nothing and `None`.
    pub fn bytes(&mut self, b: &[u8]) -> Option<()> {
        let end = self.at.checked_add(b.len())?;
        for (d, s) in self.buf.get_mut(self.at..end)?.iter_mut().zip(b) {
            *d = *s;
        }
        self.at = end;
        Some(())
    }

    pub fn key(&mut self, k: &[u8]) -> Option<()> {
        self.bytes(&u16::try_from(k.len()).ok()?.to_le_bytes())?;
        self.bytes(k)
    }
}

pub struct PageRecord<'a> {
    pub ident: &'a [u8],
    pub user: &'a [u8],
    pub value: &'a [u8],
    pub version: u64,
    pub lease: u64,
    pub expiry_ms: u64,
    pub commit_ts: u64,
    pub flags: u8,
}

pub fn take_record<'a>(r: &mut Reader<'a>) -> Option<PageRecord<'a>> {
    let ident = r.bytes(IDENTITY_LEN)?;
    let user = r.key()?;
    let n = r.u32()?;
    let rec = PageRecord {
        ident,
        user,
        value: r.bytes(n as usize)?,
        version: r.u64()?,
        lease: r.u64()?,
        expiry_ms: r.u64()?,
        commit_ts: r.u64()?,
        flags: r.u8()?,
    };
    (user.len() + IDENTITY_LEN <= KEY_MAX && rec.value.len() <= VALUE_MAX).then_some(rec)
}

/// A page's last record's stored key into `out` — the `after` of the next
/// page — and whether the page is its pass's last. `None` when the page is
/// malformed, or ends nothing (no record, and more to come).
pub fn page_end(page: &[u8], out: &mut [u8]) -> Option<(usize, bool)> {
    let mut r = Reader::new(page);
    r.bytes(16)?;
    let last = r.u8()? != 0;
    let count = r.u16()?;
    if count == 0 && !last {
        return None;
    }
    let mut end = None;
    for _ in 0..count {
        end = Some(take_record(&mut r)?);
    }
    if !r.left.is_empty() {
        return None;
    }
    let mut w = Writer::new(out);
    if let Some(e) = end {
        w.bytes(e.ident)?;
        w.bytes(e.user)?;
    }
    Some((w.at, last))
}
