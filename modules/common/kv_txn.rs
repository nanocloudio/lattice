//! The body of one `KV_OP_TXN`, built comparison by comparison and write
//! by write.
//!
//! ```text
//! [cmp_count:u16]  then per comparison [cmp_op:u8][klen:u16][key][witness:u64]
//! [then_count:u16] then per write      [op:u8][blen:u16][op body]
//! [else_count:u16 = 0]
//! ```
//!
//! A request larger than one KV request frame is discarded unread, so a
//! statement that sent one would wait out its deadline. The builder
//! therefore holds no more than a request can carry and refuses the
//! append that would pass it, which tells the caller to send what it has
//! or to refuse the statement.

// Values of `types::TXN_CMP_*` / `types::KV_OP_*`; the module mounting
// this file asserts they agree.
pub const CMP_MOD_EQUAL: u8 = 0x01;
pub const CMP_MOD_GREATER: u8 = 0x03;
pub const CMP_MOD_LESS: u8 = 0x04;
pub const OP_PUT: u8 = 0x02;
pub const OP_DELETE: u8 = 0x03;

/// Longest body one KV request carries.
pub const KV_BODY_MAX: usize = 4142;

/// The three counts a body always carries.
const COUNTS: usize = 6;
const REGION_MAX: usize = KV_BODY_MAX - COUNTS;

/// A position to [`TxnBody::rewind`] to, so a row whose writes do not all
/// fit leaves none of them behind.
#[derive(Clone, Copy)]
pub struct Mark {
    cmp_len: usize,
    cmp_count: u16,
    then_len: usize,
    then_count: u16,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct TxnBody {
    /// `[comparisons][writes]`, adjacent so their total is the bound.
    buf: [u8; REGION_MAX],
    cmp_len: usize,
    then_len: usize,
    cmp_count: u16,
    then_count: u16,
}

impl Default for TxnBody {
    fn default() -> Self {
        Self::new()
    }
}

impl TxnBody {
    pub const fn new() -> Self {
        Self {
            buf: [0; REGION_MAX],
            cmp_len: 0,
            then_len: 0,
            cmp_count: 0,
            then_count: 0,
        }
    }

    pub fn clear(&mut self) {
        self.cmp_len = 0;
        self.then_len = 0;
        self.cmp_count = 0;
        self.then_count = 0;
    }

    /// Whether it would write nothing.
    pub fn is_empty(&self) -> bool {
        self.then_count == 0
    }

    pub fn mark(&self) -> Mark {
        Mark {
            cmp_len: self.cmp_len,
            cmp_count: self.cmp_count,
            then_len: self.then_len,
            then_count: self.then_count,
        }
    }

    /// Drop everything appended since `m`.
    pub fn rewind(&mut self, m: Mark) {
        if m.cmp_len > self.cmp_len || m.then_len > self.then_len {
            return;
        }
        let shift = self.cmp_len - m.cmp_len;
        for i in m.cmp_len..m.cmp_len + m.then_len {
            self.buf[i] = self.buf[i + shift];
        }
        self.cmp_len = m.cmp_len;
        self.cmp_count = m.cmp_count;
        self.then_len = m.then_len;
        self.then_count = m.then_count;
    }

    fn used(&self) -> usize {
        self.cmp_len + self.then_len
    }

    /// Append one comparison. `false`: it does not fit.
    pub fn compare(&mut self, cmp: u8, key: &[u8], witness: u64) -> bool {
        let need = 1 + 2 + key.len() + 8;
        if self.used() + need > REGION_MAX || self.cmp_count == u16::MAX {
            return false;
        }
        let at = self.cmp_len;
        // Byte loops here and in `rewind`: `copy_within` carries a panic
        // message, and a module may not hold a pointer to one.
        for i in (at..at + self.then_len).rev() {
            self.buf[i + need] = self.buf[i];
        }
        let out = &mut self.buf[at..at + need];
        out[0] = cmp;
        out[1..3].copy_from_slice(&(key.len() as u16).to_le_bytes());
        out[3..3 + key.len()].copy_from_slice(key);
        out[3 + key.len()..].copy_from_slice(&witness.to_le_bytes());
        self.cmp_len += need;
        self.cmp_count += 1;
        true
    }

    /// Commit only if `key` is still the version a read answered at store
    /// revision `revision` returned: present, and not written since.
    pub fn unchanged_since(&mut self, key: &[u8], revision: u64) -> bool {
        self.compare(CMP_MOD_GREATER, key, 0)
            && self.compare(CMP_MOD_LESS, key, revision.saturating_add(1))
    }

    fn op(&mut self, op: u8, body: &[&[u8]]) -> bool {
        let blen: usize = body.iter().map(|p| p.len()).sum();
        let need = 1 + 2 + blen;
        if self.used() + need > REGION_MAX || self.then_count == u16::MAX {
            return false;
        }
        let mut at = self.used();
        self.buf[at] = op;
        self.buf[at + 1..at + 3].copy_from_slice(&(blen as u16).to_le_bytes());
        at += 3;
        for part in body {
            self.buf[at..at + part.len()].copy_from_slice(part);
            at += part.len();
        }
        self.then_len += need;
        self.then_count += 1;
        true
    }

    /// Append a PUT with no expiry. `false`: it does not fit.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> bool {
        self.op(
            OP_PUT,
            &[
                &(key.len() as u16).to_le_bytes(),
                key,
                &(value.len() as u32).to_le_bytes(),
                value,
                &[0u8; 1 + 8], // flags, expiry
            ],
        )
    }

    /// Append a single-key DELETE. `false`: it does not fit.
    pub fn delete(&mut self, key: &[u8]) -> bool {
        self.op(
            OP_DELETE,
            &[&1u16.to_le_bytes(), &(key.len() as u16).to_le_bytes(), key],
        )
    }

    /// Whether a PUT of `key` is already in the body: two rows of one
    /// statement or transaction at the same primary key, which the
    /// store's comparisons cannot see because neither is stored yet.
    pub fn puts(&self, key: &[u8]) -> bool {
        let mut at = self.cmp_len;
        let end = self.used();
        while at + 3 <= end {
            let op = self.buf[at];
            let blen = u16::from_le_bytes([self.buf[at + 1], self.buf[at + 2]]) as usize;
            let Some(body) = self.buf[..end].get(at + 3..at + 3 + blen) else {
                return false;
            };
            if op == OP_PUT && blen >= 2 {
                let klen = u16::from_le_bytes([body[0], body[1]]) as usize;
                if body.get(2..2 + klen) == Some(key) {
                    return true;
                }
            }
            at += 3 + blen;
        }
        false
    }

    /// Write the whole body to `out`: its length, or `None` if `out` is
    /// too short.
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        let cmps = &self.buf[..self.cmp_len];
        let thens = &self.buf[self.cmp_len..self.used()];
        let need = COUNTS + cmps.len() + thens.len();
        let out = out.get_mut(..need)?;
        out[..2].copy_from_slice(&self.cmp_count.to_le_bytes());
        let at = 2 + cmps.len();
        out[2..at].copy_from_slice(cmps);
        out[at..at + 2].copy_from_slice(&self.then_count.to_le_bytes());
        out[at + 2..need - 2].copy_from_slice(thens);
        out[need - 2..].copy_from_slice(&0u16.to_le_bytes());
        Some(need)
    }
}
