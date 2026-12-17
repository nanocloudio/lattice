//! Finishing the transactions whose coordinator did not.
//!
//! A pure machine, as `txn_coordinator.rs` is: it says what to send next and
//! is told the answer; `modules/app/txn_coordinator` moves the bytes. One pass
//! walks the transaction records of every range and every identity, and is for
//! each, under the identity it is stored with ([`Sweeper::identity`]):
//!
//! ```text
//!   Ask      an expired abort, to the record's home: is its time up, and
//!            what was decided? Undecided, it is aborted by that.
//!   Resolve  each key the record names, under the decision
//!   Settle   the record is deleted
//! ```
//!
//! Nothing here is decided from what the walk reads. It may come from a copy
//! that is behind, so it only says which records to ask about; the home
//! range's log answers, and each step is a command that changes nothing when
//! it has been done before. So any number of sweepers may be at the same
//! record, with its own coordinator too if that is slow rather than dead, and
//! any of them may stop anywhere: the next pass begins again at `Ask`. That a
//! record goes only when no intent needs it is `txn.rs`, "When a record
//! goes".
//!
//! One request is outstanding at a time, and a pass asks at most once about
//! each record it meets, so a pass ends however many there are and whatever
//! is added meanwhile. A record that answers with anything unexpected (its
//! range has no leader, is moving) is left for the next pass.

use super::coord::txn::internal_key::KS_TXN_RECORD;
use super::coord::{TransactionRecord, TxnStatus};
use super::types::{
    KV_OP_TXN_RECORD, KV_OP_TXN_RECORDS, KV_OP_TXN_RESOLVE, KV_RESULT_CAS_FAILED,
    KV_RESULT_INTEGER, KV_RESULT_OK, KV_RESULT_RANGE,
};

/// Records one page of the walk asks for. Deleting some shifts where the
/// next page starts on the disk store, so a pass may step over as many as it
/// deletes; [`Sweeper::deleted`] says whether to look again soon.
const PAGE_RECORDS: u16 = 4;
/// Bytes of one page: what the worker answers at most.
pub const PAGE_MAX: usize = 8192;

/// Where the sweep is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum At {
    /// Between passes.
    Rest,
    /// Asking for the next page.
    Walk,
    Ask,
    /// Resolving the key at this offset of the record's.
    Resolve(usize),
    Settle,
}

/// The sweep's state.
pub struct Sweeper {
    at: At,
    /// The walk's cursor for the next page. 0 past the first page: there is
    /// none.
    cursor: u64,
    page: [u8; PAGE_MAX],
    page_len: usize,
    /// Where the next record of the page begins, and how many are left.
    page_at: usize,
    left: u16,
    /// The record being finished, as the walk read it, and then its decision.
    record: TransactionRecord,
    /// The tenant, database and keyspace it is stored under.
    identity: [u32; 3],
    deleted: bool,
}

impl Sweeper {
    pub const fn new() -> Self {
        Self {
            at: At::Rest,
            cursor: 0,
            page: [0; PAGE_MAX],
            page_len: 0,
            page_at: 0,
            left: 0,
            record: TransactionRecord::EMPTY,
            identity: [0; 3],
            deleted: false,
        }
    }

    /// As [`Self::new`], in place: a state in a module's zeroed memory.
    pub fn init(&mut self) {
        self.at = At::Rest;
        self.cursor = 0;
        self.left = 0;
        self.record = TransactionRecord::EMPTY;
        self.identity = [0; 3];
        self.deleted = false;
    }

    /// Begin a pass, if none is under way.
    pub fn begin(&mut self) {
        if self.at == At::Rest {
            self.at = At::Walk;
            self.cursor = 0;
            self.deleted = false;
        }
    }

    /// Whether no pass is under way.
    pub fn at_rest(&self) -> bool {
        self.at == At::Rest
    }

    /// Whether the last pass deleted a record.
    pub fn deleted(&self) -> bool {
        self.deleted
    }

    /// The tenant, database and keyspace to send [`Self::request`] under. The
    /// walk answers for every one of them, whatever it is sent under.
    pub fn identity(&self) -> [u32; 3] {
        self.identity
    }

    /// The request to send now, its body written to `out`: its op and length.
    /// The same one until it is answered or given up. `None` at rest, or if
    /// `out` is too small for it.
    pub fn request(&self, out: &mut [u8]) -> Option<(u8, usize)> {
        let r = &self.record;
        let mut w = Put { out, at: 0 };
        let op = match self.at {
            At::Rest => return None,
            At::Walk => {
                w.key(&KS_TXN_RECORD.to_be_bytes())?;
                w.key(&(KS_TXN_RECORD + 1).to_be_bytes())?;
                w.bytes(&self.cursor.to_le_bytes())?;
                w.bytes(&PAGE_RECORDS.to_le_bytes())?;
                KV_OP_TXN_RECORDS
            }
            At::Ask | At::Settle => {
                let (id, home) = (r.transaction_id, r.home_range_id);
                let ask = if self.at == At::Ask {
                    TransactionRecord::expired_abort(id, home, r.epoch)
                } else {
                    TransactionRecord::settled(id, home, r.epoch, r.opened_at)
                };
                w.at = ask.encode(w.out)?;
                KV_OP_TXN_RECORD
            }
            At::Resolve(at) => {
                let (key, _) = r.key_at(at)?;
                w.bytes(&r.transaction_id.to_le_bytes())?;
                w.bytes(&r.home_range_id)?;
                w.bytes(&r.epoch.to_le_bytes())?;
                w.bytes(&[u8::from(r.status == TxnStatus::Committed)])?;
                w.bytes(&r.provisional_commit_timestamp.to_le_bytes())?;
                w.bytes(&1u16.to_le_bytes())?;
                w.key(key)?;
                KV_OP_TXN_RESOLVE
            }
        };
        Some((op, w.at))
    }

    /// The request's answer.
    pub fn on_answer(&mut self, result: u8, body: &[u8]) {
        match self.at {
            At::Rest => {}
            At::Walk => self.on_page(result, body),
            At::Ask => {
                let word = |at: usize| Some(u64::from_le_bytes(*body.get(at..)?.first_chunk()?));
                let status = body.first().and_then(|b| TxnStatus::from_u8(*b));
                let ruled = matches!(result, KV_RESULT_OK | KV_RESULT_CAS_FAILED);
                match (status.filter(|s| s.is_terminal()), word(1), word(9)) {
                    (Some(status), Some(0), Some(commit_ts)) if ruled => {
                        self.record.status = status;
                        self.record.provisional_commit_timestamp = commit_ts;
                        self.at = At::Resolve(0);
                    }
                    // Its coordinator has time left.
                    _ => self.next(),
                }
            }
            At::Resolve(at) => {
                let after = self.record.key_at(at).map(|(_, after)| after);
                match after.filter(|_| result == KV_RESULT_INTEGER) {
                    Some(after) if self.record.key_at(after).is_some() => {
                        self.at = At::Resolve(after);
                    }
                    Some(_) => self.at = At::Settle,
                    // Its intent may be left: so is the record.
                    None => self.next(),
                }
            }
            At::Settle => {
                self.deleted |= result == KV_RESULT_OK;
                self.next();
            }
        }
    }

    /// No answer came. What was asked may have been done, and is asked again
    /// by the next pass.
    pub fn on_unanswered(&mut self) {
        match self.at {
            At::Walk => self.at = At::Rest,
            _ => self.next(),
        }
    }

    /// `KV_RESULT_RANGE`: `[next_cursor:u64][count:u16]` and then
    /// `[klen:u16][key][vlen:u32][identity:12][record]` each.
    fn on_page(&mut self, result: u8, body: &[u8]) {
        let head = body
            .first_chunk::<8>()
            .zip(body.get(8..).and_then(|b| b.first_chunk::<2>()));
        let (Some((cursor, count)), Some(page), KV_RESULT_RANGE) =
            (head, self.page.get_mut(..body.len()), result)
        else {
            // A map that changed under the walk, or a store that cannot
            // answer: the next pass starts over.
            self.at = At::Rest;
            return;
        };
        page.copy_from_slice(body);
        self.page_len = body.len();
        self.page_at = 10;
        self.cursor = u64::from_le_bytes(*cursor);
        self.left = u16::from_le_bytes(*count);
        self.next();
    }

    /// Go on to the next record of the page that can be finished, or to the
    /// next page, or to rest.
    fn next(&mut self) {
        while self.left > 0 {
            self.left -= 1;
            let Some(record) = self.take() else {
                break;
            };
            // One that names no key is kept with nothing left to do.
            if let Some((identity, r)) = record.filter(|(_, r)| r.key_at(0).is_some()) {
                self.identity = identity;
                self.record = r;
                self.at = At::Ask;
                return;
            }
        }
        self.left = 0;
        self.at = if self.cursor == 0 { At::Rest } else { At::Walk };
    }

    /// The page's next entry: its identity and record, if that is what it is.
    /// `None` at the page's end.
    fn take(&mut self) -> Option<Option<([u32; 3], TransactionRecord)>> {
        let page = self.page.get(..self.page_len)?;
        let klen = u16::from_le_bytes(*page.get(self.page_at..)?.first_chunk()?);
        let vlen_at = self.page_at + 2 + usize::from(klen);
        let vlen = u32::from_le_bytes(*page.get(vlen_at..)?.first_chunk()?);
        let value = page.get(vlen_at + 4..)?.get(..vlen as usize)?;
        self.page_at = vlen_at + 4 + value.len();
        let Some((id, record)) = value.split_first_chunk::<12>() else {
            return Some(None);
        };
        let [a, b, c, d, e, f, g, h, i, j, k, l] = *id;
        let identity = [[a, b, c, d], [e, f, g, h], [i, j, k, l]].map(u32::from_be_bytes);
        Some(TransactionRecord::decode(record).map(|r| (identity, r)))
    }
}

impl Default for Sweeper {
    fn default() -> Self {
        Self::new()
    }
}

/// A body being written.
struct Put<'a> {
    out: &'a mut [u8],
    at: usize,
}

impl Put<'_> {
    fn bytes(&mut self, b: &[u8]) -> Option<()> {
        let end = self.at + b.len();
        self.out.get_mut(self.at..end)?.copy_from_slice(b);
        self.at = end;
        Some(())
    }

    /// `[len:u16][key]`.
    fn key(&mut self, k: &[u8]) -> Option<()> {
        self.bytes(&u16::try_from(k.len()).ok()?.to_le_bytes())?;
        self.bytes(k)
    }
}
