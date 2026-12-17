//! Cross-range transaction contracts.
//!
//! The durable record shapes and the *decision rules*
//! for cross-range serializable transactions. This file is contracts
//! only — no ports, no I/O, no routing, no module. The transaction
//! coordinator module is a later slice; it will be a thin pump over the
//! functions defined here, in the same relationship `timestamp_allocator`
//! has to `mvcc.rs`.
//!
//! The protocol's shape is fixed, and two of its rules are
//! the whole reason this file exists. First: replicate the final
//! participant proof and `COMMITTED` state in the
//! home range, and **treat that home transaction record as the
//! decision authority** — readers that encounter an intent consult,
//! push, or help resolve the authoritative transaction record.
//! Second: if the client cannot learn the result before deadline, the
//! response must say that delivery is indeterminate, not that the
//! transaction necessarily failed.
//!
//! Those become [`resolve_intent`] and [`retry_class_for`] respectively.
//!
//! ## What is authoritative, and what is only a hint
//!
//! - The [`TransactionRecord`] in the **home range** is the sole
//!   authority for the outcome. Nothing else decides:
//!   not the client's disconnect, not a participant's local view, not
//!   the presence or absence of an intent, not elapsed wall time.
//! - An [`IntentRecord`] in a participant range is a *provisional* value
//!   plus a **pointer to that authority**. It carries `home_range_id` for
//!   exactly one purpose: a reader that trips over an intent must know
//!   where to go and ask.
//! - An intent whose identity does not match the record it was resolved
//!   against never produces a value. It produces a typed error
//!   ([`IntentResolution::WrongTransaction`] /
//!   [`IntentResolution::StaleEpoch`]) and the reader fails closed.
//!
//! ## The one thing that must never happen
//!
//! The rule that *intents needed by an undecided transaction cannot
//! be compacted or lost* has a reader-side twin that this file makes
//! executable: **an undecided intent must never resolve to "absent".**
//! Resolving `PENDING`/`STAGING` to absent silently loses a write that
//! may still commit, and no later step can detect it. So
//! [`IntentResolution::Pending`] is a distinct answer meaning *go consult
//! or push the home record*, and [`IntentResolution::is_absent`] is true
//! for `Abort` and for nothing else.
//!
//! ## Timestamps are leased, never invented
//!
//! `read_timestamp` and `provisional_commit_timestamp` are logical MVCC
//! timestamps that must come from a `mvcc::TimestampLease` held by
//! the coordinator. A coordinator that invents a timestamp breaks
//! serializability in a way no downstream check can catch, so
//! [`timestamps_leased`] is provided to assert the pairing explicitly
//! against the leases, and zero is rejected everywhere as "never leased"
//! (a lease covering timestamp 0 is not issuable: the allocator's first
//! interval starts at its committed high water and grants are cut above
//! it).
//!
//! Golden vectors: `tests/contract_txn.rs`. [`TransactionRecord`] and
//! [`IntentRecord`] are replicated, persistent formats. If a change here
//! makes a vector fail, the vector is what gets updated — and every
//! deployment carrying the old bytes is rebuilt from empty. There is no
//! version field to bump and no migration path: the formats change in
//! place. [`TXN_RECORD_TAG`] and [`INTENT_RECORD_TAG`] are fixed
//! corruption checks, never discriminators between two live layouts.

#[path = "db_context.rs"]
pub mod db_context;
#[path = "internal_key.rs"]
pub mod internal_key;
#[path = "mvcc.rs"]
pub mod mvcc;

pub use db_context::RetryClass;
pub use internal_key::ValueKind;
pub use mvcc::TimestampLease;

/// Fixed leading tag on an encoded [`TransactionRecord`]. This is a
/// CORRUPTION CHECK, not a version: it never changes, and a decoder
/// that sees anything else is looking at bytes that are not a
/// transaction record. When the layout changes, the layout changes —
/// there is no second layout to tell apart from this one.
pub const TXN_RECORD_TAG: u16 = 0x5852; // "RX"
/// The same fixed tag for [`IntentRecord`]. Distinct from
/// [`TXN_RECORD_TAG`] so that an intent read where a transaction record
/// was expected — the two live in different ranges — fails closed
/// rather than decoding into plausible garbage.
pub const INTENT_RECORD_TAG: u16 = 0x5849; // "IX"

/// Hard ceiling on participants in one cross-range transaction.
///
/// This is a *format* bound, not a policy knob: it fixes the record's
/// maximum encoded size, so it can only change with a version bump.
/// [`TxnLimits::max_participants`] is the policy knob and may only ever
/// be configured at or below this value.
pub const MAX_PARTICIPANTS: usize = 8;

/// Wire length of one participant entry: `[range_id:16][generation:u32]
/// [prepared:u8]`.
pub const PARTICIPANT_WIRE_LEN: usize = 21;
/// Fixed part of an encoded [`TransactionRecord`]: header + every field
/// except the participants and the keys.
pub const TXN_RECORD_FIXED_WIRE_LEN: usize = 89;
/// Bytes of keys a record names, each `[len:u16][key]`. A format bound as
/// [`MAX_PARTICIPANTS`] is: a transaction whose keys do not fit cannot be
/// finished by anyone but its coordinator.
pub const TXN_KEYS_MAX: usize = 512;
/// Largest possible encoded [`TransactionRecord`].
pub const TXN_RECORD_MAX_WIRE_LEN: usize =
    TXN_RECORD_FIXED_WIRE_LEN + MAX_PARTICIPANTS * PARTICIPANT_WIRE_LEN + TXN_KEYS_MAX;
/// Encoded length of an [`IntentRecord`] — fixed, no variable part.
pub const INTENT_WIRE_LEN: usize = 49;

// ── Status ────────────────────────────────────────────────────────────

/// Cross-range transaction status. The status byte in the home
/// record IS the outcome; there is no other place to look.
///
/// Discriminants start at 1 so a zeroed buffer never decodes as a valid
/// status — a zeroed record is not "a pending transaction", it is
/// garbage, and [`TxnStatus::from_u8`] says so.
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TxnStatus {
    /// Reads and intent replication in progress. Undecided.
    Pending = 1,
    /// All participants asked to prepare; proof not yet complete.
    /// **Still undecided** — staging is a step towards a decision, not a
    /// decision. A reader that treats `Staging` as committed reads a
    /// value that may never exist.
    Staging = 2,
    /// Durably committed. TERMINAL: no transition leaves this state.
    Committed = 3,
    /// Durably aborted. TERMINAL: no transition leaves this state.
    Aborted = 4,
    /// No intent of the decided transaction is left anywhere, so nobody
    /// needs its record. Asked for, never held: the record goes
    /// ([`TransactionRecord::settled`]).
    Settled = 5,
}

impl TxnStatus {
    pub const fn from_u8(b: u8) -> Option<Self> {
        match b {
            1 => Some(Self::Pending),
            2 => Some(Self::Staging),
            3 => Some(Self::Committed),
            4 => Some(Self::Aborted),
            5 => Some(Self::Settled),
            _ => None,
        }
    }

    /// Terminal states are durable decisions. Nothing — not a stale
    /// retry, not a recovered coordinator, not an expiry sweep — may
    /// move a transaction out of one.
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Committed | Self::Aborted)
    }

    /// The outcome is not yet decided. `Pending` and `Staging` both
    /// answer "ask again"; neither may be interpreted as an outcome.
    pub const fn is_undecided(self) -> bool {
        matches!(self, Self::Pending | Self::Staging)
    }
}

/// What a provisional value in a participant range *means* once its
/// transaction commits: a write or a deletion.
///
/// Kept distinct from [`ValueKind`] because an intent is one physical
/// record kind (`ValueKind::Intent`) regardless of which logical
/// mutation it will become; [`IntentKind::resolved_value_kind`] is the
/// mapping applied at resolution time.
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum IntentKind {
    /// Provisional live value.
    Write = 1,
    /// Provisional deletion — resolves to a point tombstone, NOT to
    /// "absent" (an absent key and a deleted key differ to a watcher,
    /// to a compare-and-set, and to a change feed).
    Delete = 2,
}

impl IntentKind {
    pub const fn from_u8(b: u8) -> Option<Self> {
        match b {
            1 => Some(Self::Write),
            2 => Some(Self::Delete),
            _ => None,
        }
    }

    /// The [`ValueKind`] this intent becomes when its transaction
    /// commits.
    pub const fn resolved_value_kind(self) -> ValueKind {
        match self {
            Self::Write => ValueKind::Value,
            Self::Delete => ValueKind::PointTombstone,
        }
    }
}

// ── Typed errors ──────────────────────────────────────────────────────

/// Every way a transaction contract check can refuse. Exceeding
/// a bound returns a typed error before silent resource expansion.
///
/// There is deliberately no catch-all variant: a caller must be able to
/// name what it refused, and a new refusal must be a visible addition
/// here rather than a reuse of something vague.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnError {
    /// A status transition outside the legal lattice — including any
    /// attempt to leave a terminal state (`Committed`/`Aborted`).
    IllegalTransition { from: TxnStatus, to: TxnStatus },
    /// `may_commit` on a record that is not `Staging`. Commit is only
    /// reachable from a completed prepare phase.
    NotStaging { status: TxnStatus },
    /// The record names no participants. A cross-range transaction with
    /// an empty participant set has nothing to prove and must not be
    /// committed through this path (single-range commit is its own
    /// path).
    NoParticipants,
    /// More participants than the format or the configured limit allows.
    TooManyParticipants { count: u32, limit: u32 },
    /// The same range appears twice in the participant set — its
    /// prepared flag and generation would be ambiguous.
    DuplicateParticipant { index: u8 },
    /// A participant has not reported prepared.
    ParticipantNotPrepared { index: u8 },
    /// A participant range's descriptor generation moved after prepare:
    /// the range split, merged, or relocated under the transaction, so
    /// the prepared proof no longer describes the range being
    /// committed.
    ParticipantGenerationChanged {
        index: u8,
        prepared: u32,
        observed: u32,
    },
    /// A participant in the record was not present in the observations
    /// supplied to `may_commit`. Fail closed: an unobserved participant
    /// is not a satisfied one.
    ParticipantUnobserved { index: u8 },
    /// An operation named a range that is not in the participant set.
    UnknownParticipant,
    /// The intents observed in a participant range were written under a
    /// different transaction epoch than the record is committing at —
    /// committing would make abandoned intents visible.
    ParticipantEpochMismatch {
        index: u8,
        record_epoch: u32,
        observed_epoch: u32,
    },
    /// `provisional_commit_timestamp < read_timestamp`: the transaction
    /// would commit before its own snapshot.
    CommitTimestampRegression { read: u64, commit: u64 },
    /// A timestamp is zero, or outside the lease it claims to come
    /// from. Timestamps are leased, never invented.
    UnleasedTimestamp { timestamp: u64 },
    /// The transaction id is zero. Zero is reserved for "not
    /// transactional" (`db_context::RequestContext::transaction_id`).
    ZeroTransactionId,
    /// `now >= expiry_unix_ms`: the transaction's lease on its own
    /// intents has lapsed and it may have been aborted by a reaper.
    Expired {
        expiry_unix_ms: u64,
        now_unix_ms: u64,
    },
    /// Declared lifetime (begin → expiry) exceeds the configured bound.
    LifetimeExceeded { lifetime_ms: u64, limit_ms: u64 },
    /// Key-count bound.
    TooManyKeys { keys: u32, limit: u32 },
    /// Byte-volume bound.
    TooManyBytes { bytes: u32, limit: u32 },
    /// Read-span bound.
    TooManyReadSpans { spans: u32, limit: u32 },
    /// Concurrent-intents-per-range bound.
    TooManyIntents { intents: u32, limit: u32 },
    /// Retry-count bound.
    TooManyRetries { retries: u32, limit: u32 },
    /// Priority-push bound. Exhausting it is how victim selection
    /// terminates instead of pushing forever.
    TooManyPriorityPushes { pushes: u32, limit: u32 },
}

// ── Participant ───────────────────────────────────────────────────────

/// One participant range of a cross-range transaction.
///
/// Wire layout (`PARTICIPANT_WIRE_LEN` = 21, integers LE):
///
/// ```text
/// [range_id:16]        // 0..16   logical range identity
/// [generation:u32]     // 16..20  descriptor generation at prepare
/// [prepared:u8]        // 20      0 = not prepared, 1 = prepared
/// ```
///
/// `generation` is captured when the participant prepares and is the
/// fence that makes "range splits and relocations preserve
/// transaction routing through descriptor generations" executable: if
/// the live descriptor generation no longer matches, the prepared proof
/// describes a range that no longer exists in that shape and the commit
/// must be refused rather than applied to whatever is there now.
///
/// `prepared` decodes fail-closed: any byte other than 0 or 1 is
/// rejected, so a corrupt or partially-written record can never read as
/// "prepared".
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Participant {
    pub range_id: [u8; 16],
    pub generation: u32,
    pub prepared: bool,
}

impl Participant {
    pub const EMPTY: Participant = Participant {
        range_id: [0; 16],
        generation: 0,
        prepared: false,
    };
}

/// A live observation of a participant range, supplied to
/// [`may_commit`]. These are *facts about the world now* — they cannot
/// be read out of the record, which is why `may_commit` takes them
/// rather than conjuring them.
///
/// - `generation`: the participant's current descriptor generation.
/// - `intent_epoch`: the transaction epoch the intents actually present
///   in that range were written under.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObservedParticipant {
    pub range_id: [u8; 16],
    pub generation: u32,
    pub intent_epoch: u32,
}

// ── Transaction record ────────────────────────────────────────────────

/// The authoritative home-range transaction record.
///
/// Wire layout (`TXN_RECORD_VERSION` 1, all integers LE):
///
/// ```text
/// [version:u16][payload_len:u16]            // 0..2, 2..4
/// [transaction_id:u128]                     // 4..20
/// [home_range_id:16]                        // 20..36
/// [read_timestamp:u64]                      // 36..44
/// [provisional_commit_timestamp:u64]        // 44..52
/// [priority:u32]                            // 52..56
/// [epoch:u32]                               // 56..60
/// [status:u8]                               // 60
/// [participant_count:u8]                    // 61
/// [heartbeat_unix_ms:u64]                   // 62..70
/// [expiry_unix_ms:u64]                      // 70..78
/// [opened_at:u64]                           // 78..86
/// [keep:u8]                                 // 86
/// [keys_len:u16]                            // 87..89
/// [participant × count: 21 bytes each]      // 89..
/// [keys: [len:u16][key] each]               // 89 + count * 21..
/// ```
///
/// `payload_len` = `85 + count * 21 + keys_len`, and decode requires
/// `src.len()` to equal `4 + payload_len` exactly: truncation at any byte
/// and any trailing byte are equally fatal.
///
/// Field semantics:
///
/// - `transaction_id`: globally unique, non-zero. Wide (128-bit) for the
///   same reason `range_id` is: it is a logical identity that must not
///   collide across coordinators, restarts, or clusters, and it is the
///   idempotency identity a retrying client uses to *discover* the
///   durable decision.
/// - `home_range_id`: which range holds this record. Copied into every
///   intent so a reader can find the authority.
/// - `read_timestamp`: the snapshot every read was taken at.
/// - `provisional_commit_timestamp`: the timestamp the writes become
///   visible at. "Provisional" until `status == Committed`; after that
///   it is the commit timestamp, full stop, and it may be *later* than
///   the read timestamp because the commit step can push it forward
///   to preserve serializability.
/// - `priority`: contention/victim-selection rank. Higher wins
///   a push; carried in the record so victim selection is decided from
///   replicated state, not from a local guess.
/// - `epoch`: the transaction's incarnation. Bumped when a coordinator
///   restarts or the transaction is pushed and must re-lay its intents.
///   Intents from an older epoch are abandoned and must never resolve.
/// - `status`: the outcome (see [`TxnStatus`]).
/// - `heartbeat_unix_ms` / `expiry_unix_ms`: when the record was opened
///   and when anyone may have it aborted, stamped by the home range from the
///   committed clock ([`admit_record`]; what the writer put there is
///   ignored). Administrative liveness only, exactly as `mvcc::TimestampLease::lease_expiry_unix_ms` is —
///   they bound how long an abandoned transaction can hold intents
///   before a reaper may *replicate* an abort. They take part in NO
///   ordering or visibility decision. Expiry does not abort anything by
///   itself; only a replicated `Aborted` status does — expiry is a
///   replicated decision, not a local-clock side effect.
/// - `opened_at`: which opening of the record this is: the home store's
///   revision at it, put there by the home range and told to the opener. A
///   `Staging` or `Committed` names it, so one meant for a record since
///   deleted cannot advance another under the same id.
/// - `keep`: the record outlives the transaction. For an id that is used
///   again: the record is what stops a second run.
/// - `keys`: EVERY key the transaction stages, or none. With them anyone can
///   finish the transaction and delete its record; a record that names none is
///   its coordinator's alone to settle, and one that names only some loses the
///   writes it leaves out.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransactionRecord {
    pub transaction_id: u128,
    pub home_range_id: [u8; 16],
    pub read_timestamp: u64,
    pub provisional_commit_timestamp: u64,
    pub priority: u32,
    pub epoch: u32,
    pub status: TxnStatus,
    pub heartbeat_unix_ms: u64,
    pub expiry_unix_ms: u64,
    pub opened_at: u64,
    pub keep: bool,
    participant_count: u8,
    participants: [Participant; MAX_PARTICIPANTS],
    keys_len: u16,
    keys: [u8; TXN_KEYS_MAX],
}

impl TransactionRecord {
    /// A zero record with no participants. Not a valid transaction (its
    /// id is zero); used to initialise fixed-size state fields.
    pub const EMPTY: TransactionRecord = TransactionRecord {
        transaction_id: 0,
        home_range_id: [0; 16],
        read_timestamp: 0,
        provisional_commit_timestamp: 0,
        priority: 0,
        epoch: 0,
        status: TxnStatus::Pending,
        heartbeat_unix_ms: 0,
        expiry_unix_ms: 0,
        opened_at: 0,
        keep: false,
        participant_count: 0,
        participants: [Participant::EMPTY; MAX_PARTICIPANTS],
        keys_len: 0,
        keys: [0; TXN_KEYS_MAX],
    };

    /// Begin a transaction record. Fails closed on a zero transaction id
    /// or an unleased (zero) read timestamp.
    pub fn begin(
        transaction_id: u128,
        home_range_id: [u8; 16],
        read_timestamp: u64,
        priority: u32,
        epoch: u32,
        heartbeat_unix_ms: u64,
        expiry_unix_ms: u64,
    ) -> Result<Self, TxnError> {
        if transaction_id == 0 {
            return Err(TxnError::ZeroTransactionId);
        }
        if read_timestamp == 0 {
            return Err(TxnError::UnleasedTimestamp { timestamp: 0 });
        }
        Ok(Self {
            transaction_id,
            home_range_id,
            read_timestamp,
            provisional_commit_timestamp: read_timestamp,
            priority,
            epoch,
            heartbeat_unix_ms,
            expiry_unix_ms,
            ..Self::EMPTY
        })
    }

    /// Anyone's request to abort `transaction_id` if its time has run out: the
    /// record's home range decides ([`admit_record`]). It carries the zero
    /// read timestamp no coordinator's record has ([`Self::begin`]).
    pub const fn expired_abort(transaction_id: u128, home_range_id: [u8; 16], epoch: u32) -> Self {
        Self {
            transaction_id,
            home_range_id,
            epoch,
            status: TxnStatus::Aborted,
            ..Self::EMPTY
        }
    }

    /// Whether this is an [`Self::expired_abort`].
    pub fn is_expired_abort(&self) -> bool {
        self.status == TxnStatus::Aborted && self.read_timestamp == 0
    }

    /// The request to delete the record of `transaction_id` opened at
    /// `opened_at`, every intent of the transaction being gone: from its
    /// coordinator once every participant has acked its resolve, or from
    /// whoever resolved every key it names ([`admit_record`]).
    pub const fn settled(
        transaction_id: u128,
        home_range_id: [u8; 16],
        epoch: u32,
        opened_at: u64,
    ) -> Self {
        Self {
            transaction_id,
            home_range_id,
            epoch,
            opened_at,
            status: TxnStatus::Settled,
            ..Self::EMPTY
        }
    }

    /// How long from `now_ms` the transaction is its coordinator's alone:
    /// past it an [`Self::expired_abort`] succeeds, or, decided, anyone may
    /// finish it.
    pub fn time_left(&self, now_ms: u64) -> u64 {
        if self.clock_unset(now_ms) {
            TXN_LIFETIME_MS
        } else {
            self.expiry_unix_ms.saturating_sub(now_ms)
        }
    }

    /// The record's times are not of the clock that reads `now_ms`: it was
    /// opened before the first tick, or on another store (it moved with its
    /// range, or came from a backup), whose clock was ahead.
    fn clock_unset(&self, now_ms: u64) -> bool {
        self.expiry_unix_ms == 0 || self.expiry_unix_ms > now_ms.saturating_add(TXN_LIFETIME_MS)
    }

    /// The same record, its time starting at `now_ms` (0: no tick yet).
    fn stamped(&self, now_ms: u64) -> Self {
        Self {
            heartbeat_unix_ms: now_ms,
            expiry_unix_ms: if now_ms == 0 {
                0
            } else {
                now_ms.saturating_add(TXN_LIFETIME_MS)
            },
            ..*self
        }
    }

    /// Name one of the keys the transaction stages.
    pub fn add_key(&mut self, key: &[u8]) -> Result<(), TxnError> {
        let at = usize::from(self.keys_len);
        let end = at + 2 + key.len();
        let (Some(to), Ok(len)) = (self.keys.get_mut(at..end), u16::try_from(key.len())) else {
            return Err(TxnError::TooManyBytes {
                bytes: end as u32,
                limit: TXN_KEYS_MAX as u32,
            });
        };
        let (head, body) = to.split_at_mut(2);
        head.copy_from_slice(&len.to_le_bytes());
        body.copy_from_slice(key);
        self.keys_len = end as u16;
        Ok(())
    }

    /// The named key at offset `at` (0: the first), and the offset of the
    /// next. `None` past the last.
    pub fn key_at(&self, at: usize) -> Option<(&[u8], usize)> {
        key_in(self.keys.get(..usize::from(self.keys_len))?, at)
    }

    pub fn participant_count(&self) -> usize {
        self.participant_count as usize
    }

    pub fn participants(&self) -> &[Participant] {
        &self.participants[..self.participant_count as usize]
    }

    /// Position of `range_id` in the participant set, if present.
    pub fn participant_index(&self, range_id: &[u8; 16]) -> Option<usize> {
        self.participants()
            .iter()
            .position(|p| &p.range_id == range_id)
    }

    /// Add a participant at its prepare-time descriptor generation.
    /// Fails closed when the set is full or the range is already
    /// present — a second entry for one range would make its prepared
    /// flag ambiguous.
    pub fn add_participant(
        &mut self,
        range_id: [u8; 16],
        generation: u32,
    ) -> Result<usize, TxnError> {
        if let Some(i) = self.participant_index(&range_id) {
            return Err(TxnError::DuplicateParticipant { index: i as u8 });
        }
        let i = self.participant_count as usize;
        if i >= MAX_PARTICIPANTS {
            return Err(TxnError::TooManyParticipants {
                count: (i + 1) as u32,
                limit: MAX_PARTICIPANTS as u32,
            });
        }
        self.participants[i] = Participant {
            range_id,
            generation,
            prepared: false,
        };
        self.participant_count += 1;
        Ok(i)
    }

    /// Record that a participant reported prepared, at the descriptor
    /// generation it prepared under. The generation is re-stamped here
    /// (not merely compared) because prepare is the moment the proof is
    /// taken; [`may_commit`] then fences that stamp against a live
    /// observation.
    pub fn mark_prepared(
        &mut self,
        range_id: &[u8; 16],
        generation: u32,
    ) -> Result<usize, TxnError> {
        let i = self
            .participant_index(range_id)
            .ok_or(TxnError::UnknownParticipant)?;
        self.participants[i].generation = generation;
        self.participants[i].prepared = true;
        Ok(i)
    }

    /// Encoded length of this record.
    pub fn wire_len(&self) -> usize {
        TXN_RECORD_FIXED_WIRE_LEN
            + self.participant_count as usize * PARTICIPANT_WIRE_LEN
            + usize::from(self.keys_len)
    }

    /// Serialize to the versioned wire form. Returns the encoded length,
    /// or `None` if `out` is too small (fail closed — never truncate a
    /// record).
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        let total = self.wire_len();
        if out.len() < total {
            return None;
        }
        out[0..2].copy_from_slice(&TXN_RECORD_TAG.to_le_bytes());
        out[2..4].copy_from_slice(&((total - 4) as u16).to_le_bytes());
        out[4..20].copy_from_slice(&self.transaction_id.to_le_bytes());
        out[20..36].copy_from_slice(&self.home_range_id);
        out[36..44].copy_from_slice(&self.read_timestamp.to_le_bytes());
        out[44..52].copy_from_slice(&self.provisional_commit_timestamp.to_le_bytes());
        out[52..56].copy_from_slice(&self.priority.to_le_bytes());
        out[56..60].copy_from_slice(&self.epoch.to_le_bytes());
        out[60] = self.status as u8;
        out[61] = self.participant_count;
        out[62..70].copy_from_slice(&self.heartbeat_unix_ms.to_le_bytes());
        out[70..78].copy_from_slice(&self.expiry_unix_ms.to_le_bytes());
        out[78..86].copy_from_slice(&self.opened_at.to_le_bytes());
        out[86] = u8::from(self.keep);
        out[87..89].copy_from_slice(&self.keys_len.to_le_bytes());
        let mut n = TXN_RECORD_FIXED_WIRE_LEN;
        for p in self.participants() {
            out[n..n + 16].copy_from_slice(&p.range_id);
            out[n + 16..n + 20].copy_from_slice(&p.generation.to_le_bytes());
            out[n + 20] = u8::from(p.prepared);
            n += PARTICIPANT_WIRE_LEN;
        }
        out[n..total].copy_from_slice(&self.keys[..usize::from(self.keys_len)]);
        Some(total)
    }

    /// Parse the versioned wire form. `src` must be exactly one encoded
    /// record. Fails closed on: any length other than the exact encoded
    /// length (truncation at ANY byte, or trailing bytes), an unknown
    /// version, a declared payload length that disagrees with the
    /// participant count and the keys' length, an unknown status byte, a
    /// participant count above [`MAX_PARTICIPANTS`], a prepared or keep byte
    /// other than 0/1, and keys that do not fill their length exactly.
    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < TXN_RECORD_FIXED_WIRE_LEN {
            return None;
        }
        if u16::from_le_bytes(src[0..2].try_into().ok()?) != TXN_RECORD_TAG {
            return None;
        }
        let count = src[61] as usize;
        if count > MAX_PARTICIPANTS {
            return None;
        }
        let keys_len = u16::from_le_bytes(src[87..89].try_into().ok()?);
        let keys_at = TXN_RECORD_FIXED_WIRE_LEN + count * PARTICIPANT_WIRE_LEN;
        let total = keys_at + usize::from(keys_len);
        if src.len() != total || usize::from(keys_len) > TXN_KEYS_MAX {
            return None;
        }
        let payload_len = u16::from_le_bytes(src[2..4].try_into().ok()?) as usize;
        if payload_len != total - 4 {
            return None;
        }
        let mut rec = Self {
            transaction_id: u128::from_le_bytes(src[4..20].try_into().ok()?),
            home_range_id: src[20..36].try_into().ok()?,
            read_timestamp: u64::from_le_bytes(src[36..44].try_into().ok()?),
            provisional_commit_timestamp: u64::from_le_bytes(src[44..52].try_into().ok()?),
            priority: u32::from_le_bytes(src[52..56].try_into().ok()?),
            epoch: u32::from_le_bytes(src[56..60].try_into().ok()?),
            status: TxnStatus::from_u8(src[60])?,
            heartbeat_unix_ms: u64::from_le_bytes(src[62..70].try_into().ok()?),
            expiry_unix_ms: u64::from_le_bytes(src[70..78].try_into().ok()?),
            opened_at: u64::from_le_bytes(src[78..86].try_into().ok()?),
            keep: match src[86] {
                0 => false,
                1 => true,
                _ => return None,
            },
            participant_count: count as u8,
            participants: [Participant::EMPTY; MAX_PARTICIPANTS],
            keys_len,
            keys: [0; TXN_KEYS_MAX],
        };
        let keys = src.get(keys_at..)?;
        let mut at = 0;
        while at < keys.len() {
            at = key_in(keys, at)?.1;
        }
        rec.keys.get_mut(..keys.len())?.copy_from_slice(keys);
        let mut n = TXN_RECORD_FIXED_WIRE_LEN;
        for p in rec.participants.iter_mut().take(count) {
            let prepared = match src[n + 20] {
                0 => false,
                1 => true,
                _ => return None,
            };
            *p = Participant {
                range_id: src[n..n + 16].try_into().ok()?,
                generation: u32::from_le_bytes(src[n + 16..n + 20].try_into().ok()?),
                prepared,
            };
            n += PARTICIPANT_WIRE_LEN;
        }
        Some(rec)
    }
}

/// The key at offset `at` of `keys` (`[len:u16][key]` each), and the offset
/// of the next.
fn key_in(keys: &[u8], at: usize) -> Option<(&[u8], usize)> {
    let len = u16::from_le_bytes(*keys.get(at..)?.first_chunk()?);
    let end = at + 2 + usize::from(len);
    Some((keys.get(at + 2..end)?, end))
}

// ── Intent record ─────────────────────────────────────────────────────

/// The provisional value replicated into a participant range at
/// prepare, stored under `internal_key::ValueKind::Intent`.
///
/// Wire layout (`INTENT_RECORD_VERSION` 1, all integers LE):
///
/// ```text
/// [version:u16][payload_len:u16]      // 0..2, 2..4   payload_len = 45
/// [transaction_id:u128]               // 4..20
/// [home_range_id:16]                  // 20..36
/// [provisional_timestamp:u64]         // 36..44
/// [epoch:u32]                         // 44..48
/// [intent_kind:u8]                    // 48
/// ```
///
/// Total `INTENT_WIRE_LEN` = 49 bytes, fixed. The user value itself is
/// NOT part of this record: it lives in the value payload the intent
/// header prefixes, so an intent is resolved by rewriting a 49-byte
/// header rather than by moving bytes.
///
/// `home_range_id` is duplicated from the transaction record on purpose.
/// It is the reader's only route to the authority: a
/// reader that finds an intent in a range knows nothing about the
/// transaction except what this record tells it, and "go ask the home
/// range" is unusable without knowing which range that is.
///
/// `epoch` pins the intent to one incarnation of the transaction. When a
/// coordinator restarts or is pushed it bumps the epoch and re-lays its
/// intents; the old ones are abandoned and
/// [`resolve_intent`] refuses them with [`IntentResolution::StaleEpoch`]
/// rather than resolving them to anything.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IntentRecord {
    pub transaction_id: u128,
    pub home_range_id: [u8; 16],
    pub provisional_timestamp: u64,
    pub epoch: u32,
    pub kind: IntentKind,
}

impl IntentRecord {
    /// The physical value kind an intent is stored under, before
    /// resolution. Always `Intent` — a write intent and a delete intent
    /// are the same physical record kind.
    pub const STORED_VALUE_KIND: ValueKind = ValueKind::Intent;

    /// Build the intent a transaction lays in a participant range.
    /// Fails closed on a zero transaction id or an unleased (zero)
    /// provisional timestamp.
    pub fn new(record: &TransactionRecord, kind: IntentKind) -> Result<Self, TxnError> {
        if record.transaction_id == 0 {
            return Err(TxnError::ZeroTransactionId);
        }
        if record.provisional_commit_timestamp == 0 {
            return Err(TxnError::UnleasedTimestamp { timestamp: 0 });
        }
        Ok(Self {
            transaction_id: record.transaction_id,
            home_range_id: record.home_range_id,
            provisional_timestamp: record.provisional_commit_timestamp,
            epoch: record.epoch,
            kind,
        })
    }

    /// Serialize to the versioned wire form.
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        if out.len() < INTENT_WIRE_LEN {
            return None;
        }
        out[0..2].copy_from_slice(&INTENT_RECORD_TAG.to_le_bytes());
        out[2..4].copy_from_slice(&((INTENT_WIRE_LEN - 4) as u16).to_le_bytes());
        out[4..20].copy_from_slice(&self.transaction_id.to_le_bytes());
        out[20..36].copy_from_slice(&self.home_range_id);
        out[36..44].copy_from_slice(&self.provisional_timestamp.to_le_bytes());
        out[44..48].copy_from_slice(&self.epoch.to_le_bytes());
        out[48] = self.kind as u8;
        Some(INTENT_WIRE_LEN)
    }

    /// Parse the versioned wire form. Fails closed on any length other
    /// than [`INTENT_WIRE_LEN`], an unknown version, a declared payload
    /// length that disagrees with the fixed layout, and an unknown
    /// intent kind.
    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() != INTENT_WIRE_LEN {
            return None;
        }
        if u16::from_le_bytes(src[0..2].try_into().ok()?) != INTENT_RECORD_TAG {
            return None;
        }
        let payload_len = u16::from_le_bytes(src[2..4].try_into().ok()?) as usize;
        if payload_len != INTENT_WIRE_LEN - 4 {
            return None;
        }
        Some(Self {
            transaction_id: u128::from_le_bytes(src[4..20].try_into().ok()?),
            home_range_id: src[20..36].try_into().ok()?,
            provisional_timestamp: u64::from_le_bytes(src[36..44].try_into().ok()?),
            epoch: u32::from_le_bytes(src[44..48].try_into().ok()?),
            kind: IntentKind::from_u8(src[48])?,
        })
    }
}

// ── Intent resolution (the reader's rule) ─────────────────────────────

/// What a reader that encountered an intent may conclude, having
/// consulted the home transaction record.
///
/// The five answers are exhaustive and none of them is "absent" except
/// [`IntentResolution::Abort`]. That is the point: an undecided
/// transaction's intent resolving to absent silently loses a write, and
/// a mismatched intent resolving to absent silently loses a *different*
/// transaction's write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntentResolution {
    /// The transaction committed. The value is visible at this
    /// timestamp — the home record's commit timestamp, which may be
    /// LATER than the intent's provisional timestamp.
    Commit(u64),
    /// The transaction aborted. The intent is not a value and never
    /// was; the key reads as whatever it was before the intent.
    Abort,
    /// Undecided (`Pending` or `Staging`). The reader must consult,
    /// push, or help resolve — it must NOT guess, and it must not treat
    /// this as absent.
    Pending,
    /// The record consulted does not belong to this intent (transaction
    /// id or home range mismatch). A typed error, never a value: the
    /// reader has asked the wrong authority and must find the right one
    /// or fail closed.
    WrongTransaction,
    /// The intent belongs to a different incarnation of the transaction
    /// than the record describes. Abandoned intents are removed by
    /// cleanup, never resolved to a value.
    StaleEpoch { intent: u32, record: u32 },
}

impl IntentResolution {
    /// The transaction is decided one way or the other.
    pub const fn is_decided(self) -> bool {
        matches!(self, Self::Commit(_) | Self::Abort)
    }

    /// The key reads as absent-because-of-this-intent. True for `Abort`
    /// and for NOTHING else — see the undecided-intent rule in the
    /// module docs.
    pub const fn is_absent(self) -> bool {
        matches!(self, Self::Abort)
    }

    /// A value is visible; the timestamp it is visible at.
    pub const fn visible_at(self) -> Option<u64> {
        match self {
            Self::Commit(ts) => Some(ts),
            _ => None,
        }
    }

    /// The reader must go and do something (consult/push, or refresh its
    /// idea of where the authority is) before it can answer.
    pub const fn requires_action(self) -> bool {
        !self.is_decided()
    }
}

/// The reader's rule: resolve `intent` against the
/// **home** transaction record it names.
///
/// `record` MUST be the record read from `intent.home_range_id`. The
/// function checks that pairing rather than assuming it — a reader that
/// resolves an intent against a record from the wrong range, or against
/// a record for a different transaction, gets
/// [`IntentResolution::WrongTransaction`] and no value.
///
/// Checks, in order (the order matters — identity before outcome, so a
/// mismatched record can never contribute its status):
///
/// 1. `transaction_id` must match → else `WrongTransaction`.
/// 2. `home_range_id` must match → else `WrongTransaction`.
/// 3. `epoch` must match exactly → else `StaleEpoch`. Both directions
///    are errors: a lower intent epoch is an abandoned intent, and a
///    higher one means the reader is holding a stale record and must
///    re-read rather than decide.
/// 4. Status: `Committed` → visible at the record's commit timestamp;
///    `Aborted` → absent; `Pending`/`Staging` → `Pending`.
///
/// Note step 4 takes the timestamp from the **record**, not the intent.
/// The intent's provisional timestamp is a hint written before the
/// decision; the record's is the decision.
pub fn resolve_intent(intent: &IntentRecord, record: &TransactionRecord) -> IntentResolution {
    if intent.transaction_id != record.transaction_id {
        return IntentResolution::WrongTransaction;
    }
    if intent.home_range_id != record.home_range_id {
        return IntentResolution::WrongTransaction;
    }
    if intent.epoch != record.epoch {
        return IntentResolution::StaleEpoch {
            intent: intent.epoch,
            record: record.epoch,
        };
    }
    match record.status {
        TxnStatus::Committed => IntentResolution::Commit(record.provisional_commit_timestamp),
        TxnStatus::Aborted => IntentResolution::Abort,
        // `Settled` is a request, which no record holds.
        TxnStatus::Pending | TxnStatus::Staging | TxnStatus::Settled => IntentResolution::Pending,
    }
}

// ── Status lattice ────────────────────────────────────────────────────

/// The legal status lattice, and the executable form of the decision
/// authority's consequence: **a committed transaction can never be
/// un-committed.**
///
/// Legal transitions, and only these:
///
/// ```text
/// Pending  → Staging      prepare phase begins
/// Staging  → Committed    participant proof complete, decision made
/// Pending  → Aborted      abandoned or refused before prepare
/// Staging  → Aborted      prepare failed, conflict lost, expiry reaped
/// Committed → Settled     every intent resolved: the record goes
/// Aborted  → Settled
/// X        → X            idempotent redelivery of the same record
/// ```
///
/// Everything else is rejected, in particular:
///
/// - `Committed → Aborted`. A stale coordinator retry, an expiry
///   sweeper working from an old read, or a recovered participant
///   replaying an abort must all bounce off this. The record is the
///   authority and it has already spoken; a reader that already
///   resolved an intent to a value can never be told otherwise.
/// - `Aborted → Committed`, for the mirror-image reason.
/// - `Pending → Committed`. Commit is only reachable through a
///   completed prepare phase; skipping `Staging` would commit without
///   participant proof.
/// - Any backwards move (`Staging → Pending`, `Committed → Staging`, …).
///
/// The `X → X` self-transitions are legal because replicated records
/// are redelivered: a re-proposed identical status is a no-op, not a
/// violation, and the discoverability rule requires remote mutations
/// to stay
/// idempotently identifiable. A self-transition changes nothing, so it
/// does not weaken terminality.
pub fn validate_status_transition(from: TxnStatus, to: TxnStatus) -> Result<(), TxnError> {
    let legal = match (from, to) {
        // Idempotent redelivery of an already-durable status.
        (a, b) if a == b => true,
        (TxnStatus::Pending, TxnStatus::Staging) => true,
        (TxnStatus::Pending, TxnStatus::Aborted) => true,
        (TxnStatus::Staging, TxnStatus::Committed) => true,
        (TxnStatus::Staging, TxnStatus::Aborted) => true,
        (TxnStatus::Committed | TxnStatus::Aborted, TxnStatus::Settled) => true,
        // Terminal states have no outgoing edges, and nothing moves
        // backwards.
        _ => false,
    };
    if legal {
        Ok(())
    } else {
        Err(TxnError::IllegalTransition { from, to })
    }
}

// ── When a transaction commits ────────────────────────────────────────
//
// Every version a transaction writes, on every range, carries one commit
// timestamp C. A change feed of a range says "all at or below T is written"
// and a consumer resumes from that T, so C may never land below what any
// participant has said:
//
// 1. A yes to a prepare on range r fixes a floor F_r, above every timestamp
//    r has given out or stated closed, and no lower than the one the prepare
//    was sent with. A repeated prepare is told a new, higher one: what it
//    stages may be in a span that has since moved in, from a store that had
//    closed more.
// 2. The coordinator cuts L from a `timestamp_allocator` lease before it
//    opens the record, sends it with every prepare, and commits at
//    C = max(L, every floor it was told). C is in the record from the first
//    write after the last vote, and whoever resolves in the coordinator's
//    place, or resumes it, takes C from there.
// 3. Until the transaction's last intent on r is gone, r states no timestamp
//    at or above the first F_r it told closed.
// 4. r writes the transaction's versions at C, or at its own floor for the
//    transaction if C is below it, which by 2 it is not, and stamps every
//    later write above it. An intent r holds no floor for (one restored
//    from a backup) is written no lower than the resolve command's own
//    stamp.
//
// C may be far past r's own lease: r then counts on from C until a lease
// covers it. So a timestamp orders the writes of one range, and one
// transaction's against every range it touched; two unrelated writes on
// different ranges may share one.

// ── The home range's decision ─────────────────────────────────────────

/// How long a coordinator has from opening its record to deciding. Past it
/// the coordinator is taken for dead, and whoever meets one of its intents
/// may have the transaction aborted: longer than `txn_coordinator` itself
/// takes to give up (`DECISION_TIMEOUT_MS` and one `ATTEMPT_TIMEOUT_MS`),
/// so a live one is not cut short.
pub const TXN_LIFETIME_MS: u64 = 60_000;

/// What the home range does with a record write.
#[allow(
    clippy::large_enum_variant,
    reason = "one lives on the stack of one apply, and there is no heap to box a record in"
)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admitted {
    /// Hold this record.
    Hold(TransactionRecord),
    /// Delete the record it holds.
    Delete,
    /// Nothing is held, and nothing need be: what was asked for is so.
    Nothing,
    /// Refuse: what is held stands.
    Refuse,
}

/// The home range's ruling on the record write `incoming`, over the `prev`
/// it holds now, in a command at revision `at`.
///
/// A function of the log alone: `now_ms` is the committed clock at the
/// write's place in it (0 before the first tick). Whichever of a
/// coordinator's `Committed` and another's abort is ordered first is the
/// decision, and the other is refused. With no record there is nothing to
/// abort or settle, and only a `Pending` opens one ("When a record goes",
/// below).
pub fn admit_record(
    prev: Option<&TransactionRecord>,
    incoming: &TransactionRecord,
    now_ms: u64,
    at: u64,
) -> Admitted {
    let Some(prev) = prev else {
        return match incoming.status {
            TxnStatus::Pending => Admitted::Hold(TransactionRecord {
                opened_at: at,
                ..incoming.stamped(now_ms)
            }),
            TxnStatus::Aborted | TxnStatus::Settled => Admitted::Nothing,
            TxnStatus::Staging | TxnStatus::Committed => Admitted::Refuse,
        };
    };
    if incoming.is_expired_abort() {
        return if now_ms != 0 && prev.clock_unset(now_ms) {
            // Its time starts here.
            Admitted::Hold(prev.stamped(now_ms))
        } else if prev.status.is_undecided() && is_expired(prev, now_ms) {
            Admitted::Hold(TransactionRecord {
                status: TxnStatus::Aborted,
                ..*prev
            })
        } else {
            Admitted::Refuse
        };
    }
    if validate_status_transition(prev.status, incoming.status).is_err() {
        return Admitted::Refuse;
    }
    let same_opening = incoming.opened_at == prev.opened_at;
    match incoming.status {
        // Opened again: its coordinator restarted, and has its time anew.
        TxnStatus::Pending => Admitted::Hold(TransactionRecord {
            opened_at: prev.opened_at,
            ..incoming.stamped(now_ms)
        }),
        TxnStatus::Settled => {
            let same = same_opening
                && incoming.home_range_id == prev.home_range_id
                && incoming.epoch == prev.epoch;
            if !same {
                Admitted::Refuse
            } else if prev.keep {
                Admitted::Hold(TransactionRecord {
                    keys_len: 0,
                    keys: [0; TXN_KEYS_MAX],
                    ..*prev
                })
            } else {
                Admitted::Delete
            }
        }
        TxnStatus::Staging | TxnStatus::Committed if !same_opening => Admitted::Refuse,
        // An abort needs to name no opening: whichever it meets is not
        // committed, and the one that was meant never will be.
        TxnStatus::Staging | TxnStatus::Committed | TxnStatus::Aborted => {
            Admitted::Hold(TransactionRecord {
                heartbeat_unix_ms: prev.heartbeat_unix_ms,
                expiry_unix_ms: prev.expiry_unix_ms,
                opened_at: prev.opened_at,
                // The keys are the opening's to name: the sweep finishes the
                // transaction by them.
                keys_len: prev.keys_len,
                keys: prev.keys,
                ..*incoming
            })
        }
    }
}

// ── When a record goes ────────────────────────────────────────────────
//
// A record is needed for as long as an intent of its transaction may be
// found: the intent names it as the authority, and whoever finds no record
// there takes the transaction for aborted. So the rule is
//
//     a `Committed` record is deleted only once no intent of its
//     transaction is left, and none can be staged after;
//     and no record means: not committed, or nothing left to commit.
//
// Age never deletes one. `Settled` does, sent by one who has had a resolve
// acked for EVERY key the transaction stages: the coordinator, after it has
// told its submitter, or a sweeper (`txn_sweep.rs`), which every coordinator
// runs and which takes up the records that are past their time, by the keys
// in them. An ack says the key holds no intent of the transaction, because
// the store that gives it is the key's own: one the key has left, or has not
// reached, refuses the resolve (`span_move.rs`), however old the sender's
// map. And none comes later. A transaction commits only when every prepare
// was answered yes, and one is sent again only after an answer that says it
// was not applied, so all of them are before the resolves.
//
// What can still arrive, and what it meets:
//
// - A resolve, again or late: no intent of the transaction, so no effect.
// - `Settled` again, from another sweeper or a replay: no record, and
//   `Nothing` to do. From before the id was opened again: another
//   `opened_at`, refused.
// - An abort by a help or a sweeper whose copy of the store was behind:
//   `Nothing`, answered as aborted, and NOT written. The helper then
//   resolves as aborted an intent that its own copy still showed: at the
//   resolve's place in the log it is gone. A record written there instead
//   would name no key, and nobody would ever delete it.
// - A `Staging` or `Committed` of a coordinator so slow that its transaction
//   was aborted, resolved and deleted meanwhile: refused, there being no
//   record, or one opened again. It learns that the transaction did not
//   commit; or, if it had sent a `Committed` before and lost the answer, that
//   it cannot know, for that one may have been admitted and finished.
// - A `Pending` sent twice and delivered late: opens the record again, with
//   nothing staged behind it. Nobody can commit it, for the coordinator of
//   the first holds the first's `opened_at`. The sweep ends it.
// - A prepare of an aborted transaction, delivered after its resolve: stages
//   an intent nobody will commit. A coordinator that lost a prepare's answer
//   leaves its record to the sweep, which comes a lifetime later and resolves
//   the key again; after that, whoever meets the intent (a reader, a writer,
//   a feed it holds back) finds no record and has it dropped.
//
// A replica behind in its log, a restart and a restored backup hold a store
// as it was at one place in its log. The intents and the record of a
// transaction are then as they were at that place, the deletion is after the
// resolves in every log it depends on, and what is stale in such a copy only
// ever prompts a command; the log it goes to decides. (A backup is of one
// store, refused where there are several.) A record that moves with its range
// keeps its `opened_at`, and the target's later revisions are above it.
//
// Nothing is deleted for an id that is used again (`keep`): without its
// record a declared transaction would run once more after every restart. Its
// record loses its keys instead, which says that nothing is left to do.

// ── Commit preconditions ──────────────────────────────────────────────

/// May this record move to `Committed`?
///
/// Every precondition below is checked independently and reports its own
/// typed error, so a refusal names the reason rather than a generic
/// "cannot commit":
///
/// 1. status is `Staging` — commit is only reachable through prepare;
/// 2. the participant set is non-empty and within [`MAX_PARTICIPANTS`];
/// 3. no range appears twice;
/// 4. every participant reported prepared;
/// 5. every participant was observed, and its descriptor generation is
///    unchanged since prepare (a split/merge/relocation under the
///    transaction invalidates the proof);
/// 6. every participant's intents were written at this record's epoch;
/// 7. both timestamps are non-zero (leased) and
///    `commit_timestamp >= read_timestamp`;
/// 8. the transaction has not expired (`now < expiry_unix_ms`).
///
/// `observed` is a live view of the participant ranges — see
/// [`ObservedParticipant`]. It is a parameter, not something read out of
/// the record, because "generation unchanged since prepare" and "not
/// expired" are facts about the world now, and fail-closed checking
/// cannot invent them.
///
/// `now_unix_ms` is used ONLY for the expiry check, and expiry here means
/// "refuse to commit", never "abort". An abort is a replicated
/// decision; this function never produces one.
pub fn may_commit(
    record: &TransactionRecord,
    observed: &[ObservedParticipant],
    now_unix_ms: u64,
) -> Result<(), TxnError> {
    if record.status != TxnStatus::Staging {
        return Err(TxnError::NotStaging {
            status: record.status,
        });
    }
    let count = record.participant_count();
    if count == 0 {
        return Err(TxnError::NoParticipants);
    }
    if count > MAX_PARTICIPANTS {
        return Err(TxnError::TooManyParticipants {
            count: count as u32,
            limit: MAX_PARTICIPANTS as u32,
        });
    }
    let parts = record.participants();
    for (i, p) in parts.iter().enumerate() {
        // Duplicate ranges make the prepared flag ambiguous; check
        // before trusting any of them.
        if parts[..i].iter().any(|q| q.range_id == p.range_id) {
            return Err(TxnError::DuplicateParticipant { index: i as u8 });
        }
        if !p.prepared {
            return Err(TxnError::ParticipantNotPrepared { index: i as u8 });
        }
        let obs = observed
            .iter()
            .find(|o| o.range_id == p.range_id)
            .ok_or(TxnError::ParticipantUnobserved { index: i as u8 })?;
        if obs.generation != p.generation {
            return Err(TxnError::ParticipantGenerationChanged {
                index: i as u8,
                prepared: p.generation,
                observed: obs.generation,
            });
        }
        if obs.intent_epoch != record.epoch {
            return Err(TxnError::ParticipantEpochMismatch {
                index: i as u8,
                record_epoch: record.epoch,
                observed_epoch: obs.intent_epoch,
            });
        }
    }
    if record.read_timestamp == 0 {
        return Err(TxnError::UnleasedTimestamp { timestamp: 0 });
    }
    if record.provisional_commit_timestamp == 0 {
        return Err(TxnError::UnleasedTimestamp { timestamp: 0 });
    }
    if record.provisional_commit_timestamp < record.read_timestamp {
        return Err(TxnError::CommitTimestampRegression {
            read: record.read_timestamp,
            commit: record.provisional_commit_timestamp,
        });
    }
    if record.expiry_unix_ms != 0 && now_unix_ms >= record.expiry_unix_ms {
        return Err(TxnError::Expired {
            expiry_unix_ms: record.expiry_unix_ms,
            now_unix_ms,
        });
    }
    Ok(())
}

/// Assert that a record's timestamps really came from leases.
///
/// A coordinator holds one or more `TimestampLease`s and cuts its read
/// and commit timestamps from them. This checks the pairing explicitly:
/// each timestamp must be covered by the lease it is claimed to come
/// from, and zero — which no lease can cover, because a granted interval
/// is cut above a committed high water — is always refused.
///
/// The two leases may be the same lease; a transaction whose commit
/// timestamp was pushed forward will typically present a
/// later one.
pub fn timestamps_leased(
    record: &TransactionRecord,
    read_lease: &TimestampLease,
    commit_lease: &TimestampLease,
) -> Result<(), TxnError> {
    if !mvcc::lease_covers(read_lease, record.read_timestamp) {
        return Err(TxnError::UnleasedTimestamp {
            timestamp: record.read_timestamp,
        });
    }
    if !mvcc::lease_covers(commit_lease, record.provisional_commit_timestamp) {
        return Err(TxnError::UnleasedTimestamp {
            timestamp: record.provisional_commit_timestamp,
        });
    }
    if record.provisional_commit_timestamp < record.read_timestamp {
        return Err(TxnError::CommitTimestampRegression {
            read: record.read_timestamp,
            commit: record.provisional_commit_timestamp,
        });
    }
    Ok(())
}

// ── Outcome classification ────────────────────────────────────────────

/// How a cross-range transaction ended, from the coordinator's point of
/// view, at the moment it must answer the client.
///
/// The distinction that carries the most weight is between
/// [`TxnOutcome::DeadlineNoDecision`] and
/// [`TxnOutcome::OutcomeUnknown`]:
///
/// - `DeadlineNoDecision` — the deadline passed and the coordinator
///   *knows* no `Committed` record was replicated. Nothing happened;
///   `DeadlineExpired` is the honest answer.
/// - `OutcomeUnknown` — intents were replicated, a commit may or may not
///   have been recorded, and the coordinator cannot learn which before
///   the deadline. The response must say that delivery is
///   indeterminate, not that the transaction necessarily failed. This
///   maps to [`RetryClass::IndeterminateDelivery`], whose contract is
///   that the outcome remains discoverable through the transaction
///   id.
///
/// Collapsing the second into the first is the specific bug this enum
/// exists to prevent: a client told "failed" retries a transaction that
/// may already have committed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnOutcome {
    /// Durably committed. Nothing to retry.
    Committed,
    /// Durably aborted; the client may start a new transaction.
    Aborted,
    /// Lost a write-write conflict or a priority push.
    Conflict,
    /// The read set could not be refreshed at a later timestamp
    /// during the commit push.
    ReadRefreshFailed,
    /// The transaction's own expiry lapsed and it was reaped.
    Expired,
    /// A participant range split, merged, or relocated; descriptors must
    /// be refreshed before retrying.
    ParticipantMoved,
    /// A participant's or the home range's quorum was unavailable and
    /// the decision could not be replicated.
    QuorumUnavailable,
    /// Deadline passed with no decision replicated — proven, not
    /// assumed.
    DeadlineNoDecision,
    /// The decision may exist but could not be learned before the
    /// deadline. NOT a failure.
    OutcomeUnknown,
    /// A transaction bound was exceeded, or the request was malformed.
    BoundExceeded,
    /// Serializable execution was required and this composition cannot
    /// provide it (snapshot isolation must not be labelled
    /// serializable).
    Unsupported,
}

/// Map an outcome onto the `db_context` retry vocabulary.
///
/// `None` for [`TxnOutcome::Committed`]: success is not a retry class.
/// Every other outcome has exactly one class, and
/// [`TxnOutcome::OutcomeUnknown`] is the only one that maps to
/// [`RetryClass::IndeterminateDelivery`].
pub const fn retry_class_for(outcome: TxnOutcome) -> Option<RetryClass> {
    match outcome {
        TxnOutcome::Committed => None,
        // An abort is a decided, retryable contention outcome: the
        // client may run the transaction again from the top.
        TxnOutcome::Aborted
        | TxnOutcome::Conflict
        | TxnOutcome::ReadRefreshFailed
        | TxnOutcome::Expired => Some(RetryClass::RetryableContention),
        TxnOutcome::ParticipantMoved => Some(RetryClass::StaleRoute),
        TxnOutcome::QuorumUnavailable => Some(RetryClass::UnavailableQuorum),
        TxnOutcome::DeadlineNoDecision => Some(RetryClass::DeadlineExpired),
        TxnOutcome::OutcomeUnknown => Some(RetryClass::IndeterminateDelivery),
        TxnOutcome::BoundExceeded => Some(RetryClass::Malformed),
        TxnOutcome::Unsupported => Some(RetryClass::UnsupportedCapability),
    }
}

// ── Bounds ────────────────────────────────────────────────────────────

/// Configurable transaction bounds. Exceeding any of them
/// returns a typed [`TxnError`] *before* the resource is allocated —
/// never a silent expansion, and never a downgrade to a weaker mode.
///
/// Defaults are deliberately conservative: they are sized so one
/// transaction cannot dominate a range's apply budget or intent space on
/// the pi5-class nodes Lattice targets first, and every one of them is
/// meant to be raised knowingly per deployment rather than discovered by
/// hitting it.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxnLimits {
    /// Maximum distinct keys written by one transaction.
    pub max_keys: u32,
    /// Maximum total byte volume of one transaction's writes.
    pub max_bytes: u32,
    /// Maximum bounded read spans recorded for conflict validation.
    /// Each span costs memory in the timestamp cache.
    pub max_read_spans: u32,
    /// Maximum participant ranges. Must be `<= MAX_PARTICIPANTS`, which
    /// is the format bound.
    pub max_participants: u32,
    /// Maximum declared lifetime, begin → expiry, milliseconds.
    pub max_lifetime_ms: u64,
    /// Heartbeat interval, milliseconds. Must divide comfortably into
    /// `max_lifetime_ms`; a transaction that misses heartbeats becomes
    /// reapable.
    pub heartbeat_interval_ms: u64,
    /// Maximum concurrent intents one range may hold for one tenant.
    pub max_intents_per_range: u32,
    /// Maximum client retries of one transaction identity.
    pub max_retries: u32,
    /// Maximum priority pushes before victim selection must terminate
    /// (ensure eventual victim selection; avoid unbounded wait
    /// queues).
    pub max_priority_pushes: u32,
}

impl TxnLimits {
    /// Conservative defaults. Rationale per field:
    ///
    /// - `max_keys` 1024 / `max_bytes` 1 MiB — one transaction's writes
    ///   must fit comfortably inside a bounded apply step and a single
    ///   replicated proposal.
    /// - `max_read_spans` 128 — the read set is re-validated on refresh;
    ///   an unbounded one turns refresh into a scan.
    /// - `max_participants` 8 — equals the format bound
    ///   [`MAX_PARTICIPANTS`]; commit latency is the max over
    ///   participants, so width is a latency multiplier.
    /// - [`TXN_LIFETIME_MS`] with `heartbeat_interval_ms` 1_000 —
    ///   60 heartbeats of slack before a live transaction looks dead.
    /// - `max_intents_per_range` 4096 — bounds how much provisional
    ///   state a range must carry (and a reader must resolve) before
    ///   backpressure.
    /// - `max_retries` 8 / `max_priority_pushes` 4 — small, so
    ///   contention terminates in a typed error instead of a livelock.
    pub const DEFAULT: TxnLimits = TxnLimits {
        max_keys: 1024,
        max_bytes: 1 << 20,
        max_read_spans: 128,
        max_participants: MAX_PARTICIPANTS as u32,
        max_lifetime_ms: TXN_LIFETIME_MS,
        heartbeat_interval_ms: 1_000,
        max_intents_per_range: 4096,
        max_retries: 8,
        max_priority_pushes: 4,
    };
}

/// What a transaction has actually consumed so far, measured by the
/// coordinator. Paired with [`TxnLimits`] by [`bounds_check`].
///
/// `began_unix_ms` is administrative, like the record's heartbeat and
/// expiry fields: it exists to bound lifetime, and takes part in no
/// ordering or visibility decision.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct TxnUsage {
    /// When the transaction began, unix ms.
    pub began_unix_ms: u64,
    /// Distinct keys written.
    pub keys: u32,
    /// Byte volume written.
    pub bytes: u32,
    /// Bounded read spans recorded.
    pub read_spans: u32,
    /// Concurrent intents held in the most loaded participant range.
    pub intents_in_range: u32,
    /// Retries of this transaction identity so far.
    pub retries: u32,
    /// Priority pushes performed so far.
    pub priority_pushes: u32,
}

/// Enforce the transaction bounds. Each limit is checked in isolation
/// and
/// returns its own typed error, so a refusal is diagnosable and a test
/// can violate exactly one thing at a time.
///
/// `usage` is a parameter for the same reason `observed` is on
/// [`may_commit`]: the record does not carry its own resource
/// consumption, and a bound that cannot be measured cannot be enforced.
///
/// Lifetime is checked as the *declared* span `expiry_unix_ms -
/// began_unix_ms`, so an over-long transaction is refused when it is
/// created rather than when it eventually overruns. An `expiry_unix_ms`
/// of 0 means "no declared expiry", which the lifetime bound refuses:
/// an unbounded transaction is exactly what the bounds exist to
/// prevent.
pub fn bounds_check(
    record: &TransactionRecord,
    usage: &TxnUsage,
    limits: &TxnLimits,
) -> Result<(), TxnError> {
    if usage.keys > limits.max_keys {
        return Err(TxnError::TooManyKeys {
            keys: usage.keys,
            limit: limits.max_keys,
        });
    }
    if usage.bytes > limits.max_bytes {
        return Err(TxnError::TooManyBytes {
            bytes: usage.bytes,
            limit: limits.max_bytes,
        });
    }
    if usage.read_spans > limits.max_read_spans {
        return Err(TxnError::TooManyReadSpans {
            spans: usage.read_spans,
            limit: limits.max_read_spans,
        });
    }
    let participants = record.participant_count() as u32;
    let participant_limit = if limits.max_participants > MAX_PARTICIPANTS as u32 {
        // The format bound always wins: a configured limit above it
        // cannot be honoured by the record encoding.
        MAX_PARTICIPANTS as u32
    } else {
        limits.max_participants
    };
    if participants > participant_limit {
        return Err(TxnError::TooManyParticipants {
            count: participants,
            limit: participant_limit,
        });
    }
    if usage.intents_in_range > limits.max_intents_per_range {
        return Err(TxnError::TooManyIntents {
            intents: usage.intents_in_range,
            limit: limits.max_intents_per_range,
        });
    }
    if usage.retries > limits.max_retries {
        return Err(TxnError::TooManyRetries {
            retries: usage.retries,
            limit: limits.max_retries,
        });
    }
    if usage.priority_pushes > limits.max_priority_pushes {
        return Err(TxnError::TooManyPriorityPushes {
            pushes: usage.priority_pushes,
            limit: limits.max_priority_pushes,
        });
    }
    // Saturating: an expiry at or before the begin time yields 0, which
    // passes the bound but is refused below as an undeclared expiry.
    let lifetime_ms = record.expiry_unix_ms.saturating_sub(usage.began_unix_ms);
    if record.expiry_unix_ms == 0 || lifetime_ms > limits.max_lifetime_ms {
        return Err(TxnError::LifetimeExceeded {
            lifetime_ms,
            limit_ms: limits.max_lifetime_ms,
        });
    }
    Ok(())
}

/// Has the transaction's administrative expiry lapsed? A true answer
/// licenses a reaper to *propose* an abort; it is never itself an
/// outcome. `expiry_unix_ms == 0` means no declared
/// expiry and never expires.
pub fn is_expired(record: &TransactionRecord, now_unix_ms: u64) -> bool {
    record.expiry_unix_ms != 0 && now_unix_ms >= record.expiry_unix_ms
}

// ── Idempotency records ───────────────────────────────────────────────
//
// `data_surface.rs` re-exports these rather than defining them. An
// idempotency record IS the durable identity of a committed mutation,
// so it belongs with the transaction contracts — and the engine needs
// it without mounting data_surface, whose own dependency tree (db_ops,
// partition_map) is a heavy price for a 17-byte record.

/// The durable answer to "did my mutation happen?", stored in the
/// owning range under the identity `Discoverability::ViaIdempotencyIdentity`
/// names. Without this record that variant points at nothing, which is
/// the gap this contract closes at its layer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IdempotencyRecord {
    pub idempotency_key: u64,
    /// Revision the mutation committed at. Non-zero for every recorded
    /// outcome: a committed mutation always has a revision, so zero is
    /// available as the "not a real record" tripwire.
    pub committed_revision: u64,
    /// Result code the original request returned, replayed verbatim to
    /// a retry so the second answer equals the first.
    pub result: u8,
}

/// Wire length of one [`IdempotencyRecord`].
pub const IDEMPOTENCY_RECORD_WIRE_LEN: usize = 8 + 8 + 1;

impl IdempotencyRecord {
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        if out.len() < IDEMPOTENCY_RECORD_WIRE_LEN || self.committed_revision == 0 {
            return None;
        }
        out[0..8].copy_from_slice(&self.idempotency_key.to_be_bytes());
        out[8..16].copy_from_slice(&self.committed_revision.to_be_bytes());
        out[16] = self.result;
        Some(IDEMPOTENCY_RECORD_WIRE_LEN)
    }

    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < IDEMPOTENCY_RECORD_WIRE_LEN {
            return None;
        }
        let committed_revision = u64::from_be_bytes(src[8..16].try_into().ok()?);
        if committed_revision == 0 {
            return None;
        }
        Some(Self {
            idempotency_key: u64::from_be_bytes(src[0..8].try_into().ok()?),
            committed_revision,
            result: src[16],
        })
    }
}

/// What a lookup of an idempotency identity is allowed to conclude.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdempotencyLookup {
    /// The record exists: the mutation happened, and this is the
    /// answer it gave the first time.
    Committed { committed_revision: u64, result: u8 },
    /// No record, and the identity is NEWER than the retention floor —
    /// so a record would still be here if one had ever been written.
    /// Only under that condition may absence mean "did not happen".
    DidNotHappen,
    /// No record, and the identity is at or below the retention floor.
    /// The record may have existed and been reclaimed, so absence
    /// proves NOTHING. The outcome must remain
    /// discoverable; once it is not, the honest answer is that it is
    /// unknown — never the cheerful "did not happen" that would invite
    /// a duplicate retry of a mutation that already committed.
    Indeterminate,
}

/// Interpret a lookup result against the retention floor.
///
/// The floor argument is what makes this contract worth having: the
/// same "no record found" byte means two opposite things depending on
/// whether the record COULD still be there, and collapsing them is how
/// an at-most-once mutation quietly becomes at-least-once.
pub fn interpret_lookup(
    record: Option<&IdempotencyRecord>,
    identity_revision: u64,
    retention_floor: u64,
) -> IdempotencyLookup {
    match record {
        Some(r) => IdempotencyLookup::Committed {
            committed_revision: r.committed_revision,
            result: r.result,
        },
        None if identity_revision > retention_floor => IdempotencyLookup::DidNotHappen,
        None => IdempotencyLookup::Indeterminate,
    }
}

/// Outcome byte for a `Committed` lookup.
pub const IDEMPOTENCY_LOOKUP_COMMITTED: u8 = 0;
/// Outcome byte for a `DidNotHappen` lookup.
pub const IDEMPOTENCY_LOOKUP_DID_NOT_HAPPEN: u8 = 1;
/// Outcome byte for an `Indeterminate` lookup.
pub const IDEMPOTENCY_LOOKUP_INDETERMINATE: u8 = 2;

/// Wire length of an encoded [`IdempotencyLookup`]:
/// `[outcome:u8][committed_revision:u64 LE][result:u8]`. The revision and
/// result bytes are zero for the two absent outcomes; a decoder keys off
/// `outcome` and must not read them as meaningful there.
pub const IDEMPOTENCY_LOOKUP_WIRE_LEN: usize = 1 + 8 + 1;

impl IdempotencyLookup {
    /// Encode into `out`; returns the byte count, or `None` if `out` is
    /// too small.
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        if out.len() < IDEMPOTENCY_LOOKUP_WIRE_LEN {
            return None;
        }
        let (outcome, rev, result) = match *self {
            IdempotencyLookup::Committed {
                committed_revision,
                result,
            } => (IDEMPOTENCY_LOOKUP_COMMITTED, committed_revision, result),
            IdempotencyLookup::DidNotHappen => (IDEMPOTENCY_LOOKUP_DID_NOT_HAPPEN, 0, 0),
            IdempotencyLookup::Indeterminate => (IDEMPOTENCY_LOOKUP_INDETERMINATE, 0, 0),
        };
        out[0] = outcome;
        out[1..9].copy_from_slice(&rev.to_le_bytes());
        out[9] = result;
        Some(IDEMPOTENCY_LOOKUP_WIRE_LEN)
    }

    /// Decode a wire form produced by [`encode`](Self::encode). Unknown
    /// outcome bytes are rejected rather than guessed.
    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < IDEMPOTENCY_LOOKUP_WIRE_LEN {
            return None;
        }
        let rev = u64::from_le_bytes(src[1..9].try_into().ok()?);
        match src[0] {
            IDEMPOTENCY_LOOKUP_COMMITTED => Some(IdempotencyLookup::Committed {
                committed_revision: rev,
                result: src[9],
            }),
            IDEMPOTENCY_LOOKUP_DID_NOT_HAPPEN => Some(IdempotencyLookup::DidNotHappen),
            IDEMPOTENCY_LOOKUP_INDETERMINATE => Some(IdempotencyLookup::Indeterminate),
            _ => None,
        }
    }
}
