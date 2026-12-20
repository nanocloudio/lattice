//! Cross-range transaction coordinator.
//!
//! Drives a cross-range transaction through the two-phase decision,
//! using the decision machine in `modules/common/txn_coordinator.rs` and
//! the participant ops:
//!
//! ```text
//!   KV_OP_TXN_RECORD    write/advance the home record (the authority),
//!                       and delete it once nothing needs it
//!   KV_OP_TXN_PREPARE   stage this participant's writes, collect a vote
//!   KV_OP_TXN_RESOLVE   make the staged writes real, or drop them
//! ```
//!
//! Two modes select how the transaction arrives and how its participant
//! ops reach their ranges:
//!
//! - **Declared (`mode 1`)** — one transaction named in the graph config
//!   (keys, partitions, values, read timestamp), run `start_delay_ms`
//!   after boot. Participant ops are addressed to a NAMED partition
//!   through `KV_OP_TARGETED`, the one door the routing map allows to
//!   reach a chosen range, so the whole protocol is observable on a
//!   real graph with ordinary clients reading the result. The record goes
//!   where its own key routes, as in the other mode: that is where a help
//!   looks for it.
//! - **Dynamic (`mode 2`)** — a transaction submitted at runtime by
//!   `relational_executor` over `MSG_TXN_SUBMIT`: a `KV_OP_TXN` body the
//!   router refused as single-range. The coordinator splits it into one
//!   participant per row and drives the protocol with NON-targeted
//!   participant
//!   ops the router routes by key — so it needs no partition map — then
//!   answers the outcome on `MSG_TXN_SUBMIT_RESULT`. One transaction runs
//!   at a time; a second submit waits behind the first.
//!
//! **Resume.** A coordinator that replicated a decision and then crashed
//! before resolving every intent rebuilds straight into resolution: its
//! reopening `Pending` write is refused with the durable status, and it
//! re-resolves under that decision (`Coordinator::resume_decided`) instead
//! of reporting the outcome unknown.
//!
//! **Identity.** A dynamic transaction's id is random: the record keyed by
//! it outlives the coordinator, so an id used twice — by a restarted
//! coordinator, or another node's — would find the first one's decision and
//! report it as its own.
//!
//! **Lost answers.** Every request is judged by a deadline past the router's
//! own. A record and a resolve say the same thing however often they apply,
//! so they are sent again; a prepare that may have been delivered is not —
//! its vote is unknown, which is not a yes, and the transaction aborts
//! through its record.
//!
//! **Helping** lives in `kv_request_router` (`maybe_start_help`): a
//! `KV_RESULT_TXN_PENDING` reply carries the txn id, and the router reads
//! the home record and resolves the stranded intent under the decision it
//! finds there. A transaction undecided past `txn::TXN_LIFETIME_MS` it has
//! aborted through the record's range; a coordinator overtaken by that
//! finds its next record write refused, and carries the abort out
//! (`Coordinator::on_overruled`).
//!
//! **Records.** A finished transaction's record is deleted as soon as its
//! outcome is with the submitter, beside whatever transaction comes next. A
//! record left by a coordinator that died, or whose deletion was refused, is
//! finished by the sweep every coordinator runs ([`SWEEP_EVERY_MS`],
//! `txn_sweep.rs`), a declared transaction's too. A declared one keeps its
//! record, which is what stops its fixed id from running again at the next
//! start.
//!
//! **Timestamps.** A transaction begins at a timestamp cut from a lease of
//! `timestamp_allocator`, and commits there or at the highest floor a
//! participant told it (`txn.rs`, "When a transaction commits"). Without a
//! lease none begins: a submitted one is refused after [`LEASE_WAIT_MS`],
//! a declared one waits.

#![no_std]
#![allow(
    clippy::missing_safety_doc,
    clippy::not_unsafe_ptr_arg_deref,
    reason = "txn_coordinator's module_new and module_step dereference the state, params and \
              syscall-table pointers the runtime hands them; their validity is the module \
              ABI's contract, which also fixes their signatures, and its unsafe helpers share \
              that one contract"
)]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/types.rs"]
pub mod types;

#[path = "../../common/wire.rs"]
pub mod wire;

#[path = "../../common/txn_coordinator.rs"]
pub mod coord;

#[path = "../../common/txn_sweep.rs"]
pub mod sweep;

use coord::txn::mvcc::{
    decode_grant, LeaseRequest, LEASE_GRANT_WIRE_LEN, LEASE_REQUEST_WIRE_LEN, MSG_TS_LEASE_GRANT,
    MSG_TS_LEASE_REQUEST,
};

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

use coord::{Coordinator, Participant, Phase, Step, TransactionRecord, TxnOutcome, TxnStatus};
use sweep::Sweeper;
use types::{
    KV_OP_PUT, KV_OP_TARGETED, KV_OP_TXN_PREPARE, KV_OP_TXN_RECORD, KV_OP_TXN_RESOLVE,
    KV_RESULT_CAS_FAILED, KV_RESULT_INTEGER, KV_RESULT_OK, PROTO_INTERNAL_LIFECYCLE,
};
use wire::{
    MSG_KV_REQUEST, MSG_KV_RESPONSE, MSG_TXN_SUBMIT, MSG_TXN_SUBMIT_RESULT, TXN_SUBMIT_COMMITTED,
    TXN_SUBMIT_CONFLICT, TXN_SUBMIT_KEY_EXISTS, TXN_SUBMIT_REFUSED, TXN_SUBMIT_UNKNOWN,
    TXN_SUBMIT_UNSUPPORTED,
};

/// Bound on a declared key or value. Small on purpose: this declares a
/// transaction, not a payload.
const OPERAND_MAX: usize = 64;
/// Two participants. The decision machine handles up to
/// `MAX_PARTICIPANTS`; the router's `MAX_PARTITION_PORTS` is 2, so two
/// is what a graph can actually address today. Declaring a third would
/// name a partition with no port.
const PARTICIPANTS: usize = 2;

const ENV_BUF: usize = 1024;
/// A `MSG_KV_RESPONSE`'s fixed head: `[corr:8][conn:1][result:1][rev:8]
/// [body_len:2]`.
const RESP_HEAD: usize = 20;
/// Holds the longest response whole: its body, and the metadata the router
/// appends to some.
const RX_BUF: usize = ENVELOPE_HDR + RESP_HEAD + sweep::PAGE_MAX + 64;
/// Where a `KV_OP_TXN_RECORD` answer has the commit timestamp, and
/// `opened_at`.
const COMMIT_TS_AT: usize = 9;
const OPENED_AT: usize = 17;
/// Offset in `env` where a KV request body is staged.
const BODY_AT: usize = wire::ENVELOPE_HDR + 18;
/// Inner-body staging area (after the 3-byte TARGETED wrapper).
const INNER_AT: usize = BODY_AT + 3;

/// How long one request may go unanswered: past the router's longest
/// deadline (12 s for a replicated write), which answers every request it
/// takes, so this ends only a wait for an answer that was lost.
const ATTEMPT_TIMEOUT_MS: u64 = 15_000;
/// How long a transaction may go without a decision before it aborts. A
/// participant whose partition has no leader is asked again until then.
const DECISION_TIMEOUT_MS: u64 = 30_000;
/// The pause before a refused or unsent request goes again.
const RETRY_PAUSE_MS: u64 = 50;

/// Who the timestamp leases are issued to. Any identity but the workers'
/// (`auto_grant_to`), whose grants go through the log instead of to the
/// asker.
const LEASE_REQUESTER: u32 = u32::from_le_bytes(*b"TXNC");
/// Timestamps asked for at once: one transaction takes one.
const LEASE_SIZE: u32 = 1024;
/// The next lease is asked for with fewer than this left.
const LEASE_LOW: u64 = 64;
/// The pause before an unanswered or refused lease request goes again.
const LEASE_RETRY_MS: u64 = 1_000;
/// The pause between two passes of the sweep over the transaction records.
const SWEEP_EVERY_MS: u64 = 10_000;
/// The pause after a pass that deleted some: it may have stepped over others.
const SWEEP_AGAIN_MS: u64 = 1_000;
/// Finished transactions whose records wait to be deleted. One takes a single
/// write, its transaction at least five, so more than one or two wait only
/// while the home range refuses them; past this the sweep finds them.
const SETTLE_MAX: usize = 8;

/// How long a submitted transaction waits for a timestamp before it is
/// refused: past the allocator's own start on a fresh graph, and short
/// enough that its submitter still waits.
const LEASE_WAIT_MS: u64 = 5_000;

// ── Module state ──────────────────────────────────────────────────────

const S_IDLE: u8 = 0;
const S_WAIT_DELAY: u8 = 1;
const S_RUNNING: u8 = 2;
const S_DONE: u8 = 3;
/// The transaction is set up, and has no timestamp yet.
const S_WAIT_LEASE: u8 = 4;

#[repr(C)]
struct CoordState {
    syscalls: *const SyscallTable,
    kv_in: i32,
    kv_out: i32,
    /// `kv_in`'s envelope reading (`common/envelope.rs`).
    kv_inbox: Inbox,

    // ── Declaration ──────────────────────────────────────────────────
    mode: u8,
    start_delay_ms: u32,
    /// Low half of the declared transaction's id.
    txn_id_lo: u64,
    partition: [u16; PARTICIPANTS],
    key_hex: [[u8; OPERAND_MAX * 2]; PARTICIPANTS],
    key_hex_len: [u16; PARTICIPANTS],
    val_hex: [[u8; OPERAND_MAX * 2]; PARTICIPANTS],
    val_hex_len: [u16; PARTICIPANTS],

    // ── Decoded ──────────────────────────────────────────────────────
    key: [[u8; OPERAND_MAX]; PARTICIPANTS],
    key_len: [u16; PARTICIPANTS],
    val: [[u8; OPERAND_MAX]; PARTICIPANTS],
    val_len: [u16; PARTICIPANTS],
    /// How many participants the transaction has.
    parts: usize,

    // ── The timestamp lease ──────────────────────────────────────────
    lease_in: i32,
    lease_out: i32,
    /// `lease_in`'s envelope reading (`common/envelope.rs`).
    lease_inbox: Inbox,
    /// What is left of it.
    ts_next: u64,
    ts_end: u64,
    /// The last request's corr, and when it went (0: none has).
    lease_corr: u64,
    lease_asked_ms: u64,

    // ── Dynamic mode (mode 2): cross-range txns submitted at runtime by
    //    relational_executor over `submit_in`, answered on `result_out` ──
    submit_in: i32,
    /// `submit_in`'s envelope reading (`common/envelope.rs`).
    submit_inbox: Inbox,
    result_out: i32,
    /// A dynamic transaction is in flight, or its outcome is not yet with
    /// the submitter.
    dyn_active: bool,
    /// The outcome to report, until `result_out` takes it.
    dyn_outcome: Option<u8>,
    /// Why the transaction will not commit, when something stopped it: what
    /// its submitter hears unless it committed after all.
    stopped_by: Option<u8>,
    dyn_client_corr: u64,
    dyn_proto: u8,
    dyn_conn: u8,
    // ── Runtime ──────────────────────────────────────────────────────
    machine: Coordinator,
    state: u8,
    /// True for a dynamic (mode 2) transaction: participant ops are sent
    /// NON-targeted so the router routes each by key, and every prepare
    /// carries the row's absence comparison (INSERT semantics).
    dynamic: bool,
    boot_ms: u64,
    txn_id: u128,
    /// The outstanding request's corr. Every attempt has its own, so an
    /// answer to one given up on is not taken for its successor's.
    corr: u64,
    /// The last corr given to any request.
    last_corr: u64,
    /// What the outstanding request was, so the reply can be
    /// interpreted. `Step::Wait` = nothing outstanding.
    inflight: Step,
    /// When the outstanding request was sent.
    sent_ms: u64,
    /// When the transaction began.
    begun_ms: u64,
    /// A `Committed` was sent whose answer never came: it may have been
    /// admitted.
    commit_lost: bool,
    /// No request goes before this.
    retry_at_ms: u64,
    /// When the module-scope counters last went out (`dev_millis`).
    counters_ms: u64,
    env: [u8; ENV_BUF],

    // ── Upkeep of the records, beside the transaction ────────────────
    sweeper: Sweeper,
    /// When the next pass begins.
    sweep_at_ms: u64,
    /// Finished transactions to settle, oldest first.
    settle: [Finished; SETTLE_MAX],
    settle_n: usize,
    /// The upkeep's one outstanding request: its corr (0: none), when it was
    /// sent, and whether it settles `settle[0]` or is the sweeper's.
    upkeep_corr: u64,
    upkeep_sent_ms: u64,
    upkeep_settles: bool,
    /// One response from `kv_in`: the longest is a page of the sweep's walk.
    rx: [u8; RX_BUF],

    // Telemetry: phase, commits, aborts, refusals.
    m_phase: u64,
    m_committed: u64,
    m_aborted: u64,
    m_errors: u64,
}

/// A transaction whose record is to be deleted
/// (`TransactionRecord::settled`).
#[derive(Clone, Copy)]
struct Finished {
    txn_id: u128,
    home: [u8; 16],
    epoch: u32,
    opened_at: u64,
}

impl CoordState {
    fn init(&mut self, sys: *const SyscallTable) {
        self.syscalls = sys;
        self.kv_in = -1;
        self.kv_out = -1;
        self.kv_inbox = Inbox::new();
        self.submit_in = -1;
        self.submit_inbox = Inbox::new();
        self.result_out = -1;
        self.dyn_active = false;
        self.dyn_outcome = None;
        self.stopped_by = None;
        self.parts = PARTICIPANTS;
        self.lease_in = -1;
        self.lease_out = -1;
        self.lease_inbox = Inbox::new();
        self.ts_next = 0;
        self.ts_end = 0;
        self.lease_corr = 0;
        self.lease_asked_ms = 0;
        self.dyn_client_corr = 0;
        self.dyn_proto = 0;
        self.dyn_conn = 0;
        self.dynamic = false;
        self.mode = 0;
        self.start_delay_ms = 3_000;
        self.txn_id_lo = 0;
        self.partition = [0, 1];
        self.key_hex_len = [0; PARTICIPANTS];
        self.val_hex_len = [0; PARTICIPANTS];
        self.key_len = [0; PARTICIPANTS];
        self.val_len = [0; PARTICIPANTS];
        self.state = S_IDLE;
        self.boot_ms = 0;
        self.txn_id = 0;
        self.corr = 0;
        self.last_corr = 0;
        self.inflight = Step::Wait;
        self.sent_ms = 0;
        self.begun_ms = 0;
        self.commit_lost = false;
        self.sweeper.init();
        self.sweep_at_ms = 0;
        self.settle_n = 0;
        self.upkeep_corr = 0;
        self.upkeep_sent_ms = 0;
        self.upkeep_settles = false;
        self.retry_at_ms = 0;
        self.counters_ms = 0;
        self.m_phase = 0;
        self.m_committed = 0;
        self.m_aborted = 0;
        self.m_errors = 0;
    }
}

fluxor_rt::define_params! {
    CoordState;

    // 0 = inert. An inert coordinator is legal and costs nothing: wire
    // it into a graph before you have a transaction for it.
    1, mode, u8, 0 => |s, d, len| { s.mode = p_u8(d, len, 0, 0); };

    // The manual execution gate, same shape as range_supervisor's:
    // give the graph time to come up and replay before a transaction
    // starts staging intents across it.
    2, start_delay_ms, u32, 3000
        => |s, d, len| { s.start_delay_ms = p_u32(d, len, 0, 3000); };

    // Low half of the transaction id; the high half is a fixed marker
    // so a declared transaction is recognisable in a record dump. Zero
    // is refused at init, because a zero id is not a transaction.
    3, txn_id, u32, 0 => |s, d, len| { s.txn_id_lo = p_u32(d, len, 0, 0) as u64; };

    5, partition_a, u16, 0 => |s, d, len| { s.partition[0] = p_u16(d, len, 0, 0); };
    6, partition_b, u16, 1 => |s, d, len| { s.partition[1] = p_u16(d, len, 0, 1); };

    // Operands, hex-encoded. TLV str chunks append, so a long value
    // arriving in pieces accumulates rather than truncating.
    7, key_a, str, 0 => |s, d, len| { append_hex(&mut s.key_hex[0], &mut s.key_hex_len[0], d, len); };
    8, val_a, str, 0 => |s, d, len| { append_hex(&mut s.val_hex[0], &mut s.val_hex_len[0], d, len); };
    9, key_b, str, 0 => |s, d, len| { append_hex(&mut s.key_hex[1], &mut s.key_hex_len[1], d, len); };
    10, val_b, str, 0 => |s, d, len| { append_hex(&mut s.val_hex[1], &mut s.val_hex_len[1], d, len); };
}

/// Append a TLV str chunk to a hex operand buffer. Overflow latches
/// `u16::MAX`, which init refuses — a truncated key would address the
/// wrong record, so this fails closed rather than short.
///
/// # Safety
/// `d` must point at `len` readable bytes.
unsafe fn append_hex(out: &mut [u8; OPERAND_MAX * 2], out_len: &mut u16, d: *const u8, len: usize) {
    if *out_len == u16::MAX {
        return;
    }
    let at = *out_len as usize;
    if at + len <= OPERAND_MAX * 2 {
        for i in 0..len {
            out[at + i] = *d.add(i);
        }
        *out_len = (at + len) as u16;
    } else {
        *out_len = u16::MAX;
    }
}

fn hex_nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

fn hex_decode(src: &[u8], out: &mut [u8]) -> Option<usize> {
    if !src.len().is_multiple_of(2) || src.len() / 2 > out.len() {
        return None;
    }
    for i in 0..src.len() / 2 {
        out[i] = (hex_nibble(src[i * 2])? << 4) | hex_nibble(src[i * 2 + 1])?;
    }
    Some(src.len() / 2)
}

/// Draw `N` random bytes. `None` where the platform has none to give.
fn random<const N: usize>(s: &CoordState) -> Option<[u8; N]> {
    let mut out = [0u8; N];
    // SAFETY: `syscalls` is non-null (checked at init and each step), and
    // `out` is writable for its length.
    let n = unsafe { dev_csprng_fill(&*s.syscalls, out.as_mut_ptr(), N) };
    (n >= 0).then_some(out)
}

/// A participant's range id. Derived from the partition rather than
/// declared: the record's identity must match what a participant would
/// compute for itself, and two sources of truth for a range id is how
/// `WrongTransaction` starts firing on correct transactions.
fn range_id(partition: u16) -> [u8; 16] {
    let mut id = [0u8; 16];
    id[0..2].copy_from_slice(&partition.to_le_bytes());
    id
}

// ── The timestamp lease ───────────────────────────────────────────────

/// Take what the allocator answered, and ask for the next lease when this
/// one runs low. A refusal is asked again at the same pace as a lost
/// request; an idle coordinator asks for nothing. Whether an answer was
/// read: another may wait behind it.
fn pump_lease(s: &mut CoordState, now: u64) -> bool {
    let left = s.ts_end.saturating_sub(s.ts_next);
    let mut frame = [0u8; ENVELOPE_HDR + LEASE_GRANT_WIRE_LEN];
    // SAFETY: `syscalls` is non-null (checked each step), and `frame` is
    // writable for its length.
    let got = unsafe { read_envelope(&mut s.lease_inbox, &*s.syscalls, s.lease_in, &mut frame) };
    let read = got.is_some();
    if left >= LEASE_LOW {
        return read;
    }
    if let Some((MSG_TS_LEASE_GRANT, len)) = got {
        // Only forward: a late answer to a request sent twice is a lease
        // like the other, and one from before this boot may be used up.
        let grant = frame.get(..len).and_then(decode_grant);
        if let Some((corr, lease)) = grant {
            if s.lease_corr.wrapping_sub(corr) < u64::from(LEASE_SIZE)
                && lease.issued_to == LEASE_REQUESTER
                && lease.is_well_formed()
                && lease.interval_start >= s.ts_end
            {
                // Zero says "no timestamp".
                s.ts_next = lease.interval_start.max(1);
                s.ts_end = lease.interval_end;
                return read;
            }
        }
    }
    if s.lease_asked_ms != 0 && now.saturating_sub(s.lease_asked_ms) < LEASE_RETRY_MS {
        return read;
    }
    s.lease_corr = s.lease_corr.wrapping_add(1);
    s.lease_asked_ms = now.max(1);
    let ask = LeaseRequest {
        corr_id: s.lease_corr,
        requester: LEASE_REQUESTER,
        size: LEASE_SIZE,
    };
    let mut frame = [0u8; ENVELOPE_HDR + LEASE_REQUEST_WIRE_LEN];
    if ask.encode(&mut frame[ENVELOPE_HDR..]).is_some() {
        // A request the channel has no room for goes with the next pause.
        // SAFETY: `syscalls` as above; the port is checked at init.
        let _ = unsafe {
            write_envelope(
                &*s.syscalls,
                s.lease_out,
                MSG_TS_LEASE_REQUEST,
                LEASE_REQUEST_WIRE_LEN,
                &mut frame,
            )
        };
    }
    read
}

/// Cut one timestamp from the lease.
fn take_timestamp(s: &mut CoordState) -> Option<u64> {
    if s.ts_next >= s.ts_end {
        return None;
    }
    let ts = s.ts_next;
    s.ts_next += 1;
    Some(ts)
}

/// Begin the transaction set up in `s` at `ts`.
fn begin_txn(s: &mut CoordState, ts: u64) -> Option<()> {
    let mut record = TransactionRecord::begin(s.txn_id, home_range(s), ts, 0, 1, 0, 0).ok()?;
    record.keep = !s.dynamic;
    for (key, len) in s.key.iter().zip(s.key_len).take(s.parts) {
        record.add_key(key.get(..usize::from(len))?).ok()?;
    }
    let mut participants = [Participant {
        range_id: [0; 16],
        generation: 1,
        prepared: false,
    }; PARTICIPANTS];
    let participants = participants.get_mut(..s.parts)?;
    for (part, partition) in participants.iter_mut().zip(s.partition) {
        part.range_id = range_id(partition);
    }
    s.machine = Coordinator::begin(record, participants).ok()?;
    s.commit_lost = false;
    s.inflight = Step::Wait;
    s.retry_at_ms = 0;
    Some(())
}

/// The home range: participant 0's. The record lives there and it is
/// the only authority on the outcome.
fn home_range(s: &CoordState) -> [u8; 16] {
    range_id(s.partition[0])
}

// ── KV request plumbing ───────────────────────────────────────────────

/// A corr no request of this coordinator has had.
fn next_corr(s: &mut CoordState) -> u64 {
    s.last_corr = s.last_corr.wrapping_add(1).max(1);
    s.last_corr
}

/// Send one TARGETED KV request with `inner_len` bytes staged at
/// `INNER_AT`. False on a full channel — retried next step.
fn kv_send_targeted(s: &mut CoordState, partition: u16, inner_op: u8, inner_len: usize) -> bool {
    let corr = next_corr(s);
    s.corr = corr;
    const REQ_HEAD: usize = 18;
    let body_len = 3 + inner_len;
    let at = wire::ENVELOPE_HDR;
    if at + REQ_HEAD + body_len > s.env.len() {
        return false;
    }
    s.env[at..at + 8].copy_from_slice(&corr.to_le_bytes());
    s.env[at + 8] = PROTO_INTERNAL_LIFECYCLE;
    s.env[at + 9..at + 13].copy_from_slice(&0u32.to_le_bytes());
    s.env[at + 13] = 0;
    s.env[at + 14] = 0;
    s.env[at + 15] = KV_OP_TARGETED;
    s.env[at + 16..at + 18].copy_from_slice(&(body_len as u16).to_le_bytes());
    s.env[BODY_AT..BODY_AT + 2].copy_from_slice(&partition.to_le_bytes());
    s.env[BODY_AT + 2] = inner_op;
    // SAFETY: `syscalls` is non-null (checked at init and each step).
    unsafe {
        let sys = s.syscalls;
        !sys.is_null()
            && write_envelope(
                &*sys,
                s.kv_out,
                MSG_KV_REQUEST,
                REQ_HEAD + body_len,
                &mut s.env,
            )
    }
}

/// Send one PLAIN (non-targeted) KV request with `inner_len` bytes staged
/// at `INNER_AT`, op `inner_op`. The router routes it by the op's OWN key
/// — which is what a dynamic participant op needs, since the coordinator
/// holds no map. The staged content is shifted down over the 3-byte
/// TARGETED slot (`INNER_AT` = `BODY_AT + 3`) the helpers leave room for.
fn kv_send_plain(s: &mut CoordState, inner_op: u8, inner_len: usize) -> bool {
    let corr = next_corr(s);
    s.corr = corr;
    kv_send_as(s, corr, [0; 3], inner_op, inner_len)
}

/// [`kv_send_plain`] under `corr`, in this tenant, database and keyspace.
fn kv_send_as(
    s: &mut CoordState,
    corr: u64,
    [tenant, database, keyspace]: [u32; 3],
    inner_op: u8,
    inner_len: usize,
) -> bool {
    const REQ_HEAD: usize = 18;
    /// `[database:u32][keyspace:u32]` behind the body.
    const TAIL: usize = 8;
    let at = wire::ENVELOPE_HDR;
    let tail = BODY_AT + inner_len;
    if tail + TAIL > s.env.len() {
        return false;
    }
    s.env.copy_within(INNER_AT..INNER_AT + inner_len, BODY_AT);
    s.env[tail..tail + 4].copy_from_slice(&database.to_le_bytes());
    s.env[tail + 4..tail + TAIL].copy_from_slice(&keyspace.to_le_bytes());
    s.env[at..at + 8].copy_from_slice(&corr.to_le_bytes());
    s.env[at + 8] = PROTO_INTERNAL_LIFECYCLE;
    s.env[at + 9..at + 13].copy_from_slice(&tenant.to_le_bytes());
    s.env[at + 13] = 0;
    s.env[at + 14] = 0;
    s.env[at + 15] = inner_op;
    s.env[at + 16..at + 18].copy_from_slice(&(inner_len as u16).to_le_bytes());
    // SAFETY: `syscalls` non-null (checked at init and each step).
    unsafe {
        let sys = s.syscalls;
        !sys.is_null()
            && write_envelope(
                &*sys,
                s.kv_out,
                MSG_KV_REQUEST,
                REQ_HEAD + inner_len + TAIL,
                &mut s.env,
            )
    }
}

/// Stage + send `KV_OP_TXN_RECORD` at `status` to the home partition.
fn send_record(s: &mut CoordState, status: TxnStatus) -> bool {
    let mut rec = s.machine.record;
    rec.status = status;
    let Some(n) = s.env.get_mut(INNER_AT..).and_then(|b| rec.encode(b)) else {
        return false;
    };
    // Routed by its own key, `[KS_TXN_RECORD || txn_id]`, a declared
    // transaction's too: whoever has to ask for the record finds it there.
    kv_send_plain(s, KV_OP_TXN_RECORD, n)
}

/// Stage + send `KV_OP_TXN_PREPARE` to participant `i`.
///
/// Body: `[txn_id:u128][home:16][provisional_ts:u64][epoch:u32]` then a
/// `KV_OP_TXN` body carrying no comparisons and one PUT — this
/// participant's half of the transaction, and only its half. Sending a
/// participant an op for a key it does not own is how a two-phase
/// commit silently writes to the wrong range.
fn send_prepare(s: &mut CoordState, i: usize) -> bool {
    let kl = s.key_len[i] as usize;
    let vl = s.val_len[i] as usize;
    // PUT body: [klen:u16][key][vlen:u32][val][flags:u8][expiry:u64]
    let put_len = 2 + kl + 4 + vl + 1 + 8;
    // A dynamic (SQL INSERT) participant also carries a one-comparison
    // absence check: [cmp_op:u8][klen:u16][key][witness:u64].
    let cmp_len = if s.dynamic { 1 + 2 + kl + 8 } else { 0 };
    let need = 16 + 16 + 8 + 4 + 2 + cmp_len + 2 + 1 + 2 + put_len + 2;
    if INNER_AT + need > s.env.len() {
        return false;
    }
    let id = s.txn_id;
    let home = home_range(s);
    let ts = s.machine.record.provisional_commit_timestamp;
    let epoch = s.machine.record.epoch;

    let mut p = INNER_AT;
    s.env[p..p + 16].copy_from_slice(&id.to_le_bytes());
    p += 16;
    s.env[p..p + 16].copy_from_slice(&home);
    p += 16;
    s.env[p..p + 8].copy_from_slice(&ts.to_le_bytes());
    p += 8;
    s.env[p..p + 4].copy_from_slice(&epoch.to_le_bytes());
    p += 4;
    if s.dynamic {
        // cmp_count = 1: the row's key MUST be absent (INSERT). A failed
        // comparison is this participant's vote to abort, which is how a
        // cross-range duplicate key is refused without writing half a row.
        s.env[p..p + 2].copy_from_slice(&1u16.to_le_bytes());
        p += 2;
        s.env[p] = types::TXN_CMP_MOD_EQUAL;
        p += 1;
        s.env[p..p + 2].copy_from_slice(&(kl as u16).to_le_bytes());
        p += 2;
        s.env[p..p + kl].copy_from_slice(&s.key[i][..kl]);
        p += kl;
        s.env[p..p + 8].copy_from_slice(&0u64.to_le_bytes()); // witness 0 = absent
        p += 8;
    } else {
        // cmp_count = 0. The declared form carries no comparisons; a
        // participant with none votes on staging alone.
        s.env[p..p + 2].copy_from_slice(&0u16.to_le_bytes());
        p += 2;
    }
    // then_count = 1
    s.env[p..p + 2].copy_from_slice(&1u16.to_le_bytes());
    p += 2;
    s.env[p] = KV_OP_PUT;
    p += 1;
    s.env[p..p + 2].copy_from_slice(&(put_len as u16).to_le_bytes());
    p += 2;
    s.env[p..p + 2].copy_from_slice(&(kl as u16).to_le_bytes());
    p += 2;
    s.env[p..p + kl].copy_from_slice(&s.key[i][..kl]);
    p += kl;
    s.env[p..p + 4].copy_from_slice(&(vl as u32).to_le_bytes());
    p += 4;
    s.env[p..p + vl].copy_from_slice(&s.val[i][..vl]);
    p += vl;
    s.env[p] = 0; // flags
    p += 1;
    s.env[p..p + 8].copy_from_slice(&0u64.to_le_bytes()); // no expiry
    p += 8;
    // else_count = 0
    s.env[p..p + 2].copy_from_slice(&0u16.to_le_bytes());
    p += 2;

    let inner_len = p - INNER_AT;
    if s.dynamic {
        // Non-targeted: the router routes the prepare by its own key, so
        // the coordinator needs no map to place it.
        kv_send_plain(s, KV_OP_TXN_PREPARE, inner_len)
    } else {
        kv_send_targeted(s, s.partition[i], KV_OP_TXN_PREPARE, inner_len)
    }
}

/// Stage + send `KV_OP_TXN_RESOLVE` to participant `i`.
fn send_resolve(s: &mut CoordState, i: usize, committed: bool) -> bool {
    let kl = s.key_len[i] as usize;
    let need = 16 + 16 + 4 + 1 + 8 + 2 + 2 + kl;
    if INNER_AT + need > s.env.len() {
        return false;
    }
    let id = s.txn_id;
    let home = home_range(s);
    let epoch = s.machine.record.epoch;
    let commit_ts = s.machine.record.provisional_commit_timestamp;

    let mut p = INNER_AT;
    s.env[p..p + 16].copy_from_slice(&id.to_le_bytes());
    p += 16;
    s.env[p..p + 16].copy_from_slice(&home);
    p += 16;
    s.env[p..p + 4].copy_from_slice(&epoch.to_le_bytes());
    p += 4;
    s.env[p] = u8::from(committed);
    p += 1;
    s.env[p..p + 8].copy_from_slice(&commit_ts.to_le_bytes());
    p += 8;
    s.env[p..p + 2].copy_from_slice(&1u16.to_le_bytes());
    p += 2;
    s.env[p..p + 2].copy_from_slice(&(kl as u16).to_le_bytes());
    p += 2;
    s.env[p..p + kl].copy_from_slice(&s.key[i][..kl]);
    p += kl;

    let inner_len = p - INNER_AT;
    if s.dynamic {
        kv_send_plain(s, KV_OP_TXN_RESOLVE, inner_len)
    } else {
        kv_send_targeted(s, s.partition[i], KV_OP_TXN_RESOLVE, inner_len)
    }
}

/// A read u16/u32/etc. helper over a cursor.
fn take_u16(b: &[u8], p: &mut usize) -> Option<u16> {
    let v = u16::from_le_bytes(b.get(*p..*p + 2)?.try_into().ok()?);
    *p += 2;
    Some(v)
}

/// Begin a dynamic (mode 2) cross-range transaction from a
/// `MSG_TXN_SUBMIT` payload. Splits the forwarded `KV_OP_TXN` body into
/// one participant per PUT (INSERT shape: `cmp_count == then_count`), and
/// waits for a timestamp to begin at. Any malformed or out-of-scope input it
/// declines rather than staging half a transaction.
fn start_dynamic_txn(s: &mut CoordState, payload: &[u8], now: u64) {
    // Header: [client_corr:8][proto:1][conn:1][body_len:2].
    const HEAD: usize = 12;
    if payload.len() < HEAD {
        return;
    }
    s.dyn_client_corr = u64::from_le_bytes(payload[0..8].try_into().unwrap_or([0; 8]));
    s.dyn_proto = payload[8];
    s.dyn_conn = payload[9];
    let body_len = usize::from(u16::from_le_bytes([payload[10], payload[11]]));
    s.dyn_active = true;
    s.stopped_by = None;

    let ok = (|| -> Option<()> {
        let body = payload.get(HEAD..HEAD + body_len)?;
        let mut p = 0usize;
        let cmp_count = take_u16(body, &mut p)? as usize;
        // Skip the comparisons: [op:1][klen:2][key][witness:8]. The
        // coordinator regenerates an absence comparison per participant,
        // so it only needs the PUT key/val, but it must step past these.
        for _ in 0..cmp_count {
            let _op = *body.get(p)?;
            p += 1;
            let klen = take_u16(body, &mut p)? as usize;
            p += klen + 8;
        }
        let then_count = take_u16(body, &mut p)? as usize;
        // This driver handles the INSERT shape: one comparison and one PUT
        // per row, at most `PARTICIPANTS` rows. A body with index entries
        // (then_count > cmp_count) or more rows than participant ports is
        // declined, not mis-split.
        if then_count == 0 || then_count > PARTICIPANTS || then_count != cmp_count {
            return None;
        }
        for i in 0..then_count {
            let op = *body.get(p)?;
            p += 1;
            if op != KV_OP_PUT {
                return None;
            }
            let put_len = take_u16(body, &mut p)? as usize;
            let put_end = p + put_len;
            let klen = take_u16(body, &mut p)? as usize;
            let key = body.get(p..p + klen)?;
            p += klen;
            let vlen = u32::from_le_bytes(body.get(p..p + 4)?.try_into().ok()?) as usize;
            p += 4;
            let val = body.get(p..p + vlen)?;
            if klen > OPERAND_MAX || vlen > OPERAND_MAX {
                return None;
            }
            s.key[i][..klen].copy_from_slice(key);
            s.key_len[i] = klen as u16;
            s.val[i][..vlen].copy_from_slice(val);
            s.val_len[i] = vlen as u16;
            // A participant identity distinct per row, consistent with the
            // record. Routing is by key (plain sends), so this need only
            // be unique, not a real range id.
            s.partition[i] = i as u16;
            p = put_end; // past flags+expiry, whatever their exact width
        }
        s.parts = then_count;
        Some(())
    })();

    if ok.is_none() {
        s.dyn_outcome = Some(TXN_SUBMIT_UNSUPPORTED);
        return;
    }
    // A fresh id per dynamic transaction.
    let Some(id) = random(s) else {
        s.dyn_outcome = Some(TXN_SUBMIT_REFUSED);
        return;
    };
    s.txn_id = u128::from_le_bytes(id);
    s.dynamic = true;
    s.begun_ms = now;
    s.state = S_WAIT_LEASE;
}

/// The outcome a finished dynamic transaction's submitter hears.
fn submit_outcome(s: &CoordState) -> u8 {
    match s.machine.outcome() {
        Some(TxnOutcome::Committed) => TXN_SUBMIT_COMMITTED,
        Some(TxnOutcome::Aborted) => s.stopped_by.unwrap_or(TXN_SUBMIT_REFUSED),
        _ => s.stopped_by.unwrap_or(TXN_SUBMIT_UNKNOWN),
    }
}

/// The transaction will not commit, for `reason`. The first one stands: what
/// follows it is the abort.
fn stop_by(s: &mut CoordState, reason: u8) {
    s.stopped_by.get_or_insert(reason);
}

/// Tell the submitter `outcome`, and go back to idle for the next one once
/// the channel has taken it.
fn report_dynamic(s: &mut CoordState, outcome: u8) {
    let at = wire::ENVELOPE_HDR;
    s.env[at..at + 8].copy_from_slice(&s.dyn_client_corr.to_le_bytes());
    s.env[at + 8] = s.dyn_proto;
    s.env[at + 9] = s.dyn_conn;
    s.env[at + 10] = outcome;
    // SAFETY: `syscalls` non-null (checked each step).
    let sent = unsafe {
        write_envelope(
            &*s.syscalls,
            s.result_out,
            MSG_TXN_SUBMIT_RESULT,
            11,
            &mut s.env,
        )
    };
    if sent {
        s.dyn_outcome = None;
        s.dyn_active = false;
        s.dynamic = false;
        s.state = S_IDLE;
    }
}

/// Give up waiting for what will not come: an answer past its deadline, or
/// a decision past the transaction's.
fn check_deadlines(s: &mut CoordState, now: u64) {
    if s.inflight != Step::Wait && now.saturating_sub(s.sent_ms) >= ATTEMPT_TIMEOUT_MS {
        s.m_errors += 1;
        on_unanswered(s);
    }
    if s.inflight == Step::Wait
        && matches!(
            s.machine.phase(),
            Phase::OpeningRecord | Phase::Preparing | Phase::Staging
        )
        && now.saturating_sub(s.begun_ms) >= DECISION_TIMEOUT_MS
    {
        stop_by(s, TXN_SUBMIT_REFUSED);
        s.machine.on_deadline();
    }
}

/// The outstanding request may or may not have been applied. A record or a
/// resolve goes again; a prepare's vote is unknown, so the transaction
/// aborts. Sent again instead, the prepare could stage its writes after the
/// abort that followed the first had cleared them.
fn on_unanswered(s: &mut CoordState) {
    match core::mem::replace(&mut s.inflight, Step::Wait) {
        Step::Prepare(_) => {
            stop_by(s, TXN_SUBMIT_REFUSED);
            s.machine.on_prepare_lost();
        }
        Step::Resolve { index, .. } => s.machine.on_send_lost(index),
        Step::WriteRecord(TxnStatus::Committed) => s.commit_lost = true,
        _ => {}
    }
}

/// Whether a refusal says the op was not applied and may be if sent again.
fn may_retry(result: u8) -> bool {
    matches!(
        result,
        types::KV_RESULT_NO_LEADER
            | types::KV_RESULT_QUOTA
            | types::KV_RESULT_DIRTY_EPOCH
            | types::KV_RESULT_LIN_BOUND
    )
}

/// Issue whatever the machine asks for next, one request at a time.
///
/// One in-flight request rather than a pipeline, deliberately: the
/// participants are two ports on one router and the transaction is not
/// latency-critical, while a pipeline would need per-correlation
/// demultiplexing that buys nothing here and is somewhere else to get
/// the mapping from reply to participant wrong.
fn pump(s: &mut CoordState, now: u64) {
    if s.inflight != Step::Wait || now < s.retry_at_ms {
        return;
    }
    let step = s.machine.step();
    // Instrumentation. The merge pump taught this the hard way: five
    // plausible hypotheses each produced a fix that changed nothing,
    // and one line showing what was ACTUALLY happening ended it in a
    // minute. `st` is the Step discriminant, `ph` the machine phase.
    {
        let mut msg = *b"[txnc] step st=0 ph=0 err=00";
        msg[15] = b'0'
            + match step {
                Step::WriteRecord(_) => 1,
                Step::Prepare(_) => 2,
                Step::Resolve { .. } => 3,
                Step::Wait => 4,
                Step::Done(_) => 5,
            };
        msg[20] = b'0'
            + match s.machine.phase() {
                Phase::Idle => 0,
                Phase::OpeningRecord => 1,
                Phase::Preparing => 2,
                Phase::Staging => 3,
                Phase::Deciding => 4,
                Phase::Resolving => 5,
                Phase::Done => 6,
            };
        msg[26] = b'0' + ((s.m_errors / 10) % 10) as u8;
        msg[27] = b'0' + (s.m_errors % 10) as u8;
        // SAFETY: syscalls non-null while stepping.
        unsafe { dev_log(&*s.syscalls, 2, msg.as_ptr(), msg.len()) };
    }
    let sent = match step {
        Step::WriteRecord(status) => send_record(s, status),
        Step::Prepare(i) => send_prepare(s, i),
        Step::Resolve { index, committed } => send_resolve(s, index, committed),
        Step::Wait => return,
        Step::Done(outcome) => {
            s.state = S_DONE;
            match outcome {
                TxnOutcome::Committed => s.m_committed += 1,
                TxnOutcome::Aborted => s.m_aborted += 1,
                _ => s.m_errors += 1,
            }
            s.m_phase = 9;
            // Its record goes once the outcome is told: `pump_upkeep` runs
            // after that, and a full list leaves it to the sweep.
            if let (Some(r), Some(slot)) = (s.machine.settled(), s.settle.get_mut(s.settle_n)) {
                *slot = Finished {
                    txn_id: r.transaction_id,
                    home: r.home_range_id,
                    epoch: r.epoch,
                    opened_at: r.opened_at,
                };
                s.settle_n += 1;
            }
            return;
        }
    };
    if sent {
        s.inflight = step;
        s.sent_ms = now;
    } else {
        // Channel full, or the request would not fit. Release the
        // machine's claim so the same step is re-issued next tick
        // rather than skipped — a skipped prepare is a participant
        // that never votes.
        match step {
            Step::Prepare(i) => s.machine.on_send_lost(i),
            Step::Resolve { index, .. } => s.machine.on_send_lost(index),
            _ => {}
        }
        s.m_errors += 1;
        s.retry_at_ms = now + RETRY_PAUSE_MS;
    }
}

/// The oldest finished transaction's record has been asked to go: done, or
/// refused and left to the sweep.
fn settled_oldest(s: &mut CoordState) {
    s.settle.copy_within(1.., 0);
    s.settle_n = s.settle_n.saturating_sub(1);
}

/// Delete the records of finished transactions, this coordinator's first and
/// then what the sweep finds: one request at a time, beside the transaction's
/// own.
fn pump_upkeep(s: &mut CoordState, now: u64) {
    if s.upkeep_corr != 0 {
        if now.saturating_sub(s.upkeep_sent_ms) < ATTEMPT_TIMEOUT_MS {
            return;
        }
        s.upkeep_corr = 0;
        if s.upkeep_settles {
            settled_oldest(s);
        } else {
            s.sweeper.on_unanswered();
            rest_after_pass(s, now);
        }
    }
    let out = s.env.get_mut(INNER_AT..).unwrap_or(&mut []);
    let request = match s.settle.first().filter(|_| s.settle_n > 0) {
        Some(f) => TransactionRecord::settled(f.txn_id, f.home, f.epoch, f.opened_at)
            .encode(out)
            .map(|n| (KV_OP_TXN_RECORD, n)),
        None => {
            if s.sweeper.at_rest() {
                if now < s.sweep_at_ms {
                    return;
                }
                s.sweeper.begin();
            }
            s.sweeper.request(out)
        }
    };
    let settles = s.settle_n > 0;
    let identity = if settles {
        [0; 3]
    } else {
        s.sweeper.identity()
    };
    let Some((op, n)) = request else {
        return;
    };
    let corr = next_corr(s);
    // With no room on the channel it goes with a later step.
    if kv_send_as(s, corr, identity, op, n) {
        s.upkeep_corr = corr;
        s.upkeep_sent_ms = now;
        s.upkeep_settles = settles;
    }
}

/// The sweeper has heard about its last request: if that was the pass's last,
/// the next begins after a pause.
fn rest_after_pass(s: &mut CoordState, now: u64) {
    if s.sweeper.at_rest() {
        s.sweep_at_ms = now.saturating_add(if s.sweeper.deleted() {
            SWEEP_AGAIN_MS
        } else {
            SWEEP_EVERY_MS
        });
    }
}

/// Interpret a reply to the outstanding request. Its body is a prepare's
/// floor, or what the record is that refused a record write.
fn on_kv_response(s: &mut CoordState, result: u8, body: &[u8], now: u64) {
    let word = |at: usize| Some(u64::from_le_bytes(*body.get(at..)?.first_chunk()?));
    if result == types::KV_RESULT_OUTCOME_UNKNOWN {
        s.m_errors += 1;
        s.retry_at_ms = now + RETRY_PAUSE_MS;
        on_unanswered(s);
        return;
    }
    let step = core::mem::replace(&mut s.inflight, Step::Wait);
    match step {
        Step::WriteRecord(status) => {
            if result == KV_RESULT_OK {
                if let (TxnStatus::Pending, Some(at)) = (status, word(OPENED_AT)) {
                    s.machine.on_opened(at);
                }
                s.machine.on_record_acked(status);
                s.m_phase = match status {
                    TxnStatus::Pending => 1,
                    TxnStatus::Staging => 2,
                    TxnStatus::Committed => 3,
                    TxnStatus::Aborted | TxnStatus::Settled => 4,
                };
            } else if result == KV_RESULT_CAS_FAILED {
                // The status move was refused: the record is decided. Found by
                // the reopening `Pending` of a declared transaction, the
                // decision is a previous incarnation's of THIS coordinator;
                // by any later write, the abort of one taken for dead. Both
                // are carried out. That one may have been finished too, its
                // record deleted (`txn.rs`, "When a record goes"): no record,
                // or one opened since, means aborted to a coordinator that
                // never sent a `Committed`, and nothing to one that did and
                // heard no answer. Anything else is another's record: stand
                // down.
                let status_now = body.first().copied().unwrap_or(0);
                let decided = match TxnStatus::from_u8(status_now) {
                    Some(TxnStatus::Committed) if word(COMMIT_TS_AT).is_some() => Some(true),
                    Some(TxnStatus::Aborted) => Some(false),
                    _ if status != TxnStatus::Pending && !s.commit_lost => Some(false),
                    _ => None,
                };
                let resumed = match decided {
                    Some(_) if status == TxnStatus::Pending && s.dynamic => false,
                    Some(committed) => {
                        let commit_ts = word(COMMIT_TS_AT).unwrap_or(0);
                        s.machine.on_opened(word(OPENED_AT).unwrap_or(0));
                        if status == TxnStatus::Pending {
                            s.machine.resume_decided(committed, commit_ts);
                        } else {
                            s.machine.on_overruled(committed, commit_ts);
                            stop_by(s, TXN_SUBMIT_REFUSED);
                        }
                        s.m_phase = if committed { 3 } else { 4 };
                        true
                    }
                    None => false,
                };
                if !resumed {
                    if status == TxnStatus::Pending {
                        // Nothing is staged behind a record never opened.
                        stop_by(s, TXN_SUBMIT_REFUSED);
                    } else {
                        s.stopped_by = None;
                    }
                    s.machine.on_record_refused();
                    s.m_errors += 1;
                }
            } else {
                // Written again after a pause — except an opening record
                // refused for good, behind which nothing is staged.
                s.m_errors += 1;
                s.retry_at_ms = now + RETRY_PAUSE_MS;
                if status == TxnStatus::Pending
                    && !may_retry(result)
                    && result != types::KV_RESULT_INTERNAL
                {
                    stop_by(s, TXN_SUBMIT_REFUSED);
                    s.machine.on_record_refused();
                }
            }
        }
        Step::Prepare(i) => {
            // OK = prepared. CAS_FAILED = a comparison failed: a vote to
            // abort, not a transport error. A refusal that applied nothing
            // is asked again — but not TXN_PENDING, another transaction's
            // intent: two that each wait for the other's would both wait
            // out their deadlines. Anything else is a fault, and a fault is
            // not a yes.
            match result {
                KV_RESULT_OK if word(0).is_some() => {
                    s.machine.commit_no_earlier_than(word(0).unwrap_or(0));
                    s.machine.on_prepare_reply(i, true);
                }
                KV_RESULT_CAS_FAILED => {
                    stop_by(s, TXN_SUBMIT_KEY_EXISTS);
                    s.machine.on_prepare_reply(i, false);
                }
                _ if may_retry(result) => {
                    s.m_errors += 1;
                    s.retry_at_ms = now + RETRY_PAUSE_MS;
                    s.machine.on_send_lost(i);
                }
                _ => {
                    s.m_errors += 1;
                    let reason = match result {
                        types::KV_RESULT_TXN_PENDING => TXN_SUBMIT_CONFLICT,
                        types::KV_RESULT_UNSUPPORTED | types::KV_RESULT_TOO_LARGE => {
                            TXN_SUBMIT_UNSUPPORTED
                        }
                        _ => TXN_SUBMIT_REFUSED,
                    };
                    stop_by(s, reason);
                    s.machine.on_deadline();
                }
            }
        }
        Step::Resolve { index, .. } => {
            if result == KV_RESULT_INTEGER {
                s.machine.on_resolve_acked(index);
            } else {
                // Resolution is retried until acked, forever: an
                // unresolved intent outlives its decision and blocks
                // every reader of that key.
                s.m_errors += 1;
                s.retry_at_ms = now + RETRY_PAUSE_MS;
                s.machine.on_send_lost(index);
            }
        }
        Step::Wait | Step::Done(_) => {}
    }
}

// ── ABI ───────────────────────────────────────────────────────────────

fluxor_rt::module_facts! { state: CoordState }

#[no_mangle]
#[link_section = ".text.module_new"]
pub extern "C" fn module_new(
    in_chan: i32,
    out_chan: i32,
    _ctrl_chan: i32,
    params: *const u8,
    params_len: usize,
    state: *mut u8,
    state_size: usize,
    syscalls: *const c_void,
) -> i32 {
    if state.is_null() || syscalls.is_null() {
        return -1;
    }
    if state_size < core::mem::size_of::<CoordState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    // SAFETY: the runtime guarantees `state` points at `state_size`
    // bytes of zeroed, suitably aligned storage for this module.
    let s = unsafe { &mut *state.cast::<CoordState>() };
    s.init(sys_ptr);
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(s, params, params_len) };
    }
    s.kv_in = in_chan;
    s.kv_out = out_chan;
    // A restarted coordinator must not take an answer to its predecessor's
    // request for its own. Without randomness only a declared transaction
    // runs, once per boot.
    if let Some(r) = random(s) {
        s.last_corr = u64::from_le_bytes(r);
        s.lease_corr = s.last_corr;
    }

    if s.mode == 0 {
        s.state = S_IDLE;
        return 0;
    }
    // SAFETY: sys_ptr non-null, checked above.
    unsafe {
        s.lease_in = dev_channel_port(&*sys_ptr, 0, 2);
        s.lease_out = dev_channel_port(&*sys_ptr, 1, 1);
    }
    if s.lease_in < 0 || s.lease_out < 0 {
        return -1;
    }
    if s.mode == 2 {
        // Dynamic cross-range transactions from relational_executor. No
        // declaration: sit idle until a `MSG_TXN_SUBMIT` arrives on
        // `submit_in`, drive it, and answer on `result_out`.
        // SAFETY: sys_ptr non-null, checked above.
        unsafe {
            s.submit_in = dev_channel_port(&*sys_ptr, 0, 1);
            s.result_out = dev_channel_port(&*sys_ptr, 1, 2);
        }
        if s.submit_in < 0 || s.result_out < 0 {
            return -1;
        }
        s.state = S_IDLE;
        return 0;
    }
    if s.mode != 1 {
        return -1;
    }
    // A zero id is not a transaction.
    if s.txn_id_lo == 0 {
        return -1;
    }
    if s.partition[0] == s.partition[1] {
        // Both halves in one partition is not a cross-range
        // transaction; it is a KV_OP_TXN, which already works and is
        // atomic without any of this.
        return -1;
    }
    // The high half is a fixed marker, so a declared transaction is
    // recognisable in a record dump.
    s.txn_id = (0x4C41_5454_4943_4500u128 << 64) | u128::from(s.txn_id_lo);
    for i in 0..PARTICIPANTS {
        let (khl, vhl) = (s.key_hex_len[i], s.val_hex_len[i]);
        if khl == 0 || vhl == 0 || khl == u16::MAX || vhl == u16::MAX {
            return -1;
        }
        let (kh, vh) = (khl as usize, vhl as usize);
        let mut kbuf = [0u8; OPERAND_MAX];
        let mut vbuf = [0u8; OPERAND_MAX];
        let mut khex = [0u8; OPERAND_MAX * 2];
        let mut vhex = [0u8; OPERAND_MAX * 2];
        khex[..kh].copy_from_slice(&s.key_hex[i][..kh]);
        vhex[..vh].copy_from_slice(&s.val_hex[i][..vh]);
        let (Some(kn), Some(vn)) = (
            hex_decode(&khex[..kh], &mut kbuf),
            hex_decode(&vhex[..vh], &mut vbuf),
        ) else {
            return -1;
        };
        s.key[i][..kn].copy_from_slice(&kbuf[..kn]);
        s.key_len[i] = kn as u16;
        s.val[i][..vn].copy_from_slice(&vbuf[..vn]);
        s.val_len[i] = vn as u16;
    }

    s.state = S_WAIT_DELAY;
    0
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    // SAFETY: `state` is the pointer handed to `module_new`.
    let s = unsafe { &mut *state.cast::<CoordState>() };
    let sys_ptr = s.syscalls;
    if sys_ptr.is_null() {
        return StepReturn::error(-1);
    }
    // SAFETY: sys_ptr non-null.
    let now = unsafe { dev_millis(&*sys_ptr) };
    if s.boot_ms == 0 {
        s.boot_ms = now.max(1);
        s.sweep_at_ms = now.saturating_add(SWEEP_EVERY_MS);
    }

    let state_was = s.state;
    // Drain one KV response per step (single in-flight correlation); one
    // read asks for another pass, as another may wait behind it.
    let mut read = false;
    // SAFETY: sys_ptr non-null; `env` is module-owned storage.
    unsafe {
        let sys = &*sys_ptr;
        if let Some((msg, len)) = read_envelope(&mut s.kv_inbox, sys, s.kv_in, &mut s.rx) {
            read = true;
            let payload = s.rx.get(..len).unwrap_or(&[]);
            // Log EVERY envelope, matched or not. "No reply arrived" and
            // "a reply arrived that we discarded" are different bugs and
            // look identical from the machine's side.
            let mut m = *b"[txnc] rx msg=000 len=0000 res=000 match=0";
            m[14] = b'0' + (msg / 100) % 10;
            m[15] = b'0' + (msg / 10) % 10;
            m[16] = b'0' + msg % 10;
            let pl = payload.len();
            m[22] = b'0' + ((pl / 1000) % 10) as u8;
            m[23] = b'0' + ((pl / 100) % 10) as u8;
            m[24] = b'0' + ((pl / 10) % 10) as u8;
            m[25] = b'0' + (pl % 10) as u8;
            if payload.len() >= RESP_HEAD {
                let r = payload[9];
                m[31] = b'0' + (r / 100) % 10;
                m[32] = b'0' + (r / 10) % 10;
                m[33] = b'0' + r % 10;
                let corr = u64::from_le_bytes(payload[0..8].try_into().unwrap_or([0; 8]));
                m[40] = if corr == s.corr { b'1' } else { b'0' };
            }
            dev_log(sys, 2, m.as_ptr(), m.len());
            if msg == MSG_KV_RESPONSE && payload.len() >= RESP_HEAD {
                let corr = u64::from_le_bytes(payload[0..8].try_into().unwrap_or([0; 8]));
                let result = payload[9];
                let blen = usize::from(u16::from_le_bytes([payload[18], payload[19]]));
                let body = payload.get(RESP_HEAD..RESP_HEAD + blen).unwrap_or(&[]);
                if corr == s.corr {
                    // The longest body read here, the sweep's walk apart.
                    let mut answer = [0u8; types::TXN_RECORD_ANSWER_LEN];
                    let n = body.len().min(answer.len());
                    answer[..n].copy_from_slice(&body[..n]);
                    on_kv_response(s, result, &answer[..n], now);
                } else if corr == s.upkeep_corr && s.upkeep_corr != 0 {
                    s.upkeep_corr = 0;
                    if s.upkeep_settles {
                        settled_oldest(s);
                    } else {
                        if result == types::KV_RESULT_OUTCOME_UNKNOWN {
                            s.sweeper.on_unanswered();
                        } else {
                            s.sweeper.on_answer(result, body);
                        }
                        rest_after_pass(s, now);
                    }
                }
            }
        }
    }

    if s.mode != 0 && pump_lease(s, now) {
        read = true;
    }

    // Dynamic mode: accept one submitted cross-range transaction when
    // idle. Serial by design — one transaction at a time, like the
    // declared path; a second submit waits behind the first.
    if s.mode == 2 && !s.dyn_active {
        // SAFETY: sys_ptr non-null; `env` module-owned.
        unsafe {
            let sys = &*sys_ptr;
            let mut env = [0u8; ENVELOPE_HDR + ENV_BUF];
            if let Some((msg, len)) = read_envelope(&mut s.submit_inbox, sys, s.submit_in, &mut env)
            {
                read = true;
                let payload = &env[..len];
                if msg == MSG_TXN_SUBMIT {
                    start_dynamic_txn(s, payload, now);
                }
            }
        }
    }

    match s.state {
        S_WAIT_DELAY => {
            if now.wrapping_sub(s.boot_ms) >= s.start_delay_ms as u64 {
                s.state = S_WAIT_LEASE;
            }
        }
        S_WAIT_LEASE => {
            if let Some(ts) = take_timestamp(s) {
                if begin_txn(s, ts).is_some() {
                    s.begun_ms = now;
                    s.state = S_RUNNING;
                } else {
                    s.m_errors += 1;
                    s.state = S_DONE;
                    s.dyn_outcome = s.dynamic.then_some(TXN_SUBMIT_REFUSED);
                }
            } else if s.dynamic && now.saturating_sub(s.begun_ms) >= LEASE_WAIT_MS {
                s.m_errors += 1;
                s.state = S_DONE;
                s.dyn_outcome = Some(TXN_SUBMIT_REFUSED);
            }
        }
        S_RUNNING => {
            check_deadlines(s, now);
            pump(s, now);
            if s.state == S_DONE && s.dynamic {
                s.dyn_outcome = Some(submit_outcome(s));
            }
        }
        _ => {}
    }

    if let Some(outcome) = s.dyn_outcome {
        report_dynamic(s, outcome);
    }
    if s.mode != 0 {
        pump_upkeep(s, now);
    }

    // SAFETY: sys_ptr non-null.
    unsafe {
        let sys = &*sys_ptr;
        if telemetry::counters_due(sys, now, &mut s.counters_ms) {
            telemetry::emit_counters(sys, &[s.m_phase, s.m_committed, s.m_aborted, s.m_errors]);
        }
        arm_wake(s, sys, now, read || s.state != state_was);
    }
    StepReturn::Continue
}

/// Arm the next step: another pass when this one read an envelope or moved
/// the transaction on, and otherwise the earliest deadline still owed.
/// Answers, grants and submits wake the module as they arrive; a refused
/// write waits for its channel to drain.
unsafe fn arm_wake(s: &CoordState, sys: &SyscallTable, now: u64, again: bool) {
    let mut w = Wake::new(now);
    w.again_if(again);
    if s.mode != 0 && s.ts_end.saturating_sub(s.ts_next) < LEASE_LOW {
        w.after(s.lease_asked_ms, LEASE_RETRY_MS);
    }
    match s.state {
        S_WAIT_DELAY => w.after(s.boot_ms, s.start_delay_ms as u64),
        S_WAIT_LEASE if s.dynamic => w.after(s.begun_ms, LEASE_WAIT_MS),
        S_RUNNING => {
            if s.inflight != Step::Wait {
                w.after(s.sent_ms, ATTEMPT_TIMEOUT_MS);
            } else {
                if s.retry_at_ms > now {
                    w.at(s.retry_at_ms);
                }
                if matches!(
                    s.machine.phase(),
                    Phase::OpeningRecord | Phase::Preparing | Phase::Staging
                ) {
                    w.after(s.begun_ms, DECISION_TIMEOUT_MS);
                }
            }
        }
        _ => {}
    }
    if s.mode != 0 {
        if s.upkeep_corr != 0 {
            w.after(s.upkeep_sent_ms, ATTEMPT_TIMEOUT_MS);
        } else if s.settle_n == 0 && s.sweeper.at_rest() {
            w.at(s.sweep_at_ms);
        }
    }
    if let Some(at) = telemetry::counters_next_ms(sys, s.counters_ms) {
        w.at(at);
    }
    w.arm(sys);
}

/// Stamp the 3-byte envelope header over a payload already staged at
/// `env[ENVELOPE_HDR..]` and write it. Mirrors the supervisor's helper.
///
/// # Safety
/// `sys` must be a live syscall table and `chan` a valid output port.
unsafe fn write_envelope(
    sys: &SyscallTable,
    chan: i32,
    msg_type: u8,
    payload_len: usize,
    env: &mut [u8],
) -> bool {
    if chan < 0 || payload_len > u16::MAX as usize {
        return false;
    }
    env[0] = msg_type;
    env[1] = (payload_len & 0xFF) as u8;
    env[2] = ((payload_len >> 8) & 0xFF) as u8;
    let total = wire::ENVELOPE_HDR + payload_len;
    (sys.channel_write)(chan, env.as_mut_ptr(), total) == total as i32
}
