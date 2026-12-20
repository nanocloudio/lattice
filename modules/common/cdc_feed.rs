//! cdc_feed — the CDC egress pump's feed state machine, extracted from
//! the module shell so the whole protocol is host-testable.
//!
//! Dual-target facade: `#[path]`-mounted by `modules/app/cdc_pump`
//! (which owns channels, params and the syscall table) and by the host
//! conformance suite (`tests/harness/tests/contract_cdc_feed.rs`,
//! which drives it against a simulated KV provider and sink). Every
//! side effect goes through [`FeedIo`]; the core never touches a
//! channel or a clock, so a test can replay any interleaving —
//! multi-page windows, backpressure, link loss, compaction lapse,
//! crash-resume — deterministically.
//!
//! # Checkpoint protocol
//!
//! Pointer record `\x00cdc/ckpt/<feed_id>` holds
//! `[generation:u64][owner_epoch:u32]` and is the only conditionally
//! written record (`KV_OP_CAS` on its `mod_revision` witness).
//! Generation records `\x00cdc/ckpt/<feed_id>/g/<generation>`
//! hold `[state:u8][scan_cursor:u64][FeedCursor:50]` and are plain
//! puts — a torn write of generation n+1 is invisible until the
//! pointer names it. A CAS failure re-reads the pointer: a higher
//! epoch means this pump is deposed (HALTED); its own epoch means a
//! self-race or a lost answer, resolved by adopting the stored position
//! when it is ahead (monotonic max — a cursor never regresses) and
//! retrying.
//!
//! Once the pointer names generation n, generation n-1 is deleted, and the
//! next checkpoint is not started until it is: a crash leaves at most one
//! superseded record, which the resume deletes. A reader that followed an
//! older pointer can therefore find its generation gone, and reads the
//! pointer again; only a pointer that still names a missing generation is
//! a broken checkpoint.
//!
//! # Refusals by the store
//!
//! Every request goes through [`kv_call::KvCall`]. Reads wait out a refusal
//! that means "not now" and are asked again when nobody answers: the pump
//! has nothing to do without them. Checkpoint writes are asked once and
//! given back, so a store that takes no writes does not stop the feed from
//! reading. After any failure the same kind of work waits ([`Pace`]);
//! [`WEDGE_BUDGET`] failures in a row, not counting "not now", are WEDGED.
//!
//! # Streaming windows
//!
//! A window is `(window_from, window_hi]`: BOTH bounds are frozen for
//! the window's whole life. The provider's page cursor is an ordinal
//! within that fixed window (a key-ordered walk — NOT revision order),
//! so moving either bound between pages shifts every ordinal and the
//! resumed page silently skips events. `window_from` latches
//! `cur_revision` when the window opens; `window_hi` pins to the first
//! page's head revision; `cur_revision` advances ONLY at window close.
//! (The historical bug: `from` tracked the last published event's
//! revision, which in a key-ordered walk is an arbitrary mid-window
//! revision — every multi-page window dropped events and the
//! checkpoint advanced past them.)
//!
//! # Publishing (the exchange contract)
//!
//! The pump is a REQUESTER of the fluxor SDK exchange contract
//! (`contracts/exchange.rs`) toward any `stream.ordered_ack` provider.
//! Each event is one PUBLISH exchange carried whole in its request
//! HEAD: the exchange id is the event's ring correlation
//! (`ExchangeId::from_u64(corr)`), `target` the ordering key
//! (`cdc_wire::sink_msg_key`: `[table_id:u32 BE][key…]`), the body the
//! encoded `CdcEvent` envelope, `flag::BROADCAST` on control events that
//! must reach every ordering unit (resolved watermarks, the
//! backfill-complete marker), op PUBLISH with verb 0, `resp_credit` 0 (a
//! sink's OK carries no body).
//!
//! Every published request record is retained verbatim in a bounded ring
//! — the in-flight window. The answer decides each entry:
//!
//! - outcome OK: durably accepted; the contiguous accepted prefix folds into
//!   the checkpoint candidate.
//! - BUSY, UNAVAILABLE, TIMEOUT or FAILED, or a provider ABORT: not
//!   accepted, retryable; the entry is re-issued after a backoff (100 ms,
//!   doubling to 5 s, reset by the next OK), and nothing new is published
//!   while any re-issue is owed.
//! - any other outcome: a refusal; counted, surfaced, and deliberately NOT
//!   skipped — the contiguous prefix stops there, so the checkpoint can
//!   never claim the hole was delivered.
//!
//! LINK DOWN marks every entry still open unknowable; LINK UP re-issues
//! them in ring order. An event read while the link is down joins the
//! window owed rather than sent, and goes out with that re-issue. The pump does not wait for a LINK UP before its
//! first publish — LINK only reports a change. A full ring is
//! backpressure: the pump stops reading feed pages until answers drain
//! it, and reports STALLED past a grace period.
//!
//! # Resolved watermarks
//!
//! `resolved(T)` promises nothing at or below T remains unpublished,
//! so T can never be the LIVE fence frontier: any response's fence
//! tail (a checkpoint ack, a mid-window page) can carry a frontier
//! covering feed-range writes the pump has not read yet, and a
//! snapshot-bounded scan reports its pinned head while that frontier
//! runs ahead of it. Nor can it be the highest timestamp published: a
//! cross-range transaction's write is stamped with the timestamp its
//! transaction commits at, and lands after writes with later ones.
//!
//! The only honest T is `safe_frontier`: the frontier the OPENING answer
//! of a window carried (`window_closed`), taken once the whole window is
//! published. The store states it for the revision that answer names, the
//! window's upper bound: every version still to come is stamped above it,
//! what its unresolved transactions may yet write included. At the close
//! every feed-range write at or below it is published or in the ring, and
//! the emit gate additionally requires the ring empty (all acked).
//!
//! An unresolved transaction holds T back until its intents are gone. One
//! whose coordinator died is settled only by a reader it blocks, and there
//! may be none: a feed whose frontier has stood for [`SETTLE_AFTER_MS`]
//! asks for it (`VERSIONS_FLAG_SETTLE`).
//!
//! # Compaction lapse (`on_lapse`)
//!
//! `KV_RESULT_COMPACTED` on a feed page means GC reclaimed the open
//! window. With `on_lapse: backfill` the feed RE-LATCHES: it re-reads
//! the pointer (adopting the live CAS witness), then instead of
//! resuming the compacted cursor it starts a fresh backfill at that
//! response's head revision — checkpointed immediately as a state
//! flip, so a crash mid-relatch converges to the same place. With
//! `on_lapse: halt` it parks HALTED. A backfill whose own snapshot
//! gets compacted is an operator problem and HALTs either way.
//!
//! # System-prefix guard
//!
//! The system prefix is structural here: [`FeedCore::validate_config`]
//! refuses a keyrange whose prefix begins with `0x00`, so a feed can
//! never observe its own checkpoint writes.

#![allow(
    clippy::duplicate_mod,
    reason = "cdc_feed mounts types, wire and cdc_wire, which cdc_pump also mounts by its \
              own path"
)]

#[path = "types.rs"]
pub mod types;

#[path = "wire.rs"]
pub mod wire;

#[path = "cdc_wire.rs"]
pub mod cdc_wire;

// The single mount of the SDK contract for this tree. Consumers that mount
// `cdc_feed` reach it as `cdc_feed::exchange` rather than mounting the file a
// second time, which rustc would treat as an unrelated module.
pub use fluxor_abi::contracts::exchange;

#[path = "db_ops.rs"]
pub mod db_ops;

#[path = "compaction_floor.rs"]
pub mod compaction_floor;

// Reads `crate::types` and `crate::wire`: a consumer re-exports this
// file's own mounts of them at its root.
#[path = "kv_call.rs"]
pub mod kv_call;

use cdc_wire::{
    resolved_event, sink_msg_key, CdcEvent, CDC_FLAG_BACKFILL, CDC_KIND_DELETE, CDC_KIND_PUT,
};
use compaction_floor::{RetentionClaim, CLAIM_SOURCE_WATCH, GC_CLAIM_WIRE_LEN};
use exchange::{
    abort, flag, link, op, outcome, parse_response, write_abort, write_request_head, ExchangeId,
    Plain, Record, RequestHead, HDR, REQ_HEAD_FIXED,
};
use kv_call::{not_now, KvCall, Retry, Step, BODY_AT};
use types::{
    KV_OP_CAS, KV_OP_DELETE, KV_OP_GET, KV_OP_PUT, KV_OP_SCAN_VERSIONS, KV_OP_SNAPSHOT_VERSIONS,
    KV_RESULT_CAS_FAILED, KV_RESULT_COMPACTED, KV_RESULT_INTEGER, KV_RESULT_NOT_FOUND,
    KV_RESULT_OK, KV_RESULT_VERSIONS, PROTO_ETCD, REQ_LINEARIZABLE, REQ_SERIALIZABLE,
    VERSION_KIND_DELETE,
};
use wire::MSG_RETENTION_CLAIM;

/// Every side effect the feed machine can have. The module shell
/// implements this over syscalls; the host harness implements it over
/// Vecs and a scripted world. Each send is one complete channel record
/// — a `false` return is channel backpressure and the core treats it as
/// retryable.
pub trait FeedIo {
    /// Ship a `MSG_KV_REQUEST` frame (3-byte envelope included) toward
    /// the router pair.
    fn send_kv(&mut self, frame: &[u8]) -> bool;
    /// Ship one exchange request record (a publish HEAD, or an ABORT)
    /// toward the sink on `request_out`.
    fn ship(&mut self, record: &mut [u8]) -> bool;
    /// Ship a `MSG_RETENTION_CLAIM` frame toward the GC coordinator.
    fn send_claim(&mut self, frame: &mut [u8]) -> bool;
    /// Diagnostic log line (state moves, CAS outcomes, wedge ticks) —
    /// a stuck pump must be diagnosable from the boot log alone.
    fn log(&mut self, tag: &[u8; 4], value: u64);
}

// ── Feed lifecycle states ─────────────────────────────────────────────

pub const ST_CREATED: u8 = 0;
pub const ST_BACKFILL: u8 = 1;
pub const ST_STREAMING: u8 = 2;
pub const ST_STALLED: u8 = 3;
pub const ST_NEEDS_BACKFILL: u8 = 4;
pub const ST_WEDGED: u8 = 5;
pub const ST_HALTED: u8 = 6;

// ── Internal KV request phases ────────────────────────────────────────

pub const P_IDLE: u8 = 0;
/// Pointer read (startup resume, and rule-5 re-read after CAS failure).
pub const P_PTR_READ: u8 = 1;
pub const P_GEN_READ: u8 = 2;
pub const P_GEN_WRITE: u8 = 3;
pub const P_PTR_CAS: u8 = 4;
pub const P_FEED_PAGE: u8 = 5;
pub const P_BACKFILL_PAGE: u8 = 6;
/// Deleting the generation the pointer has moved past.
pub const P_GEN_DROP: u8 = 7;

/// Published-but-unacked ring capacity — the in-flight window. Full
/// ring = backpressure.
pub const UNACKED_CAP: usize = 16;

pub const KEY_MAX: usize = 256;

/// The largest publish request record: the HEAD's fixed parts, the
/// ordering key (`[table_id:u32][key…]`) and the worst-case envelope.
pub const PUBLISH_RECORD_MAX: usize =
    HDR + REQ_HEAD_FIXED + 4 + KEY_MAX + cdc_wire::CDC_ENVELOPE_MAX;

/// Backoff after a 5xx answer from the sink, and after a failure of the
/// store: the first wait, and its ceiling.
pub const RETRY_MIN_MS: u64 = 100;
pub const RETRY_MAX_MS: u64 = 5000;
/// How long the frontier stands before the feed asks what holds it back.
/// Long past an ordinary commit; a transaction whose coordinator died is
/// aborted 60 s after it began (`txn::TXN_LIFETIME_MS`), so asking sooner
/// would not end it sooner.
pub const SETTLE_AFTER_MS: u64 = 5000;

/// How often a caught-up feed with no window open asks for a new one.
pub const CAUGHT_UP_POLL_MS: u64 = 100;

/// The largest request the pump sends: a feed page's two span bounds, its
/// window, its cursor and its limit.
const CALL_BUF: usize = BODY_AT + 2 * (2 + KEY_MAX) + 8 + 8 + 8 + 2 + 1;

/// Where the pump's correlation ids start. The router keys its inflight
/// table by correlation id alone, and every requester on the graph shares
/// it, so two that both counted from 1 would take each other's answers.
/// Bit 61 keeps this feed's clear of the requesters that count from zero
/// and of the router's own (bit 63).
const CDC_CORR_BASE: u64 = 0x2000_0000_0000_0000;

/// Default feed-page request size (`page_limit` param). The worker
/// byte-bounds its reply anyway; the limit only caps work per response.
pub const PAGE_LIMIT_DEFAULT: u16 = 16;

/// Consecutive failures of one kind of work before the feed is WEDGED.
pub const WEDGE_BUDGET: u32 = 16;

/// When work the store failed may be tried again.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Pace {
    pub at_ms: u64,
    pub wait_ms: u64,
    /// Failures in a row that count toward [`WEDGE_BUDGET`].
    pub failures: u32,
}

impl Pace {
    const NEW: Self = Self {
        at_ms: 0,
        wait_ms: RETRY_MIN_MS,
        failures: 0,
    };

    fn ready(&self, now_ms: u64) -> bool {
        now_ms >= self.at_ms
    }

    fn hold(&mut self, now_ms: u64) {
        self.at_ms = now_ms.wrapping_add(self.wait_ms);
        self.wait_ms = (self.wait_ms * 2).min(RETRY_MAX_MS);
    }
}

/// One retained unacked publish: the full request record for re-issue,
/// plus the
/// SAFE RESUME POSITION this entry promotes when it and everything
/// before it is acked. An event's own revision is NOT that position:
/// the provider walks windows in key order, so acking one
/// high-revision event mid-window says nothing about lower-revision
/// events still unread — a fold that maxed raw event revisions let a
/// checkpoint overshoot an open window and lose everything unacked
/// behind it on resume. Instead each entry carries the position that
/// BECOMES durable-safe at its contiguous ack:
///
/// - streaming event: `ck_rev = window_from` (a resume re-reads the
///   whole window — duplicates, never gaps); the window's LAST entry
///   is patched to `window_hi` at close.
/// - backfill row: `ck_rev = backfill_at`, `ck_scan` = the row's
///   post-publish scan ordinal, `ck_state = BACKFILL`.
/// - backfill-complete marker: `ck_state = STREAMING` — the durable
///   state flip rides the marker's ACK, so a checkpoint can never
///   claim the scan finished while rows are still unacked.
/// - resolved watermark: neutral (`ck_rev = 0`, fold is monotonic max).
#[repr(C)]
pub struct Unacked {
    /// The exchange id's counter (`ExchangeId::from_u64(corr)`).
    pub corr: u64,
    pub ck_rev: u64,
    pub ck_scan: u64,
    pub ck_state: u8,
    pub commit_ts: u64,
    pub len: u16,
    pub acked: bool,
    pub refused: bool,
    /// An exchange is open for this entry: issued, not yet answered.
    pub open: bool,
    /// The entry must be issued again (LINK DOWN, or a 5xx answer).
    pub owed: bool,
    pub record: [u8; PUBLISH_RECORD_MAX],
}

/// The whole feed machine. The module shell owns one inside its state
/// struct; a host test heap-boxes one (it is large — the ring retains
/// worst-case frames).
#[repr(C)]
pub struct FeedCore {
    // ── params (written by the shell's TLV parser / test setup) ──
    pub feed_id: u32,
    pub table_id: u32,
    pub proto: u32,
    pub owner_epoch: u32,
    /// `on_lapse`: 1 = backfill, 0 = halt.
    pub on_lapse_backfill: u32,
    /// Start with a backfill when no checkpoint exists.
    pub backfill_on_create: u32,
    pub checkpoint_interval_events: u32,
    pub checkpoint_interval_ms: u32,
    pub resolved_interval_ms: u32,
    pub claim_interval_ms: u32,
    pub retention_budget_ms: u32,
    pub stall_grace_ms: u32,
    /// Feed-page request size, clamped to `1..=PAGE_LIMIT_DEFAULT`.
    pub page_limit: u16,
    /// Keyrange prefix, set via hex param.
    pub prefix: [u8; KEY_MAX],
    pub prefix_len: u16,

    // ── feed state ──
    pub state: u8,
    pub phase: u8,
    /// The sink's link, as its LINK records last reported it. Up until a
    /// LINK DOWN says otherwise.
    pub link_up: bool,
    /// Earliest time an owed re-issue after a 5xx may go out, and the
    /// wait the next 5xx adds.
    pub retry_at_ms: u64,
    pub backoff_ms: u64,
    /// Config refused at init (bad prefix) — hard no-serve.
    pub config_bad: bool,
    /// A compaction lapse is being re-latched: the next pointer read
    /// starts a fresh backfill instead of adopting the (compacted)
    /// generation cursor.
    pub force_backfill: bool,

    pub corr_next: u64,
    /// The one store request in flight; `phase` says what it is for.
    pub call: KvCall<CALL_BUF>,
    /// Pacing of the reads, and of the checkpoint writes.
    pub read_pace: Pace,
    pub ck_pace: Pace,

    // Cursor (in-flight; the durable one is whatever the checkpoint
    // holds). Single-range v1: revision + timestamp carry the
    // position, range identity is the implicit range.
    pub cur_revision: u64,
    /// The highest commit timestamp published.
    pub cur_timestamp: u64,
    /// Frozen lower bound of the open window (exclusive). Latched from
    /// `cur_revision` when the window opens and NEVER moved until it
    /// closes — the provider's page ordinals are relative to it.
    pub window_from: u64,
    /// Pinned upper bound of the open window; 0 = none open.
    pub window_hi: u64,
    /// Provider ordinal within the open window.
    pub window_cursor: u64,
    /// The frontier its opening answer carried.
    pub window_closed: u64,

    // Backfill.
    pub backfill_at: u64,
    pub backfill_cursor: u64,

    // Checkpoint plumbing.
    pub ptr_witness: u64,
    pub ptr_generation: u64,
    /// A generation the pointer has moved past, still to be deleted; 0 =
    /// none.
    pub drop_generation: u64,
    /// The generation the pointer named and the store did not hold.
    pub missing_generation: u64,
    /// Contiguous-acked checkpoint candidate.
    pub ck_revision: u64,
    pub ck_timestamp: u64,
    pub ck_state: u8,
    pub ck_scan_cursor: u64,
    /// Last durably checkpointed position.
    pub ck_durable_revision: u64,
    /// Lifecycle state byte of the last durable checkpoint; a state
    /// flip (BACKFILL -> STREAMING) is durable progress even when the
    /// cursor has not moved, so it makes a checkpoint due by itself.
    pub ck_durable_state: u8,
    pub last_ck_ms: u64,
    pub acked_since_ck: u32,

    // Resolved watermark cadence.
    /// Raw fence frontier — the newest commit frontier any response
    /// tail carried. Diagnostic only; never emitted as resolved.
    pub frontier: u64,
    /// The emit-safe frontier: `window_closed` of the last window closed.
    /// Every feed-range write at or below it is published or ringed, and
    /// every unpublished one sits at a strictly greater timestamp.
    pub safe_frontier: u64,
    /// When it last moved, or the store was last asked what holds it.
    pub settle_ms: u64,
    /// The window being opened asks that.
    pub settling: bool,
    pub last_resolved_sent: u64,
    pub last_resolved_ms: u64,
    pub caught_up: bool,

    // Retention claim cadence.
    pub last_claim_ms: u64,
    pub claim_seq: u32,

    // Stall tracking.
    pub blocked_since_ms: u64,
    /// What the feed was doing when it went STALLED. Not `ck_state`: that
    /// is BACKFILL until the marker is accepted, and a finished scan must
    /// not be taken up again.
    pub stalled_from: u8,
    /// Backfill scan finished; the `backfill_complete` marker is still
    /// owed (ring was full when the scan completed).
    pub backfill_marker_owed: bool,
    /// Caught-up poll cadence.
    pub last_poll_ms: u64,
    // Unacked ring: `ring[tail..head)` modulo capacity.
    pub ring_head: u32,
    pub ring_tail: u32,
    pub ring: [Unacked; UNACKED_CAP],

    // ── counters (manifest order) ──
    pub m_published: u64,
    pub m_acked: u64,
    pub m_refusals: u64,
    pub m_replays: u64,
    pub m_checkpoints: u64,
    pub m_resolved: u64,
    pub m_backfill_rows: u64,
    pub m_compacted: u64,
}

impl FeedCore {
    pub fn init(&mut self) {
        self.feed_id = 1;
        self.table_id = 0;
        self.proto = PROTO_ETCD as u32;
        self.owner_epoch = 1;
        self.on_lapse_backfill = 1;
        self.backfill_on_create = 1;
        self.checkpoint_interval_events = 32;
        self.checkpoint_interval_ms = 1000;
        self.resolved_interval_ms = 1000;
        self.claim_interval_ms = 1000;
        self.retention_budget_ms = 60_000;
        self.stall_grace_ms = 2000;
        self.page_limit = PAGE_LIMIT_DEFAULT;
        self.prefix = [0; KEY_MAX];
        self.prefix_len = 0;
        self.state = ST_CREATED;
        self.phase = P_IDLE;
        self.link_up = true;
        self.retry_at_ms = 0;
        self.backoff_ms = RETRY_MIN_MS;
        self.config_bad = false;
        self.force_backfill = false;
        self.corr_next = 1;
        self.call = KvCall::new(CDC_CORR_BASE);
        self.read_pace = Pace::NEW;
        self.ck_pace = Pace::NEW;
        self.cur_revision = 0;
        self.cur_timestamp = 0;
        self.window_from = 0;
        self.window_hi = 0;
        self.window_cursor = 0;
        self.backfill_at = 0;
        self.backfill_cursor = 0;
        self.ptr_witness = 0;
        self.ptr_generation = 0;
        self.drop_generation = 0;
        self.missing_generation = 0;
        self.ck_revision = 0;
        self.ck_timestamp = 0;
        self.ck_state = ST_CREATED;
        self.ck_scan_cursor = 0;
        self.ck_durable_revision = 0;
        self.ck_durable_state = ST_CREATED;
        self.last_ck_ms = 0;
        self.acked_since_ck = 0;
        self.frontier = 0;
        self.safe_frontier = 0;
        self.window_closed = 0;
        self.settle_ms = 0;
        self.settling = false;
        self.last_resolved_sent = 0;
        self.last_resolved_ms = 0;
        self.caught_up = false;
        self.last_claim_ms = 0;
        self.claim_seq = 0;
        self.blocked_since_ms = 0;
        self.stalled_from = ST_STREAMING;
        self.backfill_marker_owed = false;
        self.last_poll_ms = 0;
        self.ring_head = 0;
        self.ring_tail = 0;
        let mut i = 0;
        while i < UNACKED_CAP {
            self.ring[i] = Unacked {
                corr: 0,
                ck_rev: 0,
                ck_scan: 0,
                ck_state: ST_STREAMING,
                commit_ts: 0,
                len: 0,
                acked: false,
                refused: false,
                open: false,
                owed: false,
                record: [0; PUBLISH_RECORD_MAX],
            };
            i += 1;
        }
        self.m_published = 0;
        self.m_acked = 0;
        self.m_refusals = 0;
        self.m_replays = 0;
        self.m_checkpoints = 0;
        self.m_resolved = 0;
        self.m_backfill_rows = 0;
        self.m_compacted = 0;
    }

    /// Post-params validation. A keyrange under the system prefix
    /// would feed on its own checkpoints — a self-amplifying loop.
    /// Refused, loudly and permanently. Also clamps `page_limit`.
    pub fn validate_config(&mut self) {
        if self.prefix_len == 0 || self.prefix[0] == 0x00 {
            self.config_bad = true;
            self.state = ST_HALTED;
        }
        self.page_limit = self.page_limit.clamp(1, PAGE_LIMIT_DEFAULT);
    }

    pub fn ring_len(&self) -> u32 {
        self.ring_head.wrapping_sub(self.ring_tail)
    }

    pub fn ring_full(&self) -> bool {
        self.ring_len() as usize >= UNACKED_CAP
    }

    // ── KV request issuance ──────────────────────────────────────────

    /// Put the staged body in flight for `phase`. One request at a time.
    fn start(&mut self, now_ms: u64, op: u8, body_len: usize, phase: u8) {
        let (consistency, retry) = match phase {
            // After a restart the store legally serves serializable reads
            // from mid-replay state, and a resume decided on that adopts a
            // superseded cursor or invents a fresh feed. The fence holds
            // the answer until apply has caught the commit horizon.
            P_PTR_READ | P_GEN_READ => (REQ_LINEARIZABLE, Retry::Forever),
            // Its refusal is the answer: asked again until the transaction
            // is over, it would keep the feed from reading meanwhile.
            P_FEED_PAGE if self.settling => (REQ_SERIALIZABLE, Retry::Once),
            P_FEED_PAGE | P_BACKFILL_PAGE => (REQ_SERIALIZABLE, Retry::Forever),
            _ => (REQ_SERIALIZABLE, Retry::Once),
        };
        if self
            .call
            .start(self.proto as u8, consistency, op, body_len, retry, now_ms)
        {
            self.phase = phase;
        }
    }

    /// Write the request in flight when it is due.
    fn drive_call(&mut self, io: &mut impl FeedIo, now_ms: u64) {
        match self.call.step(now_ms) {
            Step::Write => {
                if io.send_kv(self.call.frame()) {
                    self.call.wrote(now_ms);
                }
            }
            // Only a checkpoint write is given up. It starts again from
            // the generation record; should the pointer have moved after
            // all, the CAS fails and reads it back.
            Step::Failed => {
                io.log(b"tmot", u64::from(self.phase));
                self.phase = P_IDLE;
                self.ck_pace.hold(now_ms);
            }
            Step::Idle | Step::Wait => {}
        }
    }

    // ── Checkpoint keys ──────────────────────────────────────────────

    /// `\x00cdc/ckpt/<feed_id LE 4>` — the pointer record.
    pub fn ptr_key(&self, out: &mut [u8; KEY_MAX]) -> usize {
        let tag = b"\x00cdc/ckpt/";
        out[..tag.len()].copy_from_slice(tag);
        out[tag.len()..tag.len() + 4].copy_from_slice(&self.feed_id.to_le_bytes());
        tag.len() + 4
    }

    /// `\x00cdc/ckpt/<feed_id>/g/<generation LE 8>` — a generation record.
    pub fn gen_key(&self, generation: u64, out: &mut [u8; KEY_MAX]) -> usize {
        let n = self.ptr_key(out);
        out[n..n + 3].copy_from_slice(b"/g/");
        out[n + 3..n + 11].copy_from_slice(&generation.to_le_bytes());
        n + 11
    }

    fn encode_gen_record(&self, out: &mut [u8]) -> Option<usize> {
        if out.len() < GEN_RECORD_LEN {
            return None;
        }
        out[0] = self.ck_state;
        out[1..9].copy_from_slice(&self.ck_scan_cursor.to_le_bytes());
        let mut range_id = [0u8; 16];
        range_id[15] = 1;
        let cur = db_ops::FeedCursor {
            database_id: 0,
            partition_map_id: 0,
            range_id,
            range_generation: 1,
            revision: self.ck_revision,
            timestamp: self.ck_timestamp,
            format_version: db_ops::FEED_EVENT_FORMAT_VERSION,
        };
        let n = cur.encode(&mut out[9..])?;
        Some(9 + n)
    }

    // ── Publishing ───────────────────────────────────────────────────

    /// Encode one event into a publish request and ship it, retaining the
    /// record in the unacked ring together with the safe resume
    /// position its contiguous acceptance promotes (see [`Unacked`]).
    /// `Some(false)` = ring full, so the caller comes back to it; `None` =
    /// the event cannot be carried at all (its key is past [`KEY_MAX`]).
    ///
    /// An entry the sink cannot take now — its link is down, its channel
    /// is full, or an earlier entry is still owed — joins the window owed
    /// and goes out in ring order with the re-issue: nothing overtakes.
    fn publish_event(
        &mut self,
        io: &mut impl FeedIo,
        ev: &CdcEvent<'_>,
        broadcast: bool,
        ck_rev: u64,
        ck_scan: u64,
        ck_state: u8,
    ) -> Option<bool> {
        if self.ring_full() {
            return Some(false);
        }
        let hold = !self.link_up || self.recovering() || self.reissue_owed();
        let corr = self.corr_next;
        let mut mkey = [0u8; 4 + KEY_MAX];
        let mklen = sink_msg_key(self.table_id, ev.key, &mut mkey)?;
        let mut payload = [0u8; cdc_wire::CDC_ENVELOPE_MAX];
        let plen = ev.encode(&mut payload)?;
        let head = RequestHead {
            id: ExchangeId::from_u64(corr),
            flags: if broadcast { flag::BROADCAST } else { 0 },
            op: op::PUBLISH,
            verb: 0,
            target: &mkey[..mklen],
            meta: &[],
            peer: &[],
            resp_credit: 0,
            body: &payload[..plen],
        };
        let slot = (self.ring_head as usize) % UNACKED_CAP;
        let record_len = {
            let entry = &mut self.ring[slot];
            // The body is one CDC envelope, at most `CDC_ENVELOPE_MAX`: the
            // `inline_body` fact cdc_pump's `request_out` declares, so the
            // composer refuses a sink taking fewer inline.
            let n =
                write_request_head::<Plain>(&head, cdc_wire::CDC_ENVELOPE_MAX, &mut entry.record)?;
            entry.corr = corr;
            entry.ck_rev = ck_rev;
            entry.ck_scan = ck_scan;
            entry.ck_state = ck_state;
            entry.commit_ts = ev.commit_ts;
            entry.len = n as u16;
            entry.acked = false;
            entry.refused = false;
            entry.open = false;
            entry.owed = false;
            n
        };
        let sent = !hold && io.ship(&mut self.ring[slot].record[..record_len]);
        self.ring[slot].open = sent;
        self.ring[slot].owed = !sent;
        self.corr_next = self.corr_next.wrapping_add(1).max(1);
        self.ring_head = self.ring_head.wrapping_add(1);
        self.m_published = self.m_published.wrapping_add(1);
        Some(true)
    }

    /// Whether any exchange is issued and not yet answered.
    fn any_open(&self) -> bool {
        let mut i = self.ring_tail;
        while i != self.ring_head {
            if self.ring[(i as usize) % UNACKED_CAP].open {
                return true;
            }
            i = i.wrapping_add(1);
        }
        false
    }

    /// Whether any ring entry must be issued again.
    pub fn reissue_owed(&self) -> bool {
        let mut i = self.ring_tail;
        while i != self.ring_head {
            if self.ring[(i as usize) % UNACKED_CAP].owed {
                return true;
            }
            i = i.wrapping_add(1);
        }
        false
    }

    /// The sink's last answer was a failure.
    fn recovering(&self) -> bool {
        self.backoff_ms != RETRY_MIN_MS
    }

    /// Issue the owed entries again, in ring order. After a failure the
    /// oldest goes alone, and the rest once it is accepted: sent together,
    /// a later one could be accepted while the first failed again.
    fn reissue(&mut self, io: &mut impl FeedIo) {
        let alone = self.recovering();
        if alone && self.any_open() {
            return;
        }
        let mut i = self.ring_tail;
        while i != self.ring_head {
            let slot = (i as usize) % UNACKED_CAP;
            if self.ring[slot].owed {
                let len = self.ring[slot].len as usize;
                if !io.ship(&mut self.ring[slot].record[..len]) {
                    // Backpressure mid-re-issue: the rest go out on
                    // later steps.
                    break;
                }
                self.ring[slot].owed = false;
                self.ring[slot].open = true;
                self.m_replays = self.m_replays.wrapping_add(1);
                if alone {
                    break;
                }
            }
            i = i.wrapping_add(1);
        }
    }

    /// The ring entry an exchange id names, when it is still unsettled.
    fn entry_for(&self, id: &ExchangeId) -> Option<usize> {
        let corr = id.as_u64();
        if ExchangeId::from_u64(corr) != *id {
            return None;
        }
        let mut i = self.ring_tail;
        while i != self.ring_head {
            let slot = (i as usize) % UNACKED_CAP;
            let e = &self.ring[slot];
            if e.corr == corr && !e.acked && !e.refused {
                return Some(slot);
            }
            i = i.wrapping_add(1);
        }
        None
    }

    /// An open exchange was not accepted and may be repeated: re-issue it
    /// after the backoff.
    fn retry_later(&mut self, slot: usize, now_ms: u64) {
        if !self.ring[slot].open {
            return;
        }
        self.ring[slot].open = false;
        self.ring[slot].owed = true;
        self.m_refusals = self.m_refusals.wrapping_add(1);
        self.retry_at_ms = now_ms.wrapping_add(self.backoff_ms);
        self.backoff_ms = (self.backoff_ms * 2).min(RETRY_MAX_MS);
    }

    /// Fold one record from the sink's `response_out`: LINK drives the
    /// re-issue contract, answers advance the contiguous accepted prefix
    /// and the checkpoint candidate.
    pub fn on_response(&mut self, io: &mut impl FeedIo, now_ms: u64, record: &[u8]) {
        match parse_response::<Plain>(record) {
            Ok(Record::Link { state: link::DOWN }) => {
                self.link_up = false;
                let mut i = self.ring_tail;
                while i != self.ring_head {
                    let slot = (i as usize) % UNACKED_CAP;
                    let e = &mut self.ring[slot];
                    if !e.acked && !e.refused {
                        e.open = false;
                        e.owed = true;
                    }
                    i = i.wrapping_add(1);
                }
            }
            Ok(Record::Link { state: link::UP }) => {
                if !self.link_up {
                    io.log(b"lkup", u64::from(self.state));
                }
                self.link_up = true;
                self.retry_at_ms = 0;
                self.reissue(io);
            }
            Ok(Record::Head(h)) => {
                if h.flags & flag::MORE != 0 {
                    // A body follows that the pump never reads (it grants no
                    // response credit): end the exchange here. Best effort —
                    // the outcome below is the answer either way.
                    let mut ab = [0u8; HDR + 1];
                    if let Some(n) = write_abort(&h.id, abort::UNDELIVERABLE, &mut ab) {
                        let _ = io.ship(&mut ab[..n]);
                    }
                }
                let Some(slot) = self.entry_for(&h.id) else {
                    return;
                };
                if h.outcome == outcome::OK {
                    let e = &mut self.ring[slot];
                    e.acked = true;
                    e.open = false;
                    e.owed = false;
                    self.m_acked = self.m_acked.wrapping_add(1);
                    self.acked_since_ck = self.acked_since_ck.wrapping_add(1);
                    self.backoff_ms = RETRY_MIN_MS;
                } else if matches!(
                    h.outcome,
                    outcome::BUSY | outcome::UNAVAILABLE | outcome::TIMEOUT | outcome::FAILED
                ) {
                    self.retry_later(slot, now_ms);
                } else if self.ring[slot].open {
                    self.ring[slot].refused = true;
                    self.ring[slot].open = false;
                    self.m_refusals = self.m_refusals.wrapping_add(1);
                }
            }
            Ok(Record::Abort { id, .. }) => {
                // The provider could not finish it: retryable.
                if let Some(slot) = self.entry_for(&id) {
                    self.retry_later(slot, now_ms);
                }
            }
            _ => return,
        }
        self.fold_prefix();
    }

    /// Advance the contiguous accepted prefix — monotonic max, never a raw
    /// assignment: control events ride the ring with ck_rev 0, and a
    /// cursor that regressed on their acceptance would block every later
    /// checkpoint behind a position already durable. The BACKFILL ->
    /// STREAMING flip and the accepted scan ordinal promote here too —
    /// durable claims follow ACCEPTANCE, never publishes.
    fn fold_prefix(&mut self) {
        while self.ring_tail != self.ring_head {
            let slot = (self.ring_tail as usize) % UNACKED_CAP;
            if !self.ring[slot].acked {
                break;
            }
            self.ck_revision = self.ck_revision.max(self.ring[slot].ck_rev);
            self.ck_timestamp = self.ck_timestamp.max(self.ring[slot].commit_ts);
            if self.ck_state == ST_BACKFILL {
                if self.ring[slot].ck_state == ST_STREAMING && self.ring[slot].ck_rev > 0 {
                    // The completion marker folded: every row before it
                    // is accepted, the scan is durably done.
                    self.ck_state = ST_STREAMING;
                    self.ck_scan_cursor = 0;
                } else if self.ring[slot].ck_state == ST_BACKFILL {
                    self.ck_scan_cursor = self.ck_scan_cursor.max(self.ring[slot].ck_scan);
                }
            }
            self.ring_tail = self.ring_tail.wrapping_add(1);
        }
    }

    /// Build the span bounds `[prefix, prefix-successor)` into `out`,
    /// returning `(start_len, end_len)` with start at `out[0..]` and
    /// end at `out[KEY_MAX..]`.
    fn span_bounds(&self, out: &mut [u8; KEY_MAX * 2]) -> Option<(usize, usize)> {
        let n = self.prefix_len as usize;
        out[..n].copy_from_slice(&self.prefix[..n]);
        // Successor: increment the last non-0xFF byte, truncating after
        // it. All-0xFF has no successor (unbounded above is not a legal
        // feed range).
        let mut e = [0u8; KEY_MAX];
        e[..n].copy_from_slice(&self.prefix[..n]);
        let mut i = n;
        loop {
            if i == 0 {
                return None;
            }
            i -= 1;
            if e[i] != 0xFF {
                e[i] += 1;
                break;
            }
        }
        let elen = i + 1;
        out[KEY_MAX..KEY_MAX + elen].copy_from_slice(&e[..elen]);
        Some((n, elen))
    }

    fn issue_ptr_read(&mut self, now_ms: u64) {
        // The pointer is read with SNAPSHOT_VERSIONS over exactly its
        // own key (span `[k, k||0x00)`), NOT a plain GET: the CAS
        // witness is the record's `mod_revision`, which only a versions
        // scan reports per row. A head-revision witness wedges the
        // first checkpoint after any restart (the pointer is never the
        // newest write then).
        let mut k = [0u8; KEY_MAX];
        let klen = self.ptr_key(&mut k);
        let elen = klen + 1; // k || 0x00 — the immediate successor
        let body_len = 8 + 2 + klen + 2 + elen + 8 + 2;
        let body = self.call.body_mut();
        let mut p = 0;
        body[p..p + 8].copy_from_slice(&0u64.to_le_bytes()); // latest
        p += 8;
        body[p..p + 2].copy_from_slice(&(klen as u16).to_le_bytes());
        p += 2;
        body[p..p + klen].copy_from_slice(&k[..klen]);
        p += klen;
        body[p..p + 2].copy_from_slice(&(elen as u16).to_le_bytes());
        p += 2;
        body[p..p + klen].copy_from_slice(&k[..klen]);
        body[p + klen] = 0x00;
        p += elen;
        body[p..p + 8].copy_from_slice(&0u64.to_le_bytes());
        p += 8;
        body[p..p + 2].copy_from_slice(&1u16.to_le_bytes());
        self.start(now_ms, KV_OP_SNAPSHOT_VERSIONS, body_len, P_PTR_READ);
    }

    fn issue_gen_read(&mut self, now_ms: u64) {
        let mut k = [0u8; KEY_MAX];
        let klen = self.gen_key(self.ptr_generation, &mut k);
        let body_len = 2 + klen;
        let body = self.call.body_mut();
        body[..2].copy_from_slice(&(klen as u16).to_le_bytes());
        body[2..2 + klen].copy_from_slice(&k[..klen]);
        self.start(now_ms, KV_OP_GET, body_len, P_GEN_READ);
    }

    fn issue_gen_write(&mut self, now_ms: u64) {
        let mut k = [0u8; KEY_MAX];
        let klen = self.gen_key(self.ptr_generation.wrapping_add(1), &mut k);
        let mut rec = [0u8; GEN_RECORD_LEN];
        let Some(rlen) = self.encode_gen_record(&mut rec) else {
            return;
        };
        // PUT body: [klen][key][vlen:u32][value][flags:u8][ttl:u64].
        let body_len = 2 + klen + 4 + rlen + 1 + 8;
        let body = self.call.body_mut();
        let mut p = 0;
        body[p..p + 2].copy_from_slice(&(klen as u16).to_le_bytes());
        p += 2;
        body[p..p + klen].copy_from_slice(&k[..klen]);
        p += klen;
        body[p..p + 4].copy_from_slice(&(rlen as u32).to_le_bytes());
        p += 4;
        body[p..p + rlen].copy_from_slice(&rec[..rlen]);
        p += rlen;
        body[p] = 0;
        p += 1;
        body[p..p + 8].copy_from_slice(&0u64.to_le_bytes());
        self.start(now_ms, KV_OP_PUT, body_len, P_GEN_WRITE);
    }

    fn issue_ptr_cas(&mut self, now_ms: u64) {
        let mut k = [0u8; KEY_MAX];
        let klen = self.ptr_key(&mut k);
        // Pointer value: [generation:u64][owner_epoch:u32].
        let mut v = [0u8; 12];
        v[0..8].copy_from_slice(&self.ptr_generation.wrapping_add(1).to_le_bytes());
        v[8..12].copy_from_slice(&self.owner_epoch.to_le_bytes());
        // CAS body: [klen][key][witness:u64][vlen:u32][value].
        let body_len = 2 + klen + 8 + 4 + v.len();
        let witness = self.ptr_witness;
        let body = self.call.body_mut();
        let mut p = 0;
        body[p..p + 2].copy_from_slice(&(klen as u16).to_le_bytes());
        p += 2;
        body[p..p + klen].copy_from_slice(&k[..klen]);
        p += klen;
        body[p..p + 8].copy_from_slice(&witness.to_le_bytes());
        p += 8;
        body[p..p + 4].copy_from_slice(&(v.len() as u32).to_le_bytes());
        p += 4;
        body[p..p + 12].copy_from_slice(&v);
        self.start(now_ms, KV_OP_CAS, body_len, P_PTR_CAS);
    }

    fn issue_gen_drop(&mut self, now_ms: u64) {
        let mut k = [0u8; KEY_MAX];
        let klen = self.gen_key(self.drop_generation, &mut k);
        // DELETE body: [count:u16][klen][key].
        let body = self.call.body_mut();
        body[..2].copy_from_slice(&1u16.to_le_bytes());
        body[2..4].copy_from_slice(&(klen as u16).to_le_bytes());
        body[4..4 + klen].copy_from_slice(&k[..klen]);
        self.start(now_ms, KV_OP_DELETE, 4 + klen, P_GEN_DROP);
    }

    fn issue_feed_page(&mut self, now_ms: u64) {
        let mut bounds = [0u8; KEY_MAX * 2];
        let Some((slen, elen)) = self.span_bounds(&mut bounds) else {
            self.state = ST_HALTED;
            return;
        };
        // SCAN_VERSIONS body:
        // [slen][start][elen][end][from][to][cursor][limit], and [flags] when settling.
        //
        // `from` is the window's FROZEN lower bound, never the
        // in-flight cursor: the provider walks the window in key order
        // and its page cursor is an ordinal within `(from, to]`, so a
        // moved bound would shift every ordinal and skip events.
        let body_len = 2 + slen + 2 + elen + 8 + 8 + 8 + 2 + usize::from(self.settling);
        let (window_from, window_hi) = (self.window_from, self.window_hi);
        let (window_cursor, page_limit) = (self.window_cursor, self.page_limit);
        let body = self.call.body_mut();
        let mut p = 0;
        body[p..p + 2].copy_from_slice(&(slen as u16).to_le_bytes());
        p += 2;
        body[p..p + slen].copy_from_slice(&bounds[..slen]);
        p += slen;
        body[p..p + 2].copy_from_slice(&(elen as u16).to_le_bytes());
        p += 2;
        body[p..p + elen].copy_from_slice(&bounds[KEY_MAX..KEY_MAX + elen]);
        p += elen;
        body[p..p + 8].copy_from_slice(&window_from.to_le_bytes());
        p += 8;
        body[p..p + 8].copy_from_slice(&window_hi.to_le_bytes());
        p += 8;
        body[p..p + 8].copy_from_slice(&window_cursor.to_le_bytes());
        p += 8;
        body[p..p + 2].copy_from_slice(&page_limit.to_le_bytes());
        p += 2;
        if self.settling {
            body[p] = types::VERSIONS_FLAG_SETTLE;
        }
        self.start(now_ms, KV_OP_SCAN_VERSIONS, body_len, P_FEED_PAGE);
    }

    /// Open a fresh window: freeze the lower bound at `cur_revision`,
    /// `to = 0` ("up to now"); the response's head revision pins
    /// `window_hi` so later pages of the same window use stable
    /// ordinals against the same fixed `(from, to]`.
    fn issue_open_window(&mut self, now_ms: u64) {
        self.window_from = self.cur_revision;
        self.window_hi = 0;
        self.window_cursor = 0;
        self.settling =
            self.settle_ms != 0 && now_ms.wrapping_sub(self.settle_ms) >= SETTLE_AFTER_MS;
        if self.settling || self.settle_ms == 0 {
            self.settle_ms = now_ms;
        }
        self.issue_feed_page(now_ms);
    }

    fn issue_backfill_page(&mut self, now_ms: u64) {
        let mut bounds = [0u8; KEY_MAX * 2];
        let Some((slen, elen)) = self.span_bounds(&mut bounds) else {
            self.state = ST_HALTED;
            return;
        };
        // SNAPSHOT_VERSIONS body:
        // [at_rev][slen][start][elen][end][cursor][limit].
        let body_len = 8 + 2 + slen + 2 + elen + 8 + 2;
        let (backfill_at, backfill_cursor) = (self.backfill_at, self.backfill_cursor);
        let page_limit = self.page_limit;
        let body = self.call.body_mut();
        let mut p = 0;
        body[p..p + 8].copy_from_slice(&backfill_at.to_le_bytes());
        p += 8;
        body[p..p + 2].copy_from_slice(&(slen as u16).to_le_bytes());
        p += 2;
        body[p..p + slen].copy_from_slice(&bounds[..slen]);
        p += slen;
        body[p..p + 2].copy_from_slice(&(elen as u16).to_le_bytes());
        p += 2;
        body[p..p + elen].copy_from_slice(&bounds[KEY_MAX..KEY_MAX + elen]);
        p += elen;
        body[p..p + 8].copy_from_slice(&backfill_cursor.to_le_bytes());
        p += 8;
        body[p..p + 2].copy_from_slice(&page_limit.to_le_bytes());
        self.start(now_ms, KV_OP_SNAPSHOT_VERSIONS, body_len, P_BACKFILL_PAGE);
    }

    // ── KV response handling ─────────────────────────────────────────

    /// Walk a KV_RESULT_VERSIONS body, publishing events. Returns
    /// `(next_cursor, all_published)`; `all_published = false` means a full
    /// ring stopped the walk mid-page (the page must be re-read from the
    /// same window ordinal). `None` for a page that does not parse, or an
    /// event that cannot be carried.
    fn publish_versions_page(
        &mut self,
        io: &mut impl FeedIo,
        body: &[u8],
        backfill: bool,
    ) -> Option<(u64, bool)> {
        if body.len() < 10 {
            return None;
        }
        let next_cursor = u64::from_le_bytes(body[0..8].try_into().ok()?);
        let count = u16::from_le_bytes([body[8], body[9]]) as usize;
        let mut p = 10usize;
        for _ in 0..count {
            if body.len() < p + 23 {
                return None;
            }
            let revision = u64::from_le_bytes(body[p..p + 8].try_into().ok()?);
            let commit_ts = u64::from_le_bytes(body[p + 8..p + 16].try_into().ok()?);
            let kind = body[p + 16];
            let klen = u16::from_le_bytes([body[p + 17], body[p + 18]]) as usize;
            p += 19;
            let key = body.get(p..p + klen)?;
            p += klen;
            let vlen = u32::from_le_bytes(body.get(p..p + 4)?.try_into().ok()?) as usize;
            p += 4;
            let value = body.get(p..p + vlen)?;
            p += vlen;
            let ev = CdcEvent {
                kind: if kind == VERSION_KIND_DELETE {
                    CDC_KIND_DELETE
                } else {
                    CDC_KIND_PUT
                },
                flags: if backfill { CDC_FLAG_BACKFILL } else { 0 },
                feed_id: self.feed_id as u64,
                table_id: self.table_id,
                key,
                commit_ts,
                range_id: 1,
                range_generation: 1,
                revision,
                value,
            };
            let (ck_rev, ck_scan, ck_state) = if backfill {
                (
                    self.backfill_at,
                    self.backfill_cursor.wrapping_add(1),
                    ST_BACKFILL,
                )
            } else {
                // Mid-window, the only safe resume point is the frozen
                // lower bound; the close patches the window's last
                // entry up to `window_hi`.
                (self.window_from, 0, ST_STREAMING)
            };
            let Some(published) = self.publish_event(io, &ev, false, ck_rev, ck_scan, ck_state)
            else {
                io.log(b"size", key.len() as u64);
                return None;
            };
            if !published {
                // The ring is full. Events already published
                // from this page advanced only the window ORDINAL; the
                // window bounds are frozen, so the page re-reads from
                // this ordinal and re-published events are the
                // at-least-once duplicates.
                return Some((next_cursor, false));
            }
            // A page is walked in key order, so its last event is not its
            // newest.
            self.cur_timestamp = self.cur_timestamp.max(commit_ts);
            if backfill {
                self.m_backfill_rows = self.m_backfill_rows.wrapping_add(1);
                self.backfill_cursor = self.backfill_cursor.wrapping_add(1);
                // ck_scan_cursor deliberately NOT advanced here: the
                // durable scan ordinal follows the fold (acks), not
                // the publish walk.
            } else {
                // The window's bounds stay FROZEN while it is open —
                // only the ordinal moves. `cur_revision` advances at
                // window close (it is the next window's lower bound).
                self.window_cursor = self.window_cursor.wrapping_add(1);
            }
        }
        Some((next_cursor, true))
    }

    /// Latch a fresh backfill at `revision` (a response head). Used by
    /// the fresh-feed path and by the compaction-lapse relatch; both
    /// checkpoint the state flip on the normal cadence, so a crash
    /// before it lands converges by re-running the same relatch.
    fn latch_backfill(&mut self, revision: u64) {
        self.state = ST_BACKFILL;
        self.ck_state = ST_BACKFILL;
        self.backfill_at = revision;
        self.backfill_cursor = 0;
        self.ck_scan_cursor = 0;
        self.cur_revision = revision;
        // Monotonic max: the head revision is ≥ anything acked so far,
        // but never regress a candidate the fold already advanced.
        self.ck_revision = self.ck_revision.max(revision);
        self.window_from = 0;
        self.window_hi = 0;
        self.window_cursor = 0;
        self.caught_up = false;
        // Entries still in flight belong to the SUPERSEDED stream: on
        // fold they may advance the revision (≤ the latch head, so the
        // max is a no-op) but must not flip the durable state out of
        // BACKFILL or resurrect a scan ordinal.
        let mut i = self.ring_tail;
        while i != self.ring_head {
            let slot = (i as usize) % UNACKED_CAP;
            self.ring[slot].ck_state = ST_BACKFILL;
            self.ring[slot].ck_scan = 0;
            i = i.wrapping_add(1);
        }
    }

    /// Take one `MSG_KV_RESPONSE` payload.
    pub fn on_kv_response(&mut self, io: &mut impl FeedIo, now_ms: u64, payload: &[u8]) {
        let Some(answer) = self.call.answer(payload, now_ms) else {
            return;
        };
        let (result, revision, body) = (answer.result, answer.revision, answer.body);
        let commit_frontier = answer.fence.map_or(0, |f| f.commit_frontier);
        // Fence tail: the commit frontier rides every response. Raw
        // frontier only — the emit-safe latch happens at window close.
        if commit_frontier > self.frontier {
            self.frontier = commit_frontier;
        }
        let phase = self.phase;
        self.phase = P_IDLE;
        // A feed that is already running reads its checkpoint only to learn
        // what is durable: its own position stays where it is.
        let resuming = self.state == ST_CREATED;
        match phase {
            P_PTR_READ => match result {
                KV_RESULT_VERSIONS => {
                    // 0 entries = no checkpoint; 1 entry = the pointer
                    // with its own mod_revision (the CAS witness)
                    // leading the versions entry layout.
                    if body.len() < 10 {
                        self.failed(io, now_ms, phase);
                        return;
                    }
                    let count = u16::from_le_bytes([body[8], body[9]]);
                    if count == 0 && !resuming {
                        // The checkpoint is gone under a running feed.
                        // Nothing is durable; write it again from here.
                        self.ptr_witness = 0;
                        self.ck_durable_revision = 0;
                        self.ck_durable_state = ST_CREATED;
                        self.ck_pace.hold(now_ms);
                        return;
                    }
                    if count == 0 {
                        // Fresh feed. Latch the enable frontier off this
                        // response's engine revision (the per-range
                        // "as of").
                        self.ptr_witness = 0;
                        self.ptr_generation = 0;
                        let want_backfill = self.backfill_on_create != 0 || self.force_backfill;
                        self.force_backfill = false;
                        if want_backfill && revision > 0 {
                            self.latch_backfill(revision);
                        } else {
                            self.state = ST_STREAMING;
                            self.ck_state = ST_STREAMING;
                            self.cur_revision = 0;
                            self.ck_revision = self.ck_revision.max(self.cur_revision);
                        }
                        return;
                    }
                    // Entry: [mod_revision:8][commit_ts:8][kind:1]
                    // [klen:2][key…][vlen:4][value…]; the pointer value
                    // is [generation:u64][owner_epoch:u32].
                    if body.len() < 10 + 23 {
                        self.failed(io, now_ms, phase);
                        return;
                    }
                    let witness = u64::from_le_bytes(body[10..18].try_into().unwrap_or([0; 8]));
                    let klen = u16::from_le_bytes([body[27], body[28]]) as usize;
                    let voff = 10 + 19 + klen + 4;
                    if body.len() < voff + 12 {
                        self.state = ST_HALTED;
                        return;
                    }
                    let generation =
                        u64::from_le_bytes(body[voff..voff + 8].try_into().unwrap_or([0; 8]));
                    let epoch =
                        u32::from_le_bytes(body[voff + 8..voff + 12].try_into().unwrap_or([0; 4]));
                    if epoch > self.owner_epoch {
                        // Deposed. Stop, release, do not retry.
                        self.state = ST_HALTED;
                        return;
                    }
                    self.ptr_generation = generation;
                    self.ptr_witness = witness;
                    self.drop_generation = generation.saturating_sub(1);
                    io.log(b"ptrr", generation);
                    if self.force_backfill {
                        // Compaction-lapse relatch: the generation
                        // record names a compacted cursor, so adopting
                        // it would just re-earn the COMPACTED refusal —
                        // the livelock this branch exists to break.
                        // Start a fresh backfill at this response's
                        // head instead; the CAS witness adopted above
                        // keeps the checkpoint chain intact.
                        self.force_backfill = false;
                        self.latch_backfill(revision);
                        io.log(b"lbkf", revision);
                        return;
                    }
                    self.issue_gen_read(now_ms);
                }
                _ => self.failed(io, now_ms, phase),
            },
            P_GEN_READ => match result {
                KV_RESULT_OK => {
                    if body.len() < GEN_RECORD_LEN {
                        self.state = ST_HALTED;
                        return;
                    }
                    let state = body[0];
                    let scan_cursor = u64::from_le_bytes(body[1..9].try_into().unwrap_or([0; 8]));
                    let Some(cur) =
                        db_ops::FeedCursor::decode(&body[9..9 + db_ops::FeedCursor::WIRE_LEN])
                    else {
                        self.state = ST_HALTED;
                        return;
                    };
                    self.read_pace = Pace::NEW;
                    self.missing_generation = 0;
                    self.ck_durable_revision = cur.revision;
                    self.ck_durable_state = state;
                    if !resuming {
                        // A backfill's position is its snapshot, not a
                        // point on the stream: there is no maximum to take.
                        if self.ck_state == ST_STREAMING && state == ST_STREAMING {
                            self.ck_revision = self.ck_revision.max(cur.revision);
                            self.ck_timestamp = self.ck_timestamp.max(cur.timestamp);
                            if self.window_hi == 0 {
                                self.cur_revision = self.cur_revision.max(cur.revision);
                            }
                        }
                        self.ck_pace.hold(now_ms);
                        return;
                    }
                    self.cur_revision = cur.revision;
                    self.cur_timestamp = cur.timestamp;
                    self.ck_revision = cur.revision;
                    self.ck_timestamp = cur.timestamp;
                    if state == ST_BACKFILL {
                        self.state = ST_BACKFILL;
                        self.ck_state = ST_BACKFILL;
                        self.backfill_at = cur.revision;
                        self.backfill_cursor = scan_cursor;
                        self.ck_scan_cursor = scan_cursor;
                    } else {
                        self.state = ST_STREAMING;
                        self.ck_state = ST_STREAMING;
                    }
                    io.log(b"resu", cur.revision);
                }
                KV_RESULT_NOT_FOUND => {
                    // The pointer moved on between the two reads and the
                    // generation it named was deleted: read it again. A
                    // pointer that names the same one a second time is a
                    // record that never landed, which the protocol makes
                    // impossible; fail loudly rather than guess a
                    // position.
                    if self.missing_generation == self.ptr_generation {
                        self.state = ST_HALTED;
                    } else {
                        self.missing_generation = self.ptr_generation;
                        self.issue_ptr_read(now_ms);
                    }
                }
                _ => self.failed(io, now_ms, phase),
            },
            P_GEN_WRITE => match result {
                KV_RESULT_OK => {
                    self.issue_ptr_cas(now_ms);
                }
                _ => self.ck_failed(io, now_ms, phase, result),
            },
            P_PTR_CAS => match result {
                KV_RESULT_OK => {
                    self.ck_pace = Pace::NEW;
                    self.drop_generation = self.ptr_generation;
                    self.ptr_generation = self.ptr_generation.wrapping_add(1);
                    self.ptr_witness = revision;
                    self.ck_durable_revision = self.ck_revision;
                    self.ck_durable_state = self.ck_state;
                    self.acked_since_ck = 0;
                    self.m_checkpoints = self.m_checkpoints.wrapping_add(1);
                    io.log(b"ckpt", self.ck_durable_revision);
                }
                KV_RESULT_CAS_FAILED => {
                    io.log(b"casf", self.ptr_witness);
                    // Re-read, epoch-check, monotonic-max
                    // merge, retry on a later cadence tick.
                    self.issue_ptr_read(now_ms);
                }
                _ => self.ck_failed(io, now_ms, phase, result),
            },
            P_GEN_DROP => match result {
                // How many keys went: none, when an earlier try was applied.
                KV_RESULT_INTEGER => self.drop_generation = 0,
                _ => self.ck_failed(io, now_ms, phase, result),
            },
            P_FEED_PAGE => match result {
                KV_RESULT_VERSIONS => {
                    // Pin the window's upper bound on its FIRST page:
                    // the provider normalized `to = 0` to the engine
                    // revision this head reports, and later pages of
                    // the window must use the same bound or their
                    // resume ordinals shift as new writes land.
                    if self.window_hi == 0 {
                        self.window_hi = revision;
                        self.window_closed = commit_frontier;
                        self.settling = false;
                    }
                    let Some((next_cursor, complete)) = self.publish_versions_page(io, body, false)
                    else {
                        self.failed(io, now_ms, phase);
                        return;
                    };
                    self.read_pace = Pace::NEW;
                    if !complete {
                        // Backpressure: keep the window open; the page
                        // re-reads from the same ordinal later.
                        return;
                    }
                    if next_cursor == 0 {
                        // Window (window_from, window_hi] fully
                        // published. The LAST published entry is the
                        // one whose contiguous ack makes the whole
                        // window durable — promote its safe resume
                        // position to the window's upper bound. With
                        // the ring already drained, every published
                        // event is acked and the bound is safe RIGHT
                        // NOW — without this, a window whose acks beat
                        // its close would leave the durable cursor
                        // parked one window behind forever.
                        if self.ring_head != self.ring_tail {
                            let last = (self.ring_head.wrapping_sub(1) as usize) % UNACKED_CAP;
                            self.ring[last].ck_rev = self.ring[last].ck_rev.max(self.window_hi);
                        } else {
                            self.ck_revision = self.ck_revision.max(self.window_hi);
                        }
                        self.cur_revision = self.cur_revision.max(self.window_hi);
                        self.window_from = 0;
                        self.window_hi = 0;
                        self.window_cursor = 0;
                        self.caught_up = revision <= self.cur_revision;
                        if self.window_closed > self.safe_frontier {
                            self.safe_frontier = self.window_closed;
                            self.settle_ms = now_ms;
                        }
                    } else {
                        self.window_cursor = next_cursor;
                    }
                }
                // What holds the frontier back is being settled, or the
                // store cannot say now: the window is opened without asking.
                r if self.settling && not_now(r) => self.settling = false,
                KV_RESULT_COMPACTED => {
                    // The retention budget lapsed and GC reclaimed the
                    // window. COMPACTED — not a GC-side signal — drives
                    // the transition, so a pump that got past the
                    // danger zone first was never needlessly killed.
                    self.m_compacted = self.m_compacted.wrapping_add(1);
                    self.window_from = 0;
                    self.window_hi = 0;
                    self.window_cursor = 0;
                    if self.on_lapse_backfill != 0 {
                        self.state = ST_NEEDS_BACKFILL;
                    } else {
                        self.state = ST_HALTED;
                    }
                }
                _ => self.failed(io, now_ms, phase),
            },
            P_BACKFILL_PAGE => match result {
                KV_RESULT_VERSIONS => {
                    let Some((next_cursor, complete)) = self.publish_versions_page(io, body, true)
                    else {
                        self.failed(io, now_ms, phase);
                        return;
                    };
                    self.read_pace = Pace::NEW;
                    if !complete {
                        return;
                    }
                    if next_cursor == 0 {
                        // Scan complete at the frontier. Emit the
                        // marker (retried from the step loop if the
                        // ring is full right now) and stream from F.
                        // The DURABLE state (`ck_state`) stays
                        // BACKFILL until the marker's ack folds — a
                        // checkpoint written before that must resume
                        // the scan, because unacked rows are not
                        // delivered rows.
                        self.backfill_marker_owed = true;
                        self.state = ST_STREAMING;
                        self.cur_revision = self.backfill_at;
                    } else {
                        self.backfill_cursor = next_cursor;
                    }
                }
                KV_RESULT_COMPACTED => {
                    // Budget interaction: a backfill that cannot read
                    // its own snapshot is an operator problem — HALTED,
                    // never a re-latch livelock.
                    self.m_compacted = self.m_compacted.wrapping_add(1);
                    self.state = ST_HALTED;
                }
                _ => self.failed(io, now_ms, phase),
            },
            _ => {}
        }
    }

    /// A read failed for a reason that waiting does not settle by itself.
    fn failed(&mut self, io: &mut impl FeedIo, now_ms: u64, phase: u8) {
        self.read_pace.hold(now_ms);
        self.read_pace.failures = self.read_pace.failures.saturating_add(1);
        self.note_failure(io, phase, self.read_pace.failures);
    }

    /// A checkpoint write was refused. The feed reads on meanwhile.
    fn ck_failed(&mut self, io: &mut impl FeedIo, now_ms: u64, phase: u8, result: u8) {
        self.ck_pace.hold(now_ms);
        if !not_now(result) {
            self.ck_pace.failures = self.ck_pace.failures.saturating_add(1);
            self.note_failure(io, phase, self.ck_pace.failures);
        }
    }

    /// Log a failure with its phase, packed as phase*1000 + count: a
    /// wedging pump must be diagnosable from the boot log alone. Past the
    /// budget the store cannot serve this feed: a terminal condition,
    /// distinct from STALLED (the sink is fine).
    fn note_failure(&mut self, io: &mut impl FeedIo, phase: u8, failures: u32) {
        if failures >= WEDGE_BUDGET {
            self.state = ST_WEDGED;
        }
        io.log(
            b"wdge",
            u64::from(phase) * 1000 + u64::from(failures % 1000),
        );
    }

    // ── Retention claim ──────────────────────────────────────────────

    fn publish_claim(&mut self, io: &mut impl FeedIo, now_ms: u64) {
        self.claim_seq = self.claim_seq.wrapping_add(1);
        let claim = RetentionClaim {
            kpg_id: 0,
            source: CLAIM_SOURCE_WATCH,
            claim_id: self.feed_id as u64,
            floor_revision: self.ck_durable_revision,
            // The budget is the claim's freshness. A pump that stops
            // re-publishing leaves its claim stale; GC keeps honouring
            // the floor it last named (`ClaimTable::candidate_floor`: a
            // stale claim never raises the floor), so a stopped pump
            // holds history until it resumes or its claim is replaced.
            expiry_unix_ms: now_ms.wrapping_add(self.retention_budget_ms as u64),
            seq: self.claim_seq,
        };
        let mut buf = [0u8; 3 + GC_CLAIM_WIRE_LEN];
        buf[0] = MSG_RETENTION_CLAIM;
        buf[1] = GC_CLAIM_WIRE_LEN as u8;
        buf[2] = 0;
        if claim.encode(&mut buf[3..]).is_some() {
            let _ = io.send_claim(&mut buf);
        }
    }

    // ── step ─────────────────────────────────────────────────────────

    /// When [`Self::step`] next has work, on the `dev_millis` clock: at or
    /// before `now_ms` when it can act in the next pass, else the earliest
    /// deadline it waits for (a request's write or retry, a re-issue's
    /// backoff, a read or checkpoint pace, the caught-up poll, the stall
    /// grace, the resolved and claim cadences). `written` is false when the
    /// shell's last write was refused: work that waits on that channel's
    /// room is woken by its drain, not the clock. `None` once the feed has
    /// stopped.
    pub fn next_due_ms(&self, now_ms: u64, written: bool) -> Option<u64> {
        if self.config_bad || self.state == ST_HALTED || self.state == ST_WEDGED {
            return None;
        }
        let mut at = self
            .last_claim_ms
            .saturating_add(u64::from(self.claim_interval_ms));
        if let Some(t) = self.call.due_ms(written) {
            at = at.min(t);
        }
        if written && self.link_up && self.reissue_owed() {
            at = at.min(self.retry_at_ms);
        }
        if self.phase == P_IDLE {
            match self.state {
                ST_CREATED => at = at.min(self.read_pace.at_ms),
                ST_NEEDS_BACKFILL => at = at.min(now_ms),
                ST_BACKFILL | ST_STREAMING | ST_STALLED => {
                    let ck_owed = self.ck_revision > self.ck_durable_revision
                        || self.ck_state != self.ck_durable_state;
                    if self.drop_generation != 0 {
                        at = at.min(self.ck_pace.at_ms);
                    } else if ck_owed {
                        let by = if self.acked_since_ck >= self.checkpoint_interval_events {
                            now_ms
                        } else {
                            self.last_ck_ms
                                .saturating_add(u64::from(self.checkpoint_interval_ms))
                        };
                        at = at.min(by.max(self.ck_pace.at_ms));
                    }
                    if self.link_up && !self.ring_full() && !self.reissue_owed() {
                        if self.backfill_marker_owed {
                            if written {
                                at = at.min(now_ms);
                            }
                        } else if !self.read_pace.ready(now_ms) {
                            at = at.min(self.read_pace.at_ms);
                        } else if self.state == ST_BACKFILL
                            || self.window_hi != 0
                            || !self.caught_up
                        {
                            at = at.min(now_ms);
                        } else {
                            at = at.min(self.last_poll_ms.saturating_add(CAUGHT_UP_POLL_MS + 1));
                        }
                    } else if self.blocked_since_ms != 0
                        && (self.state == ST_STREAMING || self.state == ST_BACKFILL)
                    {
                        at = at.min(
                            self.blocked_since_ms
                                .saturating_add(u64::from(self.stall_grace_ms)),
                        );
                    }
                }
                _ => {}
            }
        }
        if self.state == ST_STREAMING
            && self.caught_up
            && self.ring_len() == 0
            && self.link_up
            && self.safe_frontier > self.last_resolved_sent
        {
            at = at.min(
                self.last_resolved_ms
                    .saturating_add(u64::from(self.resolved_interval_ms)),
            );
        }
        Some(at)
    }

    /// One scheduler step's worth of progress. The shell calls this
    /// after draining the sink's answers and the KV response into
    /// `on_response` / `on_kv_response`.
    pub fn step(&mut self, io: &mut impl FeedIo, now_ms: u64) {
        if self.config_bad || self.state == ST_HALTED || self.state == ST_WEDGED {
            return;
        }

        // Owed re-issues go out first, once the link is up and any 5xx
        // backoff has passed.
        if self.link_up && now_ms >= self.retry_at_ms && self.reissue_owed() {
            self.reissue(io);
        }

        self.drive_call(io, now_ms);

        // Progress, one action per step, only when no KV request is
        // outstanding.
        if self.phase == P_IDLE {
            match self.state {
                ST_CREATED => {
                    if self.read_pace.ready(now_ms) {
                        self.issue_ptr_read(now_ms);
                    }
                }
                ST_NEEDS_BACKFILL => {
                    // on_lapse: backfill. Re-latch through a fresh
                    // pointer read — it re-adopts the live CAS witness
                    // (kept intact for the next checkpoint) and the
                    // `force_backfill` flag makes the response START a
                    // backfill at that head instead of resuming the
                    // compacted generation cursor.
                    self.force_backfill = true;
                    self.state = ST_CREATED;
                    self.issue_ptr_read(now_ms);
                }
                ST_BACKFILL | ST_STREAMING | ST_STALLED => {
                    // Checkpoint cadence first: it is the only durable
                    // progress and must not be starved by a busy feed. The
                    // generation the last one superseded goes first.
                    let ck_ready = self.ck_pace.ready(now_ms);
                    let ck_due = self.drop_generation == 0
                        && (self.acked_since_ck >= self.checkpoint_interval_events
                            || now_ms.wrapping_sub(self.last_ck_ms)
                                >= self.checkpoint_interval_ms as u64)
                        && (self.ck_revision > self.ck_durable_revision
                            || self.ck_state != self.ck_durable_state);
                    if ck_ready && self.drop_generation != 0 {
                        self.issue_gen_drop(now_ms);
                    } else if ck_ready && ck_due {
                        self.last_ck_ms = now_ms;
                        self.issue_gen_write(now_ms);
                    } else if self.link_up && !self.ring_full() && !self.reissue_owed() {
                        self.blocked_since_ms = 0;
                        if self.state == ST_STALLED {
                            self.state = self.stalled_from;
                        }
                        if self.backfill_marker_owed {
                            let mut sc = [0u8; 8];
                            let mut ev = resolved_event(self.feed_id as u64, 0, &mut sc);
                            ev.kind = cdc_wire::CDC_KIND_BACKFILL_COMPLETE;
                            ev.commit_ts = self.cur_timestamp;
                            ev.value = &[];
                            // The marker's fold IS the durable
                            // BACKFILL -> STREAMING flip.
                            let at = self.cur_revision;
                            if self.publish_event(io, &ev, true, at, 0, ST_STREAMING) == Some(true)
                            {
                                self.backfill_marker_owed = false;
                            }
                        } else if !self.read_pace.ready(now_ms) {
                            // The last read failed; not yet.
                        } else if self.state == ST_BACKFILL {
                            self.issue_backfill_page(now_ms);
                        } else {
                            // Open a window when none is open; else
                            // read the next page of the open one. When
                            // caught up, poll at a coarse cadence
                            // instead of every step.
                            if self.window_hi == 0 {
                                if !self.caught_up
                                    || now_ms.wrapping_sub(self.last_poll_ms) > CAUGHT_UP_POLL_MS
                                {
                                    self.last_poll_ms = now_ms;
                                    self.issue_open_window(now_ms);
                                }
                            } else {
                                self.issue_feed_page(now_ms);
                            }
                        }
                    } else {
                        // Sink blocked (link down, ring full, or a
                        // re-issue owed): STALLED after the grace
                        // period, loudly.
                        if self.blocked_since_ms == 0 {
                            self.blocked_since_ms = now_ms;
                        } else if now_ms.wrapping_sub(self.blocked_since_ms)
                            >= self.stall_grace_ms as u64
                            && (self.state == ST_STREAMING || self.state == ST_BACKFILL)
                        {
                            self.stalled_from = self.state;
                            self.state = ST_STALLED;
                        }
                    }
                }
                _ => {}
            }
        }

        self.drive_call(io, now_ms);

        // Resolved watermark cadence. The frontier emitted is
        // `safe_frontier` — what the store had closed when the last whole
        // window opened — never the live fence frontier, which
        // can cover feed-range writes still unread (any response tail
        // moves it, and a snapshot scan pins its head below it). With
        // the ring empty on top, "resolved(T)" is truthful: nothing at
        // or below T remains unpublished.
        if self.state == ST_STREAMING
            && self.caught_up
            && self.ring_len() == 0
            && self.link_up
            && self.safe_frontier > self.last_resolved_sent
            && now_ms.wrapping_sub(self.last_resolved_ms) >= self.resolved_interval_ms as u64
        {
            let mut scratch8 = [0u8; 8];
            let frontier = self.safe_frontier;
            let ev = resolved_event(self.feed_id as u64, frontier, &mut scratch8);
            if self.publish_event(io, &ev, true, 0, 0, ST_STREAMING) == Some(true) {
                self.last_resolved_sent = frontier;
                self.last_resolved_ms = now_ms;
                self.m_resolved = self.m_resolved.wrapping_add(1);
            }
        }

        // Retention claim cadence.
        if now_ms.wrapping_sub(self.last_claim_ms) >= self.claim_interval_ms as u64 {
            self.last_claim_ms = now_ms;
            self.publish_claim(io, now_ms);
        }
    }
}

/// Generation record payload:
/// `[state:u8][scan_cursor:u64][FeedCursor::WIRE_LEN bytes]`.
pub const GEN_RECORD_LEN: usize = 1 + 8 + db_ops::FeedCursor::WIRE_LEN;
