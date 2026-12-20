//! placement_advisor — the load-policy recommender as a running
//! module.
//!
//! Observes each range's key count by scanning it, asks
//! `placement::recommend` what policy permits saying about that load,
//! and REPORTS the answer. By default it only reports: execution stays
//! bounded by operator policy, and an advisor free to act on its own would
//! turn every policy bug into a topology change. An operator reads the
//! recommendation and declares the operation in a config, the same manual
//! gate the split and merge pumps run behind.
//!
//! Under an explicit opt-in (`auto_execute = 1`), the advisor emits one
//! `MSG_PLACEMENT_SPLIT_CMD` the first time policy recommends a split,
//! carrying an operator-declared split key, to a `range_supervisor`
//! running `op_kind 4`. This automates the TIMING of a split while the
//! operator still enables the automation and chooses WHERE to split — so
//! the operator gate is the opt-in itself, not a wire left absent.
//!
//! ## What it can and cannot measure, stated rather than implied
//!
//! Key count is observable here: it is a scan. How fast the count grows
//! between two surveys stands in for the write rate, and the share of the
//! busiest key is not measured at all: it is given to the recommender as
//! `0`, which the contract reads as unmeasured and never as low, so it
//! cannot satisfy the hot-key clause.
//!
//! What it CAN still recommend is the point. Size and key count are
//! valid inputs on their own, so an oversized range
//! is worth splitting whether or not a load signal exists — a quiet
//! oversized range is still oversized. Gating splits on load as well
//! as size would not have been conservative, it would have been
//! SILENT: the split half would never fire anywhere the write rate is
//! unmeasured.
//!
//! ## The load signal
//!
//! Growth is an ESTIMATE OF UNKNOWN DIRECTION: one write can create several
//! keys (a single `KV_OP_TXN` inserting a row plus its secondary-index
//! entries moves the count by more than one) and an overwrite creates none,
//! so it can exceed the write rate as readily as fall short of it. The first
//! survey has no predecessor, and says unmeasured rather than zero.

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "placement_advisor's module_new and module_step dereference the state, params and \
              syscall-table pointers the runtime hands them; their validity is the module \
              ABI's contract, which also fixes their signatures"
)]
use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/types.rs"]
pub mod types;

#[path = "../../common/wire.rs"]
pub mod wire;

#[path = "../../common/placement.rs"]
pub mod placement;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};

#[path = "../../common/kv_call.rs"]
pub mod kv_call;
use kv_call::{KvCall, Retry, BODY_AT};

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

use placement::{forecast_to_ceiling, recommend, Forecast, LoadPolicy, RangeLoad, Recommendation};

use types::{KV_OP_SCAN, KV_RESULT_SCAN_CURSOR, PROTO_INTERNAL_JOB, REQ_SERIALIZABLE};
use wire::MSG_KV_RESPONSE;

/// The largest answer read: a worker's whole answer body behind its head,
/// with the fence tail.
const ANSWER_BUF: usize = 8320;
/// The one request sent: `[cursor:u64][limit:u16]`.
const CALL_BUF: usize = BODY_AT + 10;
/// Attempts at one page before the survey is given up until the next poll.
const TRIES: Retry = Retry::Times(5);
/// Poll cadence: slow on purpose. A recommender that samples faster
/// than an operator can act adds noise, not signal.
const POLL_MS: u64 = 30_000;
/// Keys counted per scan page.
const PAGE_LIMIT: u16 = 256;

const S_IDLE: u8 = 0;
const S_COUNT: u8 = 1;

fluxor_rt::define_params! {
    AdvisorState;

    // Operator policy. Each is a REFUSAL threshold: raising
    // min_split_keys or cooldown_ms can only make the advisor quieter.
    1, min_split_keys, u32, 1024
        => |s, d, len| { s.min_split_keys = p_u32(d, len, 0, 1024); };
    2, max_merge_keys, u32, 512
        => |s, d, len| { s.max_merge_keys = p_u32(d, len, 0, 512); };
    3, cooldown_ms, u32, 60000
        => |s, d, len| { s.cooldown_ms = p_u32(d, len, 0, 60000); };

    // Opt-in automation. `auto_execute = 1` lets the advisor EMIT a
    // split command (to a wired `range_supervisor` in op_kind 4) the first
    // time policy recommends a split — automating the TIMING. The split
    // KEY is the operator's, declared here as hex; the recommender never
    // invents a split point. Default 0 keeps the advisor advice-only.
    4, auto_execute, u8, 0 => |s, d, len| { s.auto_execute = p_u8(d, len, 0, 0); };
    5, auto_split_key, str, 0 => |s, d, len| {
        let at = s.split_key_hex_len as usize;
        if at != usize::from(u16::MAX) && at + len <= SPLIT_KEY_MAX * 2 {
            unsafe { for i in 0..len { s.split_key_hex[at + i] = *d.add(i); } }
            s.split_key_hex_len = (at + len) as u16;
        } else {
            s.split_key_hex_len = u16::MAX;
        }
    };
}

/// Bound on the operator-declared split key.
const SPLIT_KEY_MAX: usize = 64;

#[repr(C)]
struct AdvisorState {
    syscalls: *const SyscallTable,
    kv_in: i32,
    kv_out: i32,

    min_split_keys: u32,
    max_merge_keys: u32,
    cooldown_ms: u32,

    state: u8,
    last_poll_ms: u64,
    boot_ms: u64,
    call: KvCall<CALL_BUF>,
    cursor: u64,
    counted: u64,
    /// Previous survey's key count and the millisecond it completed,
    /// for the growth-derived load signal. `prev_at_ms == 0` means no
    /// prior survey — and NO SIGNAL, reported as unmeasured rather
    /// than as zero growth.
    prev_counted: u64,
    prev_at_ms: u64,

    // Opt-in auto-execution (default off).
    auto_execute: u8,
    /// True once the split command has been emitted, so a recommendation
    /// that persists across surveys fires the split exactly once.
    auto_fired: bool,
    split_key_hex: [u8; SPLIT_KEY_MAX * 2],
    split_key_hex_len: u16,
    split_key: [u8; SPLIT_KEY_MAX],
    split_key_len: u16,
    exec_out: i32,
    /// `kv_in`'s envelope reading (`common/envelope.rs`).
    kv_inbox: Inbox,

    m_surveys: u64,
    m_recommendations: u64,
    m_keys: u64,
    /// `dev_millis` of the last counters emit.
    counters_ms: u64,
}

impl AdvisorState {
    fn init(&mut self, sys: *const SyscallTable) {
        self.syscalls = sys;
        self.kv_in = -1;
        self.kv_out = -1;
        self.min_split_keys = 1024;
        self.max_merge_keys = 512;
        self.cooldown_ms = 60_000;
        self.state = S_IDLE;
        self.last_poll_ms = 0;
        self.boot_ms = 0;
        self.call = KvCall::new(0);
        self.cursor = 0;
        self.counted = 0;
        self.prev_counted = 0;
        self.prev_at_ms = 0;
        self.auto_execute = 0;
        self.auto_fired = false;
        self.split_key_hex = [0; SPLIT_KEY_MAX * 2];
        self.split_key_hex_len = 0;
        self.split_key = [0; SPLIT_KEY_MAX];
        self.split_key_len = 0;
        self.exec_out = -1;
        self.kv_inbox = Inbox::new();
        self.m_surveys = 0;
        self.m_recommendations = 0;
        self.m_keys = 0;
        self.counters_ms = 0;
    }

    fn policy(&self) -> LoadPolicy {
        LoadPolicy {
            min_split_keys: u64::from(self.min_split_keys),
            max_merge_keys: u64::from(self.max_merge_keys),
            hot_write_rate: LoadPolicy::DEFAULT.hot_write_rate,
            hot_key_percent: LoadPolicy::DEFAULT.hot_key_percent,
            max_concurrent: LoadPolicy::DEFAULT.max_concurrent,
            cooldown_ms: u64::from(self.cooldown_ms),
            // Size is the ONLY signal this graph can attribute to a
            // range today, so splits must be reachable through it.
            split_on_size: true,
        }
    }
}

/// Ask for the next page of the count.
fn send_count(a: &mut AdvisorState, now: u64) -> bool {
    let cursor = a.cursor;
    let body = a.call.body_mut();
    body[..8].copy_from_slice(&cursor.to_le_bytes());
    body[8..10].copy_from_slice(&PAGE_LIMIT.to_le_bytes());
    let sent = a.call.start(
        PROTO_INTERNAL_JOB,
        REQ_SERIALIZABLE,
        KV_OP_SCAN,
        10,
        TRIES,
        now,
    );
    if sent {
        a.state = S_COUNT;
    }
    sent
}

/// Emit one recommendation as an operator-readable line. Reporting IS
/// the product here, so the wording states the answer AND why it is
/// not an action.
/// Right-aligned zero-padded decimal into an exact-width slot. Doing
/// this once beats open-coding index arithmetic per field — the first
/// attempt here wrote its digits over the labels.
fn write_dec(slot: &mut [u8], mut v: u64) {
    let mut i = slot.len();
    while i > 0 {
        i -= 1;
        slot[i] = b'0' + (v % 10) as u8;
        v /= 10;
    }
}

fn report(a: &AdvisorState, r: Recommendation, keys: u64, rate: u32, measured: bool) {
    // Report the OBSERVATION alongside the verdict. A recommender whose
    // inputs are invisible cannot be checked, and an unverifiable
    // recommendation is worth about as much as a green phase log on a
    // pump that moved nothing.
    unsafe {
        if !a.syscalls.is_null() {
            let mut m = *b"[padv] survey keys=0000000 rate=00000/s (derived, estimate)";
            // Digit slots, counted once rather than guessed: the label
            // is 19 bytes, so keys occupy [19,26) and rate [32,37).
            write_dec(&mut m[19..26], keys.min(9_999_999));
            write_dec(&mut m[32..37], u64::from(rate).min(99_999));
            if !measured {
                // First survey: no predecessor, so no rate exists. Say
                // so rather than printing a zero that reads as "idle".
                let tail = b"[padv] survey rate UNMEASURED (first survey has no predecessor)";
                dev_log(&*a.syscalls, 2, tail.as_ptr(), tail.len());
            } else {
                dev_log(&*a.syscalls, 2, m.as_ptr(), m.len());
            }
        }
    }
    report_verdict(a, r)
}

fn report_verdict(a: &AdvisorState, r: Recommendation) {
    let msg: &[u8] = match r {
        Recommendation::None => b"[padv] within policy; no recommendation",
        Recommendation::Split { .. } => {
            b"[padv] RECOMMEND split (operator must declare it; this module cannot act)"
        }
        Recommendation::Merge { .. } => {
            b"[padv] RECOMMEND merge (operator must declare it; this module cannot act)"
        }
        Recommendation::HotKeyNotSplittable { .. } => {
            b"[padv] hot key: splitting will NOT help (12.4) - no recommendation"
        }
        Recommendation::Cooldown { .. } => b"[padv] within cooldown since the last operation",
        Recommendation::OperationInFlight => b"[padv] a lifecycle operation is in flight",
    };
    unsafe {
        if !a.syscalls.is_null() {
            dev_log(&*a.syscalls, 2, msg.as_ptr(), msg.len());
        }
    }
}

fn on_kv_response(a: &mut AdvisorState, result: u8, body: &[u8], now: u64) {
    if a.state != S_COUNT {
        return;
    }
    if result != KV_RESULT_SCAN_CURSOR || body.len() < 10 {
        a.state = S_IDLE;
        return;
    }
    a.cursor = u64::from_le_bytes(body[0..8].try_into().unwrap_or([0; 8]));
    let count = u16::from_le_bytes([body[8], body[9]]);
    a.counted = a.counted.saturating_add(u64::from(count));
    if a.cursor != 0 {
        if !send_count(a, now) {
            a.state = S_IDLE;
        }
        return;
    }

    // The survey is complete. Growth since the previous survey, in keys per second. NOT a
    // bound in either direction — see the module docs: one TXN write
    // can create a row and its index entries, so growth may exceed the
    // write rate. The first survey has no predecessor and therefore NO
    // signal — reported as unmeasured, not as zero growth.
    let measured = a.prev_at_ms != 0;
    let write_rate = if !measured {
        0
    } else {
        let elapsed_ms = a.last_poll_ms.saturating_sub(a.prev_at_ms).max(1);
        let grown = a.counted.saturating_sub(a.prev_counted);
        // Shrinkage (deletes, or a merge moving keys away) is not
        // negative load; it is simply no growth evidence.
        ((grown.saturating_mul(1000)) / elapsed_ms).min(u64::from(u32::MAX)) as u32
    };
    a.prev_counted = a.counted;
    a.prev_at_ms = a.last_poll_ms;

    let load = RangeLoad {
        range_index: 0,
        key_count: a.counted,
        write_rate,
        busiest_key_percent: 0,
        since_last_op_ms: a
            .last_poll_ms
            .saturating_sub(a.boot_ms)
            .max(u64::from(a.cooldown_ms)),
    };
    let policy = a.policy();
    let r = recommend(&load, None, &policy, 0);
    a.m_surveys = a.m_surveys.wrapping_add(1);
    a.m_keys = a.counted;
    if r.is_actionable() {
        a.m_recommendations = a.m_recommendations.wrapping_add(1);
    }
    report(a, r, a.counted, write_rate, measured);

    // Opt-in automation: the FIRST time policy recommends a split,
    // fire the operator's pre-declared split command exactly once. The
    // recommendation itself is unchanged — this only acts on it when the
    // operator has both enabled `auto_execute` and wired `exec_out`.
    if a.auto_execute == 1
        && !a.auto_fired
        && matches!(r, Recommendation::Split { .. })
        && emit_split_command(a)
    {
        a.auto_fired = true;
        unsafe {
            if !a.syscalls.is_null() {
                let m = b"[padv] auto_execute: split command emitted (operator-declared key)";
                dev_log(&*a.syscalls, 2, m.as_ptr(), m.len());
            }
        }
    }

    // Capacity forecast: when does this range reach the
    // size at which a split is warranted? Reported separately from the
    // recommendation because a forecast is not an instruction — it is
    // the lead time an operator schedules against.
    let f = forecast_to_ceiling(a.counted, write_rate, policy.min_split_keys, measured);
    let msg: &[u8] = match f {
        Forecast::Unmeasured => b"[padv] forecast: no growth signal yet",
        Forecast::NotGrowing => b"[padv] forecast: flat; no split projected",
        Forecast::AlreadyExceeded => b"[padv] forecast: already at the split ceiling",
        Forecast::Seconds(_) => b"[padv] forecast: split ceiling reached in (see rate)",
    };
    unsafe {
        if !a.syscalls.is_null() {
            dev_log(&*a.syscalls, 2, msg.as_ptr(), msg.len());
        }
    }
    a.counted = 0;
    a.state = S_IDLE;
}

fluxor_rt::module_facts! { state: AdvisorState }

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
    if state_size < core::mem::size_of::<AdvisorState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let a = unsafe { &mut *state.cast::<AdvisorState>() };
    a.init(sys_ptr);
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(a, params, params_len) };
    }
    a.kv_in = in_chan;
    a.kv_out = out_chan;
    unsafe {
        let sys = &*sys_ptr;
        // Output index 2: the opt-in split-command port to a
        // range_supervisor. Absent unless the composition wires it, so
        // auto-execution stays off unless BOTH `auto_execute = 1` AND this
        // edge exist.
        a.exec_out = dev_channel_port(sys, 1, 2);
    }
    // Decode the operator's split key once, at boot. A malformed or
    // over-long key disables auto-execution rather than emitting a command
    // that would split at the wrong place.
    if a.auto_execute == 1 {
        let hl = a.split_key_hex_len;
        if hl == 0 || hl == u16::MAX {
            a.auto_execute = 0;
        } else {
            let mut key = [0u8; SPLIT_KEY_MAX];
            match hex_decode(&a.split_key_hex[..hl as usize], &mut key) {
                Some(kn) => {
                    a.split_key[..kn].copy_from_slice(&key[..kn]);
                    a.split_key_len = kn as u16;
                }
                None => a.auto_execute = 0,
            }
        }
    }
    0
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

/// Emit a split command to a wired `range_supervisor`. Fired at most once
/// per advisor (`auto_fired`), the first survey policy recommends a split.
fn emit_split_command(a: &mut AdvisorState) -> bool {
    if a.exec_out < 0 || a.split_key_len == 0 {
        return false;
    }
    let kl = a.split_key_len as usize;
    let at = wire::ENVELOPE_HDR;
    let payload = 2 + kl;
    let mut env = [0u8; wire::ENVELOPE_HDR + 2 + SPLIT_KEY_MAX];
    env[at..at + 2].copy_from_slice(&(kl as u16).to_le_bytes());
    env[at + 2..at + 2 + kl].copy_from_slice(&a.split_key[..kl]);
    unsafe {
        let sys = a.syscalls;
        !sys.is_null()
            && write_envelope(
                &*sys,
                a.exec_out,
                wire::MSG_PLACEMENT_SPLIT_CMD,
                payload,
                &mut env,
            )
    }
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let a = unsafe { &mut *state.cast::<AdvisorState>() };
    let sys_ptr = a.syscalls;
    if sys_ptr.is_null() {
        return StepReturn::error(-1);
    }
    let now = unsafe { dev_millis(&*sys_ptr) };
    if a.boot_ms == 0 {
        a.boot_ms = now.max(1);
    }

    let mut read = false;
    let refused;
    unsafe {
        let sys = &*sys_ptr;
        if kv_call::pump(&mut a.call, sys, a.kv_out, now) {
            // Nobody answered: survey again at the next poll.
            a.state = S_IDLE;
        }
        refused = a.call.write_refused(now);
        let mut env = [0u8; ENVELOPE_HDR + ANSWER_BUF];
        if let Some((mt, len)) = read_envelope(&mut a.kv_inbox, sys, a.kv_in, &mut env) {
            read = true;
            if mt == MSG_KV_RESPONSE {
                if let Some(answer) = a.call.answer(&env[..len], now) {
                    on_kv_response(a, answer.result, answer.body, now);
                }
            }
        }
    }

    if a.state == S_IDLE && now.wrapping_sub(a.last_poll_ms) >= POLL_MS {
        a.last_poll_ms = now;
        a.cursor = 0;
        a.counted = 0;
        let _ = send_count(a, now);
    }

    unsafe {
        let sys = &*sys_ptr;
        if telemetry::counters_due(sys, now, &mut a.counters_ms) {
            telemetry::emit_counters(sys, &[a.m_surveys, a.m_recommendations, a.m_keys]);
        }
        // The next step: an answer left unread (one per step), the request's
        // write (a page staged this step is written in the next) or retry,
        // the next survey while idle, and the counters' window while
        // telemetry is collected.
        let mut w = Wake::new(now);
        w.again_if(read);
        if let Some(at) = a.call.due_ms(!refused) {
            w.at(at);
        }
        if a.state == S_IDLE {
            w.after(a.last_poll_ms, POLL_MS);
        }
        if let Some(at) = telemetry::counters_next_ms(sys, a.counters_ms) {
            w.at(at);
        }
        w.arm(sys);
    }
    StepReturn::Continue
}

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
