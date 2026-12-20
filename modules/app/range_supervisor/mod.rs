//! range_supervisor — the one module that changes who serves a key range.
//!
//! - **Split and merge** move a key span between two groups. What is done,
//!   and why no acknowledged write is lost or brought back by it, is in
//!   `modules/common/range_move.rs`; this module gives it a channel to the
//!   stores and one to the routers.
//! - **Relocation** moves a group's replica between two nodes, by Raft
//!   membership changes (`modules/common/relocation_driver.rs`).
//!
//! An operation is declared in the graph (`op_kind` 1 split, 2 merge, 3
//! relocate), or, with `op_kind` 4 (splits) or 3 without a declared move,
//! taken from `cmd_in` while none is under way: from `placement_advisor` or
//! the `rebalancer`, which say when, with the place the operator gave them.
//!
//! The live map belongs to this module. It is committed beside the
//! operation's record in partition 0, and the `range_map` param is only
//! where it starts: after a restart the committed map is published, and a
//! router that runs `await_map` serves nothing until it is. A declared
//! operation the map already shows is done.

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "range_supervisor's module_new and module_step dereference the state, params and \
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

#[path = "../../common/range_lifecycle.rs"]
pub mod range_lifecycle;

#[path = "../../common/kv_call.rs"]
pub mod kv_call;

#[path = "../../common/span_wire.rs"]
pub mod span_wire;

#[path = "../../common/range_move.rs"]
pub mod range_move;

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

/// Clustor's own wire contract: its group state and its admin commands.
#[allow(
    unfulfilled_lint_expectations,
    reason = "mounted for the membership records; `type_complexity`, which it expects, never fires under lattice's clippy.toml"
)]
#[path = "../../../target/fluxor/clustor-common/wire.rs"]
pub mod clustor_wire;

#[path = "../../common/relocation_driver.rs"]
pub mod relocation_driver;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/hex_core.rs"]
pub mod hex_core;

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};

use range_lifecycle::partition_map::{self, encode_range_map_update, MSG_RANGE_MAP_UPDATE};
use range_move::{Event, Kind, Mover, Phase, MAP_FRAME_MAX};
use relocation_driver::{Action, Relocation};
use wire::{MSG_KV_RESPONSE, MSG_PLACEMENT_RELOCATE_CMD, MSG_PLACEMENT_SPLIT_CMD};

/// A split or merge key is a range bound.
const SPLIT_KEY_MAX: usize = partition_map::MAX_KEY_BOUND_LEN;

/// The largest envelope read: an answer carrying a page of one record of
/// the largest key and value.
const IN_BUF: usize = 8320;

/// How often a membership command is sent again while the group's
/// configuration does not show its effect. Clustor refuses one it cannot
/// take now, and says so to nobody here.
const ADMIN_AGAIN_MS: u64 = 200;

/// Where this module's request ids start, apart from any other caller's on
/// the router's lifecycle ingress.
const CALL_ID_BASE: u64 = 1 << 48;

/// Groups whose configuration is kept: the partitions a router has ports
/// for.
const GROUPS: usize = 8;

const OP_SPLIT: u8 = 1;
const OP_MERGE: u8 = 2;
const OP_RELOCATE: u8 = 3;
/// Splits asked for at run time.
const OP_SPLIT_ON_COMMAND: u8 = 4;

fluxor_rt::define_params! {
    SupState;

    // 0 = inert, 1 = split, 2 = merge, 3 = relocate, 4 = splits on command.
    1, op_kind, u8, 0
        => |s, d, len| { s.op_kind = p_u8(d, len, 0, 0); };

    // Split: the key the new range starts at. Merge: the boundary that
    // goes; the range before it joins the one that starts there. Hex.
    2, split_key, str, 0
        => |s, d, len| {
            let at = s.split_key_hex_len as usize;
            if at + len <= SPLIT_KEY_MAX * 2 {
                unsafe { for i in 0..len { s.split_key_hex[at + i] = *d.add(i); } }
                s.split_key_hex_len = (at + len) as u16;
            } else { s.split_key_hex_len = u16::MAX; }
        };

    // The partition a split's new range lands on (provisioned in the
    // graph, serving nothing at that span).
    3, target_partition, u16, 1
        => |s, d, len| { s.target_partition = p_u16(d, len, 0, 1); };

    // A declared split or merge starts this long after boot.
    4, start_delay_ms, u32, 2000
        => |s, d, len| { s.start_delay_ms = p_u32(d, len, 0, 2000); };

    // The map the cluster starts from (the router's `range_map`, hex). Once
    // an operation has committed one, that is used and this is not.
    5, range_map, str_chunked, 0
        => |s, d, len| {
            let at = s.range_map_hex_len as usize;
            if at + len <= MAP_FRAME_MAX * 2 {
                unsafe { for i in 0..len { s.range_map_hex[at + i] = *d.add(i); } }
                s.range_map_hex_len = (at + len) as u16;
            } else { s.range_map_hex_len = u16::MAX; }
        };

    // Relocation (op_kind 3): move the ranges on `reloc_partition` from
    // replica `reloc_source` to replica `reloc_target`.
    6, reloc_source, u8, 0
        => |s, d, len| { s.reloc_source = p_u8(d, len, 0, 0); };
    7, reloc_target, u8, 0
        => |s, d, len| { s.reloc_target = p_u8(d, len, 0, 0); };
    8, reloc_partition, u16, 0
        => |s, d, len| { s.reloc_partition = p_u16(d, len, 0, 0); };
}

#[repr(C)]
struct SupState {
    syscalls: *const SyscallTable,
    kv_in: i32,
    kv_inbox: Inbox,
    kv_out: i32,
    map_out: i32,
    cmd_in: i32,
    cmd_inbox: Inbox,
    leader_state: i32,
    leader_inbox: Inbox,
    admin_out: i32,

    op_kind: u8,
    split_key_hex: [u8; SPLIT_KEY_MAX * 2],
    split_key_hex_len: u16,
    target_partition: u16,
    start_delay_ms: u32,
    range_map_hex: [u8; MAP_FRAME_MAX * 2],
    range_map_hex_len: u16,
    reloc_source: u8,
    reloc_target: u8,
    reloc_partition: u16,

    split_key: [u8; SPLIT_KEY_MAX],
    split_key_len: u16,
    /// The declared split or merge has been asked for.
    asked: bool,

    mover: Mover,

    /// The relocation under way.
    reloc: Option<Relocation>,
    /// The last configuration each group published. One comes when it
    /// changes, not when it is asked for.
    groups: [Option<clustor_wire::MembershipState>; GROUPS],
    admin_at: u64,
    /// The relocated map has been given to this node's router.
    reloc_published: bool,

    m_relocated: u64,
    /// `dev_millis` of the last counters emit.
    counters_ms: u64,
}

impl SupState {
    fn init(&mut self, sys: *const SyscallTable) {
        self.syscalls = sys;
        self.kv_in = -1;
        self.kv_inbox = Inbox::new();
        self.kv_out = -1;
        self.map_out = -1;
        self.cmd_in = -1;
        self.cmd_inbox = Inbox::new();
        self.leader_state = -1;
        self.leader_inbox = Inbox::new();
        self.admin_out = -1;
        self.op_kind = 0;
        self.split_key_hex = [0; SPLIT_KEY_MAX * 2];
        self.split_key_hex_len = 0;
        self.target_partition = 1;
        self.start_delay_ms = 2000;
        self.range_map_hex = [0; MAP_FRAME_MAX * 2];
        self.range_map_hex_len = 0;
        self.reloc_source = 0;
        self.reloc_target = 0;
        self.reloc_partition = 0;
        self.split_key = [0; SPLIT_KEY_MAX];
        self.split_key_len = 0;
        self.asked = false;
        self.mover = Mover::new(CALL_ID_BASE);
        self.reloc = None;
        self.groups = [None; GROUPS];
        self.admin_at = 0;
        self.reloc_published = false;
        self.m_relocated = 0;
        self.counters_ms = 0;
    }
}

/// The `range_map` param into the mover. `false`: there is none, or it is
/// no map.
fn decode_range_map(sup: &mut SupState) -> bool {
    let mut frame = [0u8; MAP_FRAME_MAX];
    let hex = sup.range_map_hex.get(..sup.range_map_hex_len as usize);
    hex.filter(|h| !h.is_empty())
        .and_then(|h| hex_core::hex_decode(h, &mut frame))
        .and_then(|n| frame.get(..n))
        .is_some_and(|f| sup.mover.set_map(f))
}

// ── The map ──────────────────────────────────────────────────────────

/// Write a map's frame to the routers.
fn publish(sup: &SupState, frame: &[u8]) -> bool {
    let mut env = [0u8; ENVELOPE_HDR + MAP_FRAME_MAX];
    let Some(at) = env.get_mut(ENVELOPE_HDR..ENVELOPE_HDR + frame.len()) else {
        return false;
    };
    at.copy_from_slice(frame);
    let sys = sup.syscalls;
    // SAFETY: the syscall table is the runtime's, checked non-null here.
    !sys.is_null()
        && unsafe {
            write_envelope(
                &*sys,
                sup.map_out,
                MSG_RANGE_MAP_UPDATE,
                frame.len(),
                &mut env,
            )
        }
}

// ── Relocation ───────────────────────────────────────────────────────

/// Keep each group's configuration as clustor publishes it.
/// True when the bound of four stopped it with more perhaps unread.
fn read_groups(sup: &mut SupState, sys: &SyscallTable) -> bool {
    let mut env = [0u8; 256];
    for _ in 0..4 {
        // SAFETY: `sys` is live; the buffer is this frame's.
        let read = unsafe { read_envelope(&mut sup.leader_inbox, sys, sup.leader_state, &mut env) };
        let Some((msg, len)) = read else {
            return false;
        };
        if msg != clustor_wire::MSG_MEMBERSHIP_STATE {
            continue;
        }
        let state = env
            .get(..len)
            .and_then(clustor_wire::decode_membership_state);
        if let Some(g) = state {
            if let Some(slot) = sup.groups.get_mut(usize::from(g.partition_id)) {
                *slot = Some(g);
            }
        }
    }
    true
}

/// Returns when the relocation next wants a step on the clock (its command
/// sent again, a publish not yet taken), else `None`: it waits for the
/// group's next configuration, or a refused write's drain.
fn relocate(sup: &mut SupState, now: u64) -> Option<u64> {
    let r = sup.reloc?;
    let Some(Some(group)) = sup.groups.get(usize::from(r.partition)) else {
        return None;
    };
    match relocation_driver::next(&r, group) {
        Action::Wait => None,
        Action::Admin { op, replica } if now >= sup.admin_at => {
            let body = relocation_driver::encode_admin_command(0, r.partition, op, replica);
            let mut env = [0u8; ENVELOPE_HDR + 6];
            if let Some(at) = env.get_mut(ENVELOPE_HDR..) {
                at.copy_from_slice(&body);
            }
            let sys = sup.syscalls;
            // SAFETY: the syscall table is the runtime's, checked non-null.
            let sent = !sys.is_null()
                && unsafe {
                    write_envelope(
                        &*sys,
                        sup.admin_out,
                        clustor_wire::MSG_ADMIN_COMMAND,
                        body.len(),
                        &mut env,
                    )
                };
            if sent {
                sup.admin_at = now.saturating_add(ADMIN_AGAIN_MS);
                Some(sup.admin_at)
            } else {
                None
            }
        }
        Action::Admin { .. } => Some(sup.admin_at),
        Action::Publish => {
            publish_relocated(sup, &r);
            sup.reloc.map(|_| now.saturating_add(ADMIN_AGAIN_MS))
        }
    }
}

/// The replica has moved. Every node's supervisor sees that in its own
/// group state and tells its own router; the map is committed as well, by
/// whichever of them gets there first, so that it outlives a restart.
fn publish_relocated(sup: &mut SupState, r: &Relocation) {
    let stored = relocation_driver::shows(sup.mover.map(), r);
    if stored && sup.reloc_published {
        sup.reloc = None;
        sup.m_relocated = sup.m_relocated.wrapping_add(1);
        return;
    }
    let mut frame = [0u8; MAP_FRAME_MAX];
    let Some(len) = relocation_driver::relocated(sup.mover.map(), r)
        .and_then(|m| encode_range_map_update(m.ranges(), &mut frame))
    else {
        log(sup, b"[rsup] relocation: no map to publish");
        sup.reloc = None;
        return;
    };
    let frame = frame.get(..len).unwrap_or(&[]);
    if !sup.reloc_published {
        sup.reloc_published = publish(sup, frame);
    }
    if !stored {
        // Refused while one is being committed, and asked again when the
        // map that comes back does not show the move.
        let _ = sup.mover.replace_map(frame);
    }
}

// ── Commands ─────────────────────────────────────────────────────────

/// One command off `cmd_in`, while nothing is under way. The channel keeps
/// the rest.
/// Whether a command may be taken now.
fn takes_command(sup: &SupState) -> bool {
    let splits = sup.op_kind == OP_SPLIT_ON_COMMAND && sup.mover.at_rest();
    let moves = sup.op_kind == OP_RELOCATE && sup.reloc.is_none();
    sup.cmd_in >= 0 && (splits || moves)
}

/// True when a command was read: another may wait behind it.
fn read_command(sup: &mut SupState, sys: &SyscallTable, now: u64) -> bool {
    let splits = sup.op_kind == OP_SPLIT_ON_COMMAND && sup.mover.at_rest();
    let moves = sup.op_kind == OP_RELOCATE && sup.reloc.is_none();
    if !takes_command(sup) {
        return false;
    }
    let mut env = [0u8; ENVELOPE_HDR + 2 + SPLIT_KEY_MAX];
    // SAFETY: `sys` is live; the buffer is this frame's.
    let read = unsafe { read_envelope(&mut sup.cmd_inbox, sys, sup.cmd_in, &mut env) };
    let Some((msg, len)) = read else {
        return false;
    };
    match (msg, env.get(..len)) {
        // `[key_len:u16][key]`.
        (MSG_PLACEMENT_SPLIT_CMD, Some([l0, l1, key @ ..])) if splits => {
            let key = key.get(..usize::from(u16::from_le_bytes([*l0, *l1])));
            let target = sup.target_partition;
            let taken = key.is_some_and(|k| sup.mover.ask(Kind::Split, k, target, now, false));
            if !taken {
                log(sup, b"[rsup] split command refused");
            }
        }
        // `[partition:u16][source:u8][target:u8]`.
        (MSG_PLACEMENT_RELOCATE_CMD, Some([p0, p1, source, target, ..])) if moves => {
            if source != target {
                begin_relocation(
                    sup,
                    Relocation {
                        partition: u16::from_le_bytes([*p0, *p1]),
                        source: *source,
                        target: *target,
                    },
                );
            }
        }
        _ => {}
    }
    true
}

fn begin_relocation(sup: &mut SupState, r: Relocation) {
    sup.reloc = Some(r);
    sup.reloc_published = false;
    sup.admin_at = 0;
}

// ── Reporting ────────────────────────────────────────────────────────

fn log(sup: &SupState, what: &[u8]) {
    let sys = sup.syscalls;
    if !sys.is_null() {
        // SAFETY: the syscall table is the runtime's, checked non-null.
        unsafe { dev_log(&*sys, 2, what.as_ptr(), what.len()) };
    }
}

/// `what` with the two hex digits of `code` at its end.
fn log_code<const N: usize>(sup: &SupState, mut what: [u8; N], code: u8) {
    let digit = |n: u8| if n < 10 { b'0' + n } else { b'a' + n - 10 };
    for (d, n) in what.iter_mut().rev().zip([code & 15, code >> 4]) {
        *d = digit(n);
    }
    log(sup, &what);
}

// What each `Event` is logged as, in `report`'s order.
fluxor_rt::name_table!(
    EVENTS = [
        b"[rsup] move: copying",
        b"[rsup] move: cut over",
        b"[rsup] move: done",
        b"[rsup] move: giving up",
        b"[rsup] move: given up",
        b"[rsup] move refused: the map cannot take it",
    ]
);

fn report(sup: &SupState, event: Event) {
    let what = match event {
        Event::Phase(Phase::None) => return,
        Event::Phase(Phase::Copying) => 0,
        Event::Phase(Phase::CutOver) => 1,
        Event::Phase(Phase::Done) => 2,
        Event::Phase(Phase::Aborting) => 3,
        Event::Phase(Phase::Aborted) => 4,
        Event::Refused => 5,
        Event::GaveUp(code) => return log_code(sup, *b"[rsup] move failed: code 00", code),
        Event::Retrying(code) => return log_code(sup, *b"[rsup] move retries: code 00", code),
    };
    log(sup, EVENTS.get(what));
}

// ── Module ABI ───────────────────────────────────────────────────────

fluxor_rt::module_facts! { state: SupState }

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
    if state_size < core::mem::size_of::<SupState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let sup = unsafe { &mut *state.cast::<SupState>() };
    sup.init(sys_ptr);
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(sup, params, params_len) };
    }
    sup.kv_in = in_chan;
    sup.kv_out = out_chan;
    // SAFETY: checked non-null above.
    unsafe {
        let sys = &*sys_ptr;
        sup.map_out = dev_channel_port(sys, 1, 1);
        sup.cmd_in = dev_channel_port(sys, 0, 1);
        sup.leader_state = dev_channel_port(sys, 0, 2);
        sup.admin_out = dev_channel_port(sys, 1, 3);
    }
    if sup.op_kind == 0 {
        return 0;
    }
    // A declaration that could never be carried out is refused here, not
    // when it is due.
    if !decode_range_map(sup) {
        return -1;
    }
    let legal = match sup.op_kind {
        OP_SPLIT | OP_MERGE => {
            let hex = sup.split_key_hex.get(..sup.split_key_hex_len as usize);
            let n = hex.and_then(|h| hex_core::hex_decode(h, &mut sup.split_key));
            sup.split_key_len = n.unwrap_or(0) as u16;
            sup.split_key_len != 0
        }
        OP_SPLIT_ON_COMMAND => sup.cmd_in >= 0,
        OP_RELOCATE if sup.leader_state < 0 || sup.admin_out < 0 => false,
        OP_RELOCATE if sup.reloc_source != sup.reloc_target => {
            let r = Relocation {
                partition: sup.reloc_partition,
                source: sup.reloc_source,
                target: sup.reloc_target,
            };
            begin_relocation(sup, r);
            true
        }
        // No declared move: the moves come on `cmd_in`.
        OP_RELOCATE => sup.reloc_source == 0 && sup.cmd_in >= 0,
        _ => false,
    };
    if legal {
        0
    } else {
        -1
    }
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let sup = unsafe { &mut *state.cast::<SupState>() };
    let sys_ptr = sup.syscalls;
    if sys_ptr.is_null() {
        return StepReturn::error(-1);
    }
    if sup.op_kind == 0 {
        return StepReturn::Continue;
    }
    // SAFETY: checked non-null above; the table outlives the module.
    let sys = unsafe { &*sys_ptr };
    let now = unsafe { dev_millis(sys) };

    if !sup.asked {
        sup.asked = true;
        let kind = match sup.op_kind {
            OP_SPLIT => Some(Kind::Split),
            OP_MERGE => Some(Kind::Merge),
            _ => None,
        };
        if let Some(kind) = kind {
            let key = sup.split_key.get(..sup.split_key_len as usize);
            let due = now.saturating_add(u64::from(sup.start_delay_ms));
            let _ = sup
                .mover
                .ask(kind, key.unwrap_or(&[]), sup.target_partition, due, true);
        }
    }

    let answered;
    {
        let mut env = [0u8; ENVELOPE_HDR + IN_BUF];
        // SAFETY: `sys` is live; the buffer is this frame's.
        let read = unsafe { read_envelope(&mut sup.kv_inbox, sys, sup.kv_in, &mut env) };
        answered = read.is_some();
        if let Some((MSG_KV_RESPONSE, len)) = read {
            sup.mover.answered(env.get(..len).unwrap_or(&[]), now);
        }
    }
    sup.mover.step(now);
    // SAFETY: `sys` is live.
    if unsafe { kv_call::pump(sup.mover.call(), sys, sup.kv_out, now) } {
        sup.mover.failed();
    }
    let refused = sup.mover.call().write_refused(now);
    if let Some(event) = sup.mover.take_event() {
        report(sup, event);
    }
    let mut frame = [0u8; MAP_FRAME_MAX];
    if let Some(n) = sup.mover.to_publish(&mut frame) {
        if publish(sup, frame.get(..n).unwrap_or(&[])) {
            sup.mover.published();
        }
    }
    let commanded = read_command(sup, sys, now);
    let more_groups = read_groups(sup, sys);
    let relocating = sup.reloc.is_some();
    let reloc_at = relocate(sup, now);
    // A relocation that ended here makes room for the next command.
    let ended = relocating && sup.reloc.is_none();

    // SAFETY: `sys` is live.
    if unsafe { telemetry::counters_due(sys, now, &mut sup.counters_ms) } {
        let counters = [
            sup.mover.phase() as u64,
            sup.mover.copied,
            sup.mover.dropped,
            sup.mover.errors,
            sup.m_relocated,
        ];
        // SAFETY: `sys` is live.
        unsafe { telemetry::emit_counters(sys, &counters) };
    }

    // The next step: an answer, group state or command left unread (one
    // command is read per step), the mover's and the relocation's deadlines,
    // and the counters' window while telemetry is collected.
    let mut w = Wake::new(now);
    w.again_if(answered || more_groups || ((commanded || ended) && takes_command(sup)));
    if let Some(at) = sup.mover.next_due_ms(!refused) {
        w.at(at);
    }
    if let Some(at) = reloc_at {
        w.at(at);
    }
    // SAFETY: `sys` is live.
    unsafe {
        if let Some(at) = telemetry::counters_next_ms(sys, sup.counters_ms) {
            w.at(at);
        }
        w.arm(sys);
    }
    StepReturn::Continue
}

/// Stamp the 3-byte envelope header over a payload already staged at
/// `env[ENVELOPE_HDR..]` and write it. Mirrors the executor's helper.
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
