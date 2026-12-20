//! One KV request and its answer, for a module that talks to the store
//! through the router.
//!
//! Every such module needs the same four things, and each is a way to lose
//! work when it is missing:
//!
//! - a request the channel would not take is kept and written again (a
//!   channel write is all or nothing);
//! - a request nobody answers is sent again, then given up: a lost message
//!   must not stop the caller for good;
//! - an answer is matched to the request it answers, never to the one
//!   before it;
//! - a refusal that means "not now" is waited out, not taken as a failure.
//!
//! A [`KvCall`] holds ONE request at a time and the bytes of it, so what is
//! sent again is exactly what was sent. Sending again is only right for a
//! request that may apply twice: a read, or a write whose second
//! application changes nothing (a plain PUT of the same value, a DELETE, a
//! transaction guarded by the revision it read). [`Retry::Once`] is for the
//! rest.
//!
//! Each attempt takes its own correlation id, and an answer to any attempt
//! of the call is the call's answer. Ids count up for the life of the
//! module and start from `id_base`: two callers whose answers come back on
//! one channel take different bases.
//!
//! Time is the caller's `now_ms`. No allocation and no panic path: mounted
//! by PIC modules, beside `wire.rs` and `types.rs`.

use crate::types;
use crate::wire;

/// A `MSG_KV_REQUEST` payload's head:
/// `[corr:u64][proto:u8][tenant:u32][conn:u8][consistency:u8][op:u8][body_len:u16]`.
pub const REQUEST_HEAD: usize = 18;
/// Where a request's body starts in its frame.
pub const BODY_AT: usize = wire::ENVELOPE_HDR + REQUEST_HEAD;

/// How long one attempt may go unanswered. Past the router's own bound on
/// an unanswered write (5 s), so a slow commit is answered by the router
/// before it is asked again here.
const ATTEMPT_MS: u64 = 8_000;
/// The wait after a refusal that means "not now".
const PAUSE_MS: u64 = 100;

/// What becomes of a request that is not answered, or refused for now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retry {
    /// Sent once: it may have applied, and applying twice is not the same.
    Once,
    /// Sent up to this many times in all.
    Times(u8),
    /// Sent until it is answered: for work that has nowhere else to go.
    Forever,
}

/// What the caller is to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    /// Nothing in flight.
    Idle,
    /// Write [`KvCall::frame`] to the request channel, then call
    /// [`KvCall::wrote`] if the channel took it.
    Write,
    /// Waiting for the answer, or out a pause.
    Wait,
    /// Given up, and no longer in flight. A write may or may not have
    /// applied.
    Failed,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Idle,
    /// The frame is to be written (again), not before `at`.
    Due {
        at: u64,
    },
    /// Written at `at`.
    Sent {
        at: u64,
    },
}

/// One request in flight, `N` bytes of frame: [`BODY_AT`] and the largest
/// body the caller sends.
pub struct KvCall<const N: usize> {
    state: State,
    retry: Retry,
    attempts: u32,
    /// The last id given out, and the first of the call in flight.
    last: u64,
    first: u64,
    len: usize,
    frame: [u8; N],
}

impl<const N: usize> KvCall<N> {
    pub const fn new(id_base: u64) -> Self {
        Self {
            state: State::Idle,
            retry: Retry::Once,
            attempts: 0,
            last: id_base,
            first: 0,
            len: 0,
            frame: [0; N],
        }
    }

    pub fn idle(&self) -> bool {
        matches!(self.state, State::Idle)
    }

    /// Where the next request's body is staged, before [`Self::start`].
    pub fn body_mut(&mut self) -> &mut [u8] {
        self.frame.get_mut(BODY_AT..).unwrap_or(&mut [])
    }

    /// Put the staged body (`body_len` bytes) in flight as `op`. `false`,
    /// and nothing in flight, when one already is or it does not fit.
    pub fn start(
        &mut self,
        protocol: u8,
        consistency: u8,
        op: u8,
        body_len: usize,
        retry: Retry,
        now_ms: u64,
    ) -> bool {
        let payload = REQUEST_HEAD + body_len;
        if !self.idle() || wire::ENVELOPE_HDR + payload > N {
            return false;
        }
        let (Ok(payload_len), Ok(body_len)) = (u16::try_from(payload), u16::try_from(body_len))
        else {
            return false;
        };
        let Some(head) = self.frame.get_mut(..BODY_AT) else {
            return false;
        };
        head.fill(0);
        let [ty, l0, l1, _, _, _, _, _, _, _, _, proto, _, _, _, _, _, cons, opb, b0, b1] = head
        else {
            return false;
        };
        *ty = wire::MSG_KV_REQUEST;
        [*l0, *l1] = payload_len.to_le_bytes();
        *proto = protocol;
        *cons = consistency;
        *opb = op;
        [*b0, *b1] = body_len.to_le_bytes();
        self.len = wire::ENVELOPE_HDR + payload;
        self.retry = retry;
        self.attempts = 0;
        self.first = self.last.wrapping_add(1);
        self.state = State::Due { at: now_ms };
        self.stamp();
        true
    }

    /// Forget the request in flight: an answer to it will match nothing.
    pub fn cancel(&mut self) {
        self.state = State::Idle;
    }

    /// The id of the next attempt, into the frame.
    fn stamp(&mut self) {
        self.last = self.last.wrapping_add(1);
        let id = self.last.to_le_bytes();
        if let Some(at) = self
            .frame
            .get_mut(wire::ENVELOPE_HDR..wire::ENVELOPE_HDR + 8)
        {
            for (d, s) in at.iter_mut().zip(id) {
                *d = s;
            }
        }
    }

    /// Try again at `at`, or give up.
    fn again(&mut self, at: u64) -> bool {
        let more = match self.retry {
            Retry::Once => false,
            Retry::Times(n) => self.attempts < u32::from(n),
            Retry::Forever => true,
        };
        if more {
            self.state = State::Due { at };
            self.stamp();
        } else {
            self.state = State::Idle;
        }
        more
    }

    /// What to do now. Call it every step.
    pub fn step(&mut self, now_ms: u64) -> Step {
        match self.state {
            State::Idle => Step::Idle,
            State::Due { at } if now_ms >= at => Step::Write,
            State::Due { .. } => Step::Wait,
            State::Sent { at } if now_ms.saturating_sub(at) < ATTEMPT_MS => Step::Wait,
            State::Sent { .. } => {
                if self.again(now_ms) {
                    Step::Write
                } else {
                    Step::Failed
                }
            }
        }
    }

    /// When [`Self::step`] next has something to do, on the clock it is
    /// given: the write of a request that is due, or the retry of one sent
    /// and not answered. `written` is false when the channel refused the
    /// last write: a due write then waits for the channel's room, not the
    /// clock. `None` while nothing is in flight.
    pub fn due_ms(&self, written: bool) -> Option<u64> {
        match self.state {
            State::Idle => None,
            State::Due { at } => written.then_some(at),
            State::Sent { at } => Some(at.saturating_add(ATTEMPT_MS)),
        }
    }

    /// Whether the write [`pump`] owed at `now_ms` is still unwritten: asked
    /// right after the pump, the channel refused it (and its drain wakes the
    /// caller).
    pub fn write_refused(&self, now_ms: u64) -> bool {
        matches!(self.state, State::Due { at } if now_ms >= at)
    }

    /// The whole envelope to write.
    pub fn frame(&self) -> &[u8] {
        self.frame.get(..self.len).unwrap_or(&[])
    }

    /// The channel took the frame. (When it did not, say nothing: the next
    /// [`Self::step`] asks for it again.)
    pub fn wrote(&mut self, now_ms: u64) {
        if let State::Due { .. } = self.state {
            self.state = State::Sent { at: now_ms };
            self.attempts = self.attempts.saturating_add(1);
        }
    }

    /// The answer, when `payload` (a `MSG_KV_RESPONSE`'s) is this call's
    /// and is final: the call is then over. `None` for another request's
    /// answer, a malformed one, or a refusal the call waits out.
    pub fn answer<'a>(&mut self, payload: &'a [u8], now_ms: u64) -> Option<Answer<'a>> {
        let head = wire::KvResponseHead::decode(payload)?;
        let ours = !self.idle()
            && self.attempts > 0
            && head.corr_id.wrapping_sub(self.first) <= self.last.wrapping_sub(self.first);
        if !ours {
            return None;
        }
        let at = wire::KvResponseHead::LEN;
        let end = at + usize::from(head.body_len);
        let body = payload.get(at..end)?;
        if not_now(head.result) && self.again(now_ms.saturating_add(PAUSE_MS)) {
            return None;
        }
        self.state = State::Idle;
        Some(Answer {
            result: head.result,
            revision: head.revision,
            body,
            fence: payload.get(end..).and_then(wire::FenceTail::decode),
        })
    }
}

/// A call's answer.
#[derive(Clone, Copy, Debug)]
pub struct Answer<'a> {
    pub result: u8,
    pub revision: u64,
    pub body: &'a [u8],
    /// The proof the answering group carried.
    pub fence: Option<wire::FenceTail>,
}

/// A refusal that says nothing about the request itself: the same one can
/// succeed later. An unknown outcome is among them because only a request
/// that may apply twice is ever sent again.
pub const fn not_now(result: u8) -> bool {
    matches!(
        result,
        types::KV_RESULT_QUOTA
            | types::KV_RESULT_LIN_BOUND
            | types::KV_RESULT_NO_LEADER
            | types::KV_RESULT_OUTCOME_UNKNOWN
            | types::KV_RESULT_PAUSED
            | types::KV_RESULT_TXN_PENDING
    )
}

/// [`KvCall::step`] on a module's channel: writes the frame when it is due.
/// `true` when the call has failed.
///
/// # Safety
/// `sys` is the module's syscall table.
pub unsafe fn pump<const N: usize>(
    call: &mut KvCall<N>,
    sys: &crate::abi::SyscallTable,
    chan: i32,
    now_ms: u64,
) -> bool {
    match call.step(now_ms) {
        Step::Write => {
            let frame = call.frame();
            let len = frame.len();
            // The syscall takes a mutable pointer and only reads through it.
            if chan >= 0 && (sys.channel_write)(chan, frame.as_ptr().cast_mut(), len) == len as i32
            {
                call.wrote(now_ms);
            }
            false
        }
        Step::Failed => true,
        Step::Idle | Step::Wait => false,
    }
}
