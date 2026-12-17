//! conn_close — giving a connection's id back to the transport.
//!
//! After `MSG_CLOSED` the transport keeps the connection's id for the
//! consumer's `CMD_CLOSE` (`net_proto`, "Release rule"). A consumer that
//! never answers holds an entry of a table every surface and raft peer on
//! the node shares until the grace interval lapses, so each close is
//! answered, and one the channel has no room for is kept until it does.
//!
//! The consumer answers for a connection by what `MSG_CLOSED` says of it:
//!
//! - the peer finished sending ([`peer_finished`]): it may still be reading.
//!   What it asked for is answered, and the connection closed after that;
//! - anything else: the connection is gone. Its slot is freed and its id
//!   given back at once.

use fluxor_abi::contracts::net::net_proto;
use fluxor_abi::SyscallTable;

/// No connection has this id.
const NONE: u16 = u16::MAX;

/// Whether a `MSG_CLOSED` payload says only that the peer finished sending.
pub fn peer_finished(payload: &[u8]) -> bool {
    matches!(
        net_proto::closed_parts(payload),
        Some((_, net_proto::CLOSED_PEER_FIN))
    )
}

/// Write an orderly `CMD_CLOSE` for `id`: `false` when the channel has no
/// room for it, and nothing was written. A module with no network port
/// wired has no one to tell.
///
/// # Safety
/// `net_out` is an output channel of the module `sys` was handed to.
pub unsafe fn send_close(sys: &SyscallTable, net_out: i32, id: u16) -> bool {
    let [a, b, kind] = net_proto::close(id, false);
    let mut frame = [net_proto::CMD_CLOSE, 3, 0, a, b, kind];
    let n = frame.len();
    net_out < 0 || (sys.channel_write)(net_out, frame.as_mut_ptr(), n) == n as i32
}

/// The one close the channel has not taken. One is enough: a consumer reads
/// nothing more from the network until it has gone ([`Self::settled`]).
#[derive(Clone, Copy)]
pub struct OwedClose(u16);

impl OwedClose {
    pub const fn new() -> Self {
        Self(NONE)
    }

    /// Close connection `id`, now or as soon as the channel has room.
    ///
    /// # Safety
    /// As [`send_close`].
    pub unsafe fn close(&mut self, sys: &SyscallTable, net_out: i32, id: u16) {
        if !send_close(sys, net_out, id) {
            self.0 = id;
        }
    }

    /// Send the owed close. `true` once none is owed.
    ///
    /// # Safety
    /// As [`send_close`].
    pub unsafe fn settled(&mut self, sys: &SyscallTable, net_out: i32) -> bool {
        if self.0 != NONE && send_close(sys, net_out, self.0) {
            self.0 = NONE;
        }
        self.0 == NONE
    }
}

impl Default for OwedClose {
    fn default() -> Self {
        Self::new()
    }
}
