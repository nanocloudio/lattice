//! h2_flow — what an HTTP/2 peer has let us send (RFC 9113 §5.2).
//!
//! Frames wait in the connection's send buffer in the order they were made.
//! [`SendFlow::release`] lets go of those the peer's windows admit: they are
//! moved, in order, to the buffer's front, where the transport takes them
//! from. DATA past its stream's window, or the connection's, stays, and so
//! does every later frame of that stream; other streams pass it. DATA a
//! window admits in part is split. Frames with no stream, WINDOW_UPDATE and
//! RST_STREAM are never held.
//!
//! A stream is known from its request's HEADERS until its END_STREAM is
//! released or either side resets it. Frames left of a stream no longer
//! known are dropped: the peer would refuse them.

/// Window every stream and the connection begin with, until SETTINGS says
/// otherwise.
pub const INITIAL_WINDOW: i64 = 65_535;
/// The largest window (2^31 - 1).
const WINDOW_MAX: i64 = 0x7FFF_FFFF;

const HEADER: usize = 9;
const DATA: u8 = 0x0;
const RST_STREAM: u8 = 0x3;
const WINDOW_UPDATE: u8 = 0x8;
const END_STREAM: u8 = 0x1;

#[derive(Clone, Copy)]
struct Stream {
    /// 0: free.
    id: u32,
    /// Below 0 when SETTINGS shrank it under what was already sent.
    window: i64,
    /// Met a frame it cannot send yet, in the pass under way.
    blocked: bool,
}

const FREE: Stream = Stream {
    id: 0,
    window: 0,
    blocked: false,
};

/// The send windows of one connection with at most `N` streams.
#[derive(Clone, Copy)]
pub struct SendFlow<const N: usize> {
    window: i64,
    initial: i64,
    streams: [Stream; N],
}

impl<const N: usize> SendFlow<N> {
    pub const fn new() -> Self {
        Self {
            window: INITIAL_WINDOW,
            initial: INITIAL_WINDOW,
            streams: [FREE; N],
        }
    }

    /// A request opened `id`. `false`: `N` streams are open.
    pub fn open(&mut self, id: u32) -> bool {
        if self.find(id).is_some() {
            return true;
        }
        let window = self.initial;
        match self.streams.iter_mut().find(|s| s.id == 0) {
            Some(s) => {
                *s = Stream {
                    id,
                    window,
                    blocked: false,
                };
                true
            }
            None => false,
        }
    }

    /// `id` was reset.
    pub fn close(&mut self, id: u32) {
        if let Some(s) = self.find(id) {
            *s = FREE;
        }
    }

    /// The peer's SETTINGS_INITIAL_WINDOW_SIZE: every open stream's window
    /// moves by the difference. `false`: a flow-control error.
    pub fn set_initial(&mut self, size: u32) -> bool {
        let size = i64::from(size);
        let by = size - self.initial;
        self.initial = size;
        let mut fits = size <= WINDOW_MAX;
        for s in self.streams.iter_mut().filter(|s| s.id != 0) {
            s.window += by;
            fits &= s.window <= WINDOW_MAX;
        }
        fits
    }

    /// A WINDOW_UPDATE for `id` (0: the connection). `false`: an error.
    pub fn grant(&mut self, id: u32, by: u32) -> bool {
        let window = if id == 0 {
            &mut self.window
        } else {
            match self.find(id) {
                Some(s) => &mut s.window,
                // Its last frames were still on their way to the peer.
                None => return by != 0,
            }
        };
        *window += i64::from(by);
        by != 0 && *window <= WINDOW_MAX
    }

    fn find(&mut self, id: u32) -> Option<&mut Stream> {
        self.streams.iter_mut().find(|s| id != 0 && s.id == id)
    }

    /// Let go of the whole frames in `buf[*ready..*len]` the windows admit:
    /// they join the `*ready` bytes at the front. Splitting a DATA frame
    /// takes 9 bytes past `*len`; without them it waits whole.
    pub fn release(&mut self, buf: &mut [u8], ready: &mut usize, len: &mut usize) {
        for s in self.streams.iter_mut() {
            s.blocked = false;
        }
        let mut at = *ready;
        while let Some((size, kind, flags, id)) = header(buf, at) {
            let end = at + HEADER + size;
            if end > *len {
                return;
            }
            let data = if kind == DATA { size as i64 } else { 0 };
            let open = self.window;
            let mut passes = true;
            let mut admits = data;
            if id != 0 && kind != WINDOW_UPDATE && kind != RST_STREAM {
                let Some(s) = self.find(id) else {
                    shift_down(buf, end, *len, at);
                    *len -= end - at;
                    continue;
                };
                admits = data.min(open).min(s.window).max(0);
                if s.blocked || admits < data {
                    passes = false;
                    admits = if s.blocked { 0 } else { admits };
                    s.blocked = true;
                }
                if passes && flags & END_STREAM != 0 {
                    *s = FREE;
                }
            }
            if passes {
                self.spend(id, data);
                rotate(buf, *ready, at, end);
                *ready += end - at;
                at = end;
            } else if admits > 0 && *len + HEADER <= buf.len() {
                // The part admitted goes as a frame of its own, the rest
                // behind a header of its own.
                let cut = at + HEADER + admits as usize;
                shift_up(buf, cut, *len);
                *len += HEADER;
                put_header(buf, at, admits as usize, DATA, flags & !END_STREAM, id);
                put_header(buf, cut, size - admits as usize, DATA, flags, id);
                self.spend(id, admits);
                rotate(buf, *ready, at, cut);
                *ready += cut - at;
                at = end + HEADER;
            } else {
                at = end;
            }
        }
    }

    fn spend(&mut self, id: u32, n: i64) {
        self.window -= n;
        if let Some(s) = self.find(id) {
            s.window -= n;
        }
    }
}

impl<const N: usize> Default for SendFlow<N> {
    fn default() -> Self {
        Self::new()
    }
}

/// The frame header at `at`: payload length, type, flags, stream.
fn header(buf: &[u8], at: usize) -> Option<(usize, u8, u8, u32)> {
    match *buf.get(at..at + HEADER)? {
        [a, b, c, kind, flags, w, x, y, z] => Some((
            (usize::from(a) << 16) | (usize::from(b) << 8) | usize::from(c),
            kind,
            flags,
            u32::from_be_bytes([w & 0x7F, x, y, z]),
        )),
        _ => None,
    }
}

fn put_header(buf: &mut [u8], at: usize, size: usize, kind: u8, flags: u8, id: u32) {
    let [_, a, b, c] = (size as u32).to_be_bytes();
    let [w, x, y, z] = id.to_be_bytes();
    let bytes = [a, b, c, kind, flags, w, x, y, z];
    for (d, s) in buf.iter_mut().skip(at).zip(bytes) {
        *d = s;
    }
}

// Byte loops: the slice copies' range checks can carry tables of pointers,
// which a position-independent module cannot hold.

/// Move `buf[from..len]` down to `to`.
fn shift_down(buf: &mut [u8], from: usize, len: usize, to: usize) {
    for i in 0..len.saturating_sub(from) {
        buf[to + i] = buf[from + i];
    }
}

/// Move `buf[from..len]` up by a header's length.
fn shift_up(buf: &mut [u8], from: usize, len: usize) {
    for i in (from..len).rev() {
        buf[i + HEADER] = buf[i];
    }
}

/// Put `buf[mid..end]` before `buf[start..mid]`.
fn rotate(buf: &mut [u8], start: usize, mid: usize, end: usize) {
    if start < mid {
        reverse(buf, start, mid);
        reverse(buf, mid, end);
        reverse(buf, start, end);
    }
}

fn reverse(buf: &mut [u8], mut from: usize, mut to: usize) {
    while from + 1 < to && to <= buf.len() {
        to -= 1;
        buf.swap(from, to);
        from += 1;
    }
}
