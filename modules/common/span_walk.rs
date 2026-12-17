//! Walking every key of a span while others write to it.
//!
//! A `KV_OP_RANGE_SCAN` cursor says where the store's own iteration
//! stopped, not which keys it has answered: on disk it counts live
//! entries, so a key inserted or deleted behind it moves it past others,
//! and a store held in memory answers in no key order at all. A walk that
//! must not miss a key cannot resume from one.
//!
//! What can be relied on is a scan whose cursor comes back spent: it
//! answered every key between its bounds. The walk therefore asks for a
//! span, and when the answer does not cover it, asks again for a narrower
//! one. Progress is a key — everything below `lo` is done — which means
//! the same thing to any store and after a restart.

/// Longest key walked: a keyspace prefix, the longest primary key, and
/// the byte that makes its successor.
pub const SPAN_KEY_MAX: usize = 4 + 256 + 1;

#[derive(Clone, Copy)]
struct Key {
    buf: [u8; SPAN_KEY_MAX],
    len: usize,
}

impl Key {
    const EMPTY: Self = Self {
        buf: [0; SPAN_KEY_MAX],
        len: 0,
    };

    fn set(&mut self, key: &[u8]) -> bool {
        let Some(out) = self.buf.get_mut(..key.len()) else {
            return false;
        };
        out.copy_from_slice(key);
        self.len = key.len();
        true
    }

    fn bytes(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

/// What a page means for the walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Page {
    /// It is every key of `[lo, hi)`: act on it, then
    /// [`SpanWalk::advance`].
    Whole,
    /// It is not. Ask again; the bounds or the cursor have changed.
    Again,
    /// A key is longer than the walk can hold.
    Unusable,
}

pub struct SpanWalk {
    lo: Key,
    hi: Key,
    end: Key,
    cursor: u64,
}

impl SpanWalk {
    pub const EMPTY: Self = Self {
        lo: Key::EMPTY,
        hi: Key::EMPTY,
        end: Key::EMPTY,
        cursor: 0,
    };

    /// Walk `[start, end)`. `false`: a bound is too long.
    pub fn begin(&mut self, start: &[u8], end: &[u8]) -> bool {
        self.cursor = 0;
        self.lo.set(start) && self.hi.set(end) && self.end.set(end)
    }

    /// The next scan: start, end and cursor.
    pub fn request(&self) -> (&[u8], &[u8], u64) {
        (self.lo.bytes(), self.hi.bytes(), self.cursor)
    }

    /// Everything below this key is done.
    pub fn done_below(&self) -> &[u8] {
        self.lo.bytes()
    }

    /// Judge the answer to [`request`](Self::request): the cursor it
    /// returned, how many records it holds, and `key(i)` their keys.
    pub fn on_page<'p>(
        &mut self,
        next_cursor: u64,
        count: usize,
        key: impl Fn(usize) -> &'p [u8],
    ) -> Page {
        if next_cursor == 0 {
            return Page::Whole;
        }
        if count == 0 {
            // One range of a split span, empty. Its successor is behind
            // the cursor.
            self.cursor = next_cursor;
            return Page::Again;
        }
        self.cursor = 0;
        if self.hi.len == self.lo.len + 1
            && self.hi.bytes().last() == Some(&0)
            && self.hi.bytes()[..self.lo.len] == *self.lo.bytes()
        {
            return Page::Whole; // room for one key, and here it is
        }
        // Stop before the middle key of the ones that came back: in
        // whatever order they did, at least that many are above it.
        let below = |k: &[u8]| (0..count).filter(|&i| key(i) < k).count();
        let mut middle = key(0);
        for i in 0..count {
            if below(key(i)) == count / 2 {
                middle = key(i);
            }
        }
        let narrowed = if middle == self.lo.bytes() {
            // Down to the first key alone, up to its immediate successor.
            let n = self.lo.len;
            self.hi.set(middle) && n < SPAN_KEY_MAX && {
                self.hi.buf[n] = 0;
                self.hi.len = n + 1;
                true
            }
        } else {
            self.hi.set(middle)
        };
        if narrowed {
            Page::Again
        } else {
            Page::Unusable
        }
    }

    /// `[lo, hi)` is dealt with. Whether anything is left to walk.
    pub fn advance(&mut self) -> bool {
        self.lo = self.hi;
        self.hi = self.end;
        self.cursor = 0;
        self.lo.bytes() < self.end.bytes()
    }
}
