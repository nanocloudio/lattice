//! Redis's glob patterns: `PSUBSCRIBE`'s channels, and the keys `KEYS` and
//! `SCAN … MATCH` answer.

/// Redis-style glob match: `*` (any run), `?` (one byte), `[…]` class
/// (with `^` negation and `a-z` ranges), `\` escape. Byte-oriented,
/// zero-alloc, matching redis `stringmatchlen`.
pub fn glob_match(pattern: &[u8], s: &[u8]) -> bool {
    glob_at(pattern, 0, s, 0)
}

/// Match with one resume point: after a mismatch the last `*` takes one
/// byte more. An earlier star never needs revisiting (what the later one
/// can absorb covers it), so the work is at most pattern times subject.
fn glob_at(p: &[u8], mut pi: usize, s: &[u8], mut si: usize) -> bool {
    let mut star: Option<(usize, usize)> = None;
    loop {
        if pi < p.len() && p[pi] == b'*' {
            pi += 1;
            star = Some((pi, si));
            continue;
        }
        let stepped = if pi < p.len() && si < s.len() {
            match_one(p, pi, s[si])
        } else {
            None
        };
        if let Some(next) = stepped {
            pi = next;
            si += 1;
            continue;
        }
        if pi >= p.len() && si >= s.len() {
            return true;
        }
        let Some((after, at)) = star else {
            return false;
        };
        if at >= s.len() {
            return false;
        }
        star = Some((after, at + 1));
        pi = after;
        si = at + 1;
    }
}

/// Whether the pattern element at `pi` (never a `*`) takes the byte `c`:
/// the index past the element when it does.
fn match_one(p: &[u8], mut pi: usize, c: u8) -> Option<usize> {
    match p[pi] {
        b'?' => Some(pi + 1),
        b'[' => {
            pi += 1;
            let negate = pi < p.len() && p[pi] == b'^';
            if negate {
                pi += 1;
            }
            let mut matched = false;
            while pi < p.len() && p[pi] != b']' {
                if p[pi] == b'\\' && pi + 1 < p.len() {
                    matched |= p[pi + 1] == c;
                    pi += 2;
                } else if pi + 2 < p.len() && p[pi + 1] == b'-' && p[pi + 2] != b']' {
                    let (lo, hi) = (p[pi].min(p[pi + 2]), p[pi].max(p[pi + 2]));
                    matched |= c >= lo && c <= hi;
                    pi += 3;
                } else {
                    matched |= p[pi] == c;
                    pi += 1;
                }
            }
            if pi < p.len() {
                pi += 1; // the closing ']'
            }
            (matched != negate).then_some(pi)
        }
        b'\\' if pi + 1 < p.len() => (p[pi + 1] == c).then_some(pi + 2),
        b => (b == c).then_some(pi + 1),
    }
}
