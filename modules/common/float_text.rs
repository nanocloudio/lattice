//! Binary floating point as decimal text, exactly: the shortest decimal
//! that reads back as a value, the exact expansion a comparison needs, and
//! the value nearest a decimal. `core` formats and parses floats too, but
//! through formatting machinery a module image cannot carry.

use core::cmp::Ordering;

/// A finite nonzero binary64's exact decimal value in normal form into
/// `out`: `(negative, digit count, exponent)` with `value = 0.d1… ×
/// 10^exponent`. `None` past the buffer (it holds every binary64).
pub fn exact_f64(f: f64, out: &mut [u8; 800]) -> Option<(bool, usize, i32)> {
    let bits = f.to_bits();
    let neg = bits >> 63 != 0;
    let be = ((bits >> 52) & 0x7FF) as i32;
    let frac = bits & ((1u64 << 52) - 1);
    let (m, e2) = if be == 0 {
        (frac, -1074)
    } else {
        (frac | (1u64 << 52), be - 1075)
    };
    if m == 0 {
        return Some((false, 0, 0));
    }
    let (n, exp) = exact_binary(m, e2, out)?;
    Some((neg, n, exp))
}

/// `m × 2^e2` (m nonzero) exactly, in normal form into `out`: `(digit
/// count, exponent)` with `value = 0.d1… × 10^exponent`. `None` past the
/// buffer, which holds every binary64 and the midpoints between them.
fn exact_binary(mut m: u64, mut e2: i32, out: &mut [u8; 800]) -> Option<(usize, i32)> {
    while m & 1 == 0 {
        m >>= 1;
        e2 += 1;
    }
    // Little-endian decimal digits of m, then × 2^e2 or × 5^-e2.
    let mut w = [0u8; 800];
    let mut len = 0usize;
    while m > 0 {
        w[len] = (m % 10) as u8;
        m /= 10;
        len += 1;
    }
    // Many powers per pass: 2^29 and 5^13 keep `digit × factor + carry`
    // inside a u64.
    let (factor, step, mut times) = if e2 >= 0 {
        (2u64, 29, e2)
    } else {
        (5u64, 13, -e2)
    };
    while times > 0 {
        let k = times.min(step);
        times -= k;
        let mul = factor.pow(k as u32);
        let mut carry = 0u64;
        for d in w[..len].iter_mut() {
            let x = *d as u64 * mul + carry;
            *d = (x % 10) as u8;
            carry = x / 10;
        }
        while carry > 0 {
            *w.get_mut(len)? = (carry % 10) as u8;
            carry /= 10;
            len += 1;
        }
    }
    // The integer has `len` digits; × 10^min(e2, 0) places the point.
    let exp = len as i32 + if e2 < 0 { e2 } else { 0 };
    // Big-endian, trailing zeros dropped.
    let mut n = len;
    let mut lo = 0usize;
    while lo < len && w[lo] == 0 {
        lo += 1;
    }
    n -= lo;
    for (i, x) in out[..n].iter_mut().enumerate() {
        *x = w[len - 1 - i];
    }
    Some((n, exp))
}

/// Significant digits that always suffice for a binary64 to read back
/// as itself.
pub const SHORTEST_DIGITS: usize = 17;

/// The shortest decimal that reads back as `f` under round-to-nearest-
/// even — the digits a JSON or JavaScript rendering of a double shows —
/// in normal form into `out`: `(negative, digit count, exponent)` with
/// `value = 0.d1… × 10^exponent`; zero has no digits. `None` for NaN and
/// the infinities, which no decimal names.
pub fn shortest_f64(f: f64, out: &mut [u8; SHORTEST_DIGITS]) -> Option<(bool, usize, i32)> {
    if !f.is_finite() {
        return None;
    }
    let bits = f.to_bits();
    let be = ((bits >> 52) & 0x7FF) as i32;
    let frac = bits & ((1u64 << 52) - 1);
    let (m, e2) = if be == 0 {
        (frac, -1074)
    } else {
        (frac | (1u64 << 52), be - 1075)
    };
    let (n, exp) = shortest(m, e2, frac == 0 && be > 1, out)?;
    Some((bits >> 63 != 0, n, exp))
}

/// [`shortest_f64`] for a binary32: the digits that read back as it as a
/// binary32, not those of the binary64 it widens to.
pub fn shortest_f32(f: f32, out: &mut [u8; SHORTEST_DIGITS]) -> Option<(bool, usize, i32)> {
    if !f.is_finite() {
        return None;
    }
    let bits = f.to_bits();
    let be = ((bits >> 23) & 0xFF) as i32;
    let frac = u64::from(bits & ((1u32 << 23) - 1));
    let (m, e2) = if be == 0 {
        (frac, -149)
    } else {
        (frac | (1u64 << 23), be - 150)
    };
    let (n, exp) = shortest(m, e2, frac == 0 && be > 1, out)?;
    Some((bits >> 31 != 0, n, exp))
}

/// The shortest decimal naming `m × 2^e2` among its format's values;
/// `narrow` when its lower neighbour is half as far as its upper one (it
/// is a power of two).
///
/// Exact: the rounding interval (the midpoints to the neighbours,
/// included when the significand is even) is expanded exactly, and at
/// each length the two candidates bracketing the value are tested against
/// it; when both lie inside, the nearer one (the even one on a tie) wins.
fn shortest(
    m: u64,
    e2: i32,
    narrow: bool,
    out: &mut [u8; SHORTEST_DIGITS],
) -> Option<(usize, i32)> {
    if m == 0 {
        return Some((0, 0));
    }
    let mut x = [0u8; 800];
    let (xn, xe) = exact_binary(m, e2, &mut x)?;
    let mut hi = [0u8; 800];
    let (hn, he) = exact_binary(2 * m + 1, e2 - 1, &mut hi)?;
    let mut lo = [0u8; 800];
    let (ln, le) = if narrow {
        exact_binary(4 * m - 1, e2 - 2, &mut lo)?
    } else {
        exact_binary(2 * m - 1, e2 - 1, &mut lo)?
    };
    let closed = m & 1 == 0;
    let inside = |d: &[u8], e: i32| {
        let above = cmp_digits(&lo[..ln], le, d, e);
        let below = cmp_digits(d, e, &hi[..hn], he);
        if closed {
            above != Ordering::Greater && below != Ordering::Greater
        } else {
            above == Ordering::Less && below == Ordering::Less
        }
    };
    for k in 1..=SHORTEST_DIGITS {
        // The candidate below f: its first k digits.
        let fk = k.min(xn);
        let mut down = [0u8; SHORTEST_DIGITS];
        down[..fk].copy_from_slice(&x[..fk]);
        let dn = trim_digits(&down, fk);
        if fk == xn {
            // f itself has k digits.
            out[..dn].copy_from_slice(&down[..dn]);
            return Some((dn, xe));
        }
        // The candidate above: one more in the k-th digit.
        let mut up = down;
        let mut ue = xe;
        let mut at = k;
        let un = loop {
            if at == 0 {
                // 99…9 + 1: a single 1, a decade up.
                up[0] = 1;
                ue += 1;
                break 1;
            }
            at -= 1;
            if up[at] < 9 {
                up[at] += 1;
                break at + 1;
            }
            up[at] = 0;
        };
        let din = dn > 0 && inside(&down[..dn], xe);
        let uin = inside(&up[..un], ue);
        let pick_up = match (din, uin) {
            (false, false) => continue,
            (true, false) => false,
            (false, true) => true,
            // Both read back as f: the nearer, by the digits past k.
            (true, true) => match x[k].cmp(&5) {
                Ordering::Greater => true,
                Ordering::Less => false,
                Ordering::Equal if xn > k + 1 => true,
                Ordering::Equal => down[k - 1] & 1 == 1,
            },
        };
        let (d, n, e) = if pick_up {
            (&up, un, ue)
        } else {
            (&down, dn, xe)
        };
        out[..n].copy_from_slice(&d[..n]);
        return Some((n, e));
    }
    None
}

/// `digits[..n]` without its trailing zeros: the new count.
fn trim_digits(digits: &[u8], mut n: usize) -> usize {
    while n > 0 && digits[n - 1] == 0 {
        n -= 1;
    }
    n
}

/// Two positive decimals in normal form (`0.d1… × 10^e`, d1 ≠ 0, no
/// trailing zeros), compared.
pub fn cmp_digits(a: &[u8], ae: i32, b: &[u8], be: i32) -> Ordering {
    ae.cmp(&be).then_with(|| a.cmp(b))
}

/// 10^0 ..= 10^22, each exact in a binary64.
const POW10: [f64; 23] = {
    let mut t = [1.0f64; 23];
    let mut i = 1;
    while i < 23 {
        t[i] = t[i - 1] * 10.0;
        i += 1;
    }
    t
};

/// The binary64 nearest `±0.d… × 10^exp` (round half to even), found
/// exactly: from an estimate, step toward the value until it lies in the
/// candidate's rounding interval. `more` says nonzero digits follow `d`
/// (the value lies strictly above the digits' magnitude).
pub fn nearest_f64(neg: bool, d: &[u8], exp: i32, more: bool) -> Option<f64> {
    // An estimate from the first 19 digits.
    let used = d.len().min(19);
    let mut m: u64 = 0;
    for &x in d.get(..used)? {
        m = m * 10 + x as u64;
    }
    // Scaled by exact powers of ten (10^22 is the largest a binary64
    // holds exactly), in steps, so the estimate neither overflows nor
    // underflows on the way.
    let mut f = m as f64;
    let mut e = exp - used as i32;
    while e > 0 && f.is_finite() {
        let k = e.min(22);
        f *= POW10[k as usize];
        e -= k;
    }
    while e < 0 && f != 0.0 {
        let k = (-e).min(22);
        f /= POW10[k as usize];
        e += k;
    }
    if !f.is_finite() {
        f = f64::MAX;
    }
    if f == 0.0 {
        f = f64::from_bits(1);
    }
    // Compare |value| with a candidate's interval, in exact decimals.
    let place = |f: f64| -> Option<Ordering> {
        if f == 0.0 {
            return Some(Ordering::Greater);
        }
        let bits = f.to_bits() & !(1 << 63);
        let be = ((bits >> 52) & 0x7FF) as i32;
        let frac = bits & ((1u64 << 52) - 1);
        let (m, e2) = if be == 0 {
            (frac, -1074)
        } else {
            (frac | (1u64 << 52), be - 1075)
        };
        let mut lo = [0u8; 800];
        let mut hi = [0u8; 800];
        let (hn, he) = exact_binary(2 * m + 1, e2 - 1, &mut hi)?;
        let (ln, le) = if frac == 0 && be > 1 {
            exact_binary(4 * m - 1, e2 - 2, &mut lo)?
        } else {
            exact_binary(2 * m - 1, e2 - 1, &mut lo)?
        };
        let closed = m & 1 == 0;
        // The value against a bound: its digits, then `more`.
        let vs = |b: &[u8], be: i32| -> Ordering {
            match cmp_digits(d, exp, b, be) {
                // Equal digits: the value is above when more follow.
                Ordering::Equal if more => Ordering::Greater,
                o => o,
            }
        };
        let below = vs(&lo[..ln], le);
        let above = vs(&hi[..hn], he);
        Some(
            if below == Ordering::Less || (below == Ordering::Equal && !closed) {
                Ordering::Less
            } else if above == Ordering::Greater || (above == Ordering::Equal && !closed) {
                Ordering::Greater
            } else {
                Ordering::Equal
            },
        )
    };
    for _ in 0..4096 {
        match place(f)? {
            Ordering::Equal => return Some(if neg { -f } else { f }),
            Ordering::Less => f = f.next_down(),
            Ordering::Greater => {
                if f == f64::MAX {
                    return Some(if neg {
                        f64::NEG_INFINITY
                    } else {
                        f64::INFINITY
                    });
                }
                f = f.next_up()
            }
        }
        if f <= 0.0 {
            return Some(if neg { -0.0 } else { 0.0 });
        }
    }
    None
}

/// The longest text [`f64_text`] writes: a sign, `0.00000` and
/// [`SHORTEST_DIGITS`] digits.
pub const FLOAT_TEXT: usize = 25;

/// The shortest decimal that reads back as `f`, spelled as JavaScript
/// spells a number: plain between 1e-6 and 1e21, else with an exponent.
/// `None` for NaN and the infinities, whose names are a dialect's.
pub fn f64_text(f: f64, out: &mut [u8]) -> Option<usize> {
    let mut d = [0u8; SHORTEST_DIGITS];
    let (neg, n, exp) = shortest_f64(f, &mut d)?;
    spell(neg, &d[..n], exp, out)
}

/// [`f64_text`] for a binary32.
pub fn f32_text(f: f32, out: &mut [u8]) -> Option<usize> {
    let mut d = [0u8; SHORTEST_DIGITS];
    let (neg, n, exp) = shortest_f32(f, &mut d)?;
    spell(neg, &d[..n], exp, out)
}

fn spell(neg: bool, d: &[u8], exp: i32, out: &mut [u8]) -> Option<usize> {
    let mut at = 0usize;
    let mut put = |b: u8| -> Option<()> {
        *out.get_mut(at)? = b;
        at += 1;
        Some(())
    };
    let k = d.len() as i32;
    if neg {
        put(b'-')?;
    }
    if k == 0 {
        put(b'0')?;
    } else if 0 < exp && exp <= 21 {
        for i in 0..k.max(exp) {
            if i == exp {
                put(b'.')?;
            }
            put(b'0' + d.get(i as usize).copied().unwrap_or(0))?;
        }
    } else if -6 < exp && exp <= 0 {
        put(b'0')?;
        put(b'.')?;
        for _ in 0..-exp {
            put(b'0')?;
        }
        for &x in d {
            put(b'0' + x)?;
        }
    } else {
        for (i, &x) in d.iter().enumerate() {
            if i == 1 {
                put(b'.')?;
            }
            put(b'0' + x)?;
        }
        let e = exp - 1;
        put(b'e')?;
        put(if e < 0 { b'-' } else { b'+' })?;
        let e = e.unsigned_abs();
        if e >= 100 {
            put(b'0' + (e / 100) as u8)?;
        }
        if e >= 10 {
            put(b'0' + (e / 10 % 10) as u8)?;
        }
        put(b'0' + (e % 10) as u8)?;
    }
    Some(at)
}

/// Digits read of a decimal literal. No midpoint between two binary64
/// values has more, so what follows only says which side of one it is on.
const LITERAL_DIGITS: usize = 800;

/// The binary64 nearest a plain decimal, `[-]digits[.digits]`.
pub fn parse_decimal(text: &[u8]) -> Option<f64> {
    let (neg, rest) = match text.first()? {
        b'-' => (true, &text[1..]),
        _ => (false, text),
    };
    let mut d = [0u8; LITERAL_DIGITS];
    let mut n = 0usize;
    let mut exp = 0i32;
    let mut more = false;
    let mut point = false;
    let mut any = false;
    for &c in rest {
        if c == b'.' && !point {
            point = true;
            continue;
        }
        if !c.is_ascii_digit() {
            return None;
        }
        any = true;
        let significant = n > 0 || c != b'0';
        if significant && !point {
            exp += 1;
        } else if !significant && point {
            exp -= 1;
        }
        if significant {
            match d.get_mut(n) {
                Some(x) => {
                    *x = c - b'0';
                    n += 1;
                }
                None => more |= c != b'0',
            }
        }
    }
    if !any {
        return None;
    }
    let n = trim_digits(&d, n);
    if n == 0 {
        return Some(if neg { -0.0 } else { 0.0 });
    }
    nearest_f64(neg, &d[..n], exp, more)
}
