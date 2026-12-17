//! Per-tenant admission: a token bucket each, counted by what is spent.
//!
//! A tenant may make `rate` requests a second, and `burst` at once. What it
//! has spent drains away at its rate, so a bucket nothing is spent of says
//! nothing, and is another tenant's to take: the table holds the tenants
//! that are spending, not every tenant there is.
//!
//! Mounted by `kv_request_router`, which asks for each request it takes.
//! Plain data: all zero is no limit and nothing spent.

/// Tenants spending at once. One more is refused until another's spending
/// has drained.
pub const MAX_TENANTS: usize = 64;

/// One request, in the unit spending is counted in: a thousandth, so that a
/// rate per second drains exactly by the millisecond.
const REQUEST: u64 = 1000;

#[derive(Clone, Copy)]
struct Bucket {
    tenant: u32,
    /// Spent and not drained, as of `at_ms`.
    spent: u64,
    at_ms: u64,
}

impl Bucket {
    fn spent_at(&self, now_ms: u64, rate: u64) -> u64 {
        let drained = now_ms.saturating_sub(self.at_ms).saturating_mul(rate);
        self.spent.saturating_sub(drained)
    }
}

pub struct Quota {
    /// Requests a second each tenant may make (0: no limit).
    pub rate: u32,
    /// Requests it may make at once (0: as many as in a second).
    pub burst: u32,
    buckets: [Bucket; MAX_TENANTS],
}

impl Quota {
    /// Whether `tenant` may make a request now, which is then spent.
    pub fn admit(&mut self, tenant: u32, now_ms: u64) -> bool {
        if self.rate == 0 {
            return true;
        }
        let rate = u64::from(self.rate);
        let most = if self.burst == 0 {
            rate
        } else {
            u64::from(self.burst)
        } * REQUEST;
        let (mut own, mut idle) = (None, None);
        for b in &mut self.buckets {
            if b.spent_at(now_ms, rate) == 0 {
                idle = idle.or(Some(b));
            } else if b.tenant == tenant {
                own = Some(b);
                break;
            }
        }
        let Some(b) = own.or(idle) else {
            return false;
        };
        let spent = b.spent_at(now_ms, rate) + REQUEST;
        if spent > most {
            return false;
        }
        *b = Bucket {
            tenant,
            spent,
            at_ms: now_ms,
        };
        true
    }
}
