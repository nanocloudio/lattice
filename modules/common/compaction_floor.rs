//! Per-kpg retention floors: the ones told to the substrate, and the MVCC
//! GC floor decision machine.
//!
//! Dual-target: PIC `compaction_coordinator` mounts this; host tests
//! run it under `cargo test`.
//!
//! # Two floors, one file, different rules
//!
//! The first half ([`FloorTable`]) is what `durability` is told: for each
//! kpg the lowest of the floors its sources declared and of its committed
//! GC floor, sent when it moves and again within every republish period,
//! and released when the last of them is gone.
//!
//! The second half ([`ClaimTable`]) is the MVCC GC floor, and it is a
//! different kind of object because reclaiming history cannot be
//! undone. The compaction coordinator collects source-fenced claims,
//! calculates a candidate floor, **proposes the durable floor
//! transition, and only then is physical reclamation scheduled. Missing
//! or stale claim sources block unsafe advancement.**
//!
//! Three rules follow, and this file makes all three executable:
//!
//! 1. **The floor is never advanced locally.** [`ClaimTable::
//!    plan_propose`] produces a record to propose; only [`ClaimTable::
//!    observe_committed_floor`] moves `committed_floor`. A caller that
//!    reclaims on the strength of a proposal has broken the floor
//!    contract, and no method here returns anything that would let it.
//! 2. **Fail closed on a missing or stale claim.** A required source
//!    that has never spoken, or whose claim is past its expiry, yields
//!    [`FloorBlocked`], not "claims nothing, advance freely". Silence
//!    is the dangerous case: a crashed watch worker looks exactly like
//!    a watch worker with no cursors to protect, and only one of those
//!    is safe.
//! 3. **Every number is a revision of the kpg's store.** The candidate
//!    never passes the active-read claim, the revision the state worker
//!    says it needs no history below, and the operator's window is counted
//!    back from that claim. The timestamp allocator's position is another
//!    clock and has no part in it.

pub const MAX_SOURCES: usize = 4;
pub const MAX_KPG: usize = 32;

/// The floor that asks for nothing. Told to `durability`, it frees the
/// kpg's slot there.
pub const FLOOR_RELEASE: u64 = u64::MAX;

/// How often a floor is told again, moved or not. `durability` allows
/// 5,000 ms between two; a late step or a refused write must not pass it.
pub const REPUBLISH_MS: u64 = 4_000;

#[repr(C)]
#[derive(Clone, Copy)]
struct KpgFloor {
    /// What each source declared; [`FLOOR_RELEASE`] for nothing.
    sources: [u64; MAX_SOURCES],
    /// The committed GC floor; [`FLOOR_RELEASE`] while there is none.
    committed: u64,
    /// The floor last told, and when it is due again.
    told: u64,
    due_ms: u64,
    kpg_id: u16,
    used: bool,
}

impl KpgFloor {
    const EMPTY: Self = Self {
        sources: [FLOOR_RELEASE; MAX_SOURCES],
        committed: FLOOR_RELEASE,
        told: 0,
        due_ms: 0,
        kpg_id: 0,
        used: false,
    };

    fn floor(&self) -> u64 {
        self.sources.iter().fold(self.committed, |m, &f| m.min(f))
    }
}

/// The floors told to `durability`, one per kpg.
#[repr(C)]
pub struct FloorTable {
    slots: [KpgFloor; MAX_KPG],
}

impl Default for FloorTable {
    fn default() -> Self {
        Self::new()
    }
}

impl FloorTable {
    pub const fn new() -> Self {
        Self {
            slots: [KpgFloor::EMPTY; MAX_KPG],
        }
    }

    fn slot(&mut self, kpg_id: u16) -> Option<&mut KpgFloor> {
        let at = self
            .slots
            .iter()
            .position(|s| s.used && s.kpg_id == kpg_id)
            .or_else(|| self.slots.iter().position(|s| !s.used))?;
        let s = self.slots.get_mut(at)?;
        if !s.used {
            *s = KpgFloor {
                kpg_id,
                used: true,
                ..KpgFloor::EMPTY
            };
        }
        Some(s)
    }

    /// `source` needs `kpg_id` kept from `floor` on, or ([`FLOOR_RELEASE`])
    /// no longer needs it. `false`: an unknown source, or no room for
    /// another kpg.
    pub fn declare(&mut self, source: u8, kpg_id: u16, floor: u64) -> bool {
        usize::from(source) < MAX_SOURCES
            && self
                .slot(kpg_id)
                .and_then(|s| s.sources.get_mut(usize::from(source)))
                .map(|f| *f = floor)
                .is_some()
    }

    /// `kpg_id`'s committed GC floor.
    pub fn commit(&mut self, kpg_id: u16, floor: u64) -> bool {
        self.slot(kpg_id).map(|s| s.committed = floor).is_some()
    }

    /// The next `(kpg, floor)` to tell: one that moved, or is due again.
    /// Stays due until [`told`](Self::told).
    pub fn due(&mut self, now_ms: u64) -> Option<(u16, u64)> {
        for s in self.slots.iter_mut().filter(|s| s.used) {
            let floor = s.floor();
            if floor == FLOOR_RELEASE && s.told == FLOOR_RELEASE {
                // Released, and told so.
                *s = KpgFloor::EMPTY;
            } else if floor != s.told || now_ms >= s.due_ms {
                return Some((s.kpg_id, floor));
            }
        }
        None
    }

    /// `(kpg_id, floor)` is on its way.
    pub fn told(&mut self, kpg_id: u16, floor: u64, now_ms: u64) {
        if let Some(s) = self.slots.iter_mut().find(|s| s.used && s.kpg_id == kpg_id) {
            s.told = floor;
            s.due_ms = now_ms.saturating_add(REPUBLISH_MS);
        }
    }
}

// ── MVCC GC floor: claims, records, and the decision machine ─────────

/// Version of the [`RetentionClaim`] wire encoding. Bump on ANY layout
/// change; decoders fail closed on an unknown version.
pub const GC_CLAIM_VERSION: u16 = 1;
/// Fixed wire length of one encoded [`RetentionClaim`].
pub const GC_CLAIM_WIRE_LEN: usize = 40;

/// Version of the [`GcFloorRecord`] wire encoding.
pub const GC_FLOOR_VERSION: u16 = 1;
/// Fixed wire length of one encoded [`GcFloorRecord`].
pub const GC_FLOOR_WIRE_LEN: usize = 24;

// ── Claim sources (the full claim set's single-range subset) ─────────
//
// Of the seven claim categories, this file implements the two
// that exist today and RESERVES the slots for the rest, so adding one
// later is a mask bit and a producer — not a re-layout. The slot index
// IS the wire `source` byte; never renumber.

/// Reads in flight and unresolved intents: the oldest revision any
/// active reader on this range still needs. Required.
pub const CLAIM_SOURCE_ACTIVE_READ: u8 = 0;
/// Configured operator retention / legal hold
/// ([`ClaimTable::claim_operator`]). Required — an operator floor of 0 is a
/// real, expressible answer ("retain everything"), so its ABSENCE must
/// never be read as that.
pub const CLAIM_SOURCE_OPERATOR: u8 = 1;
/// Watch and change-feed cursors. Reserved — the watch registry
/// produces it when it supports resume-from-history.
pub const CLAIM_SOURCE_WATCH: u8 = 2;
/// Backups, restores and application snapshots still eligible for
/// restore. Reserved.
pub const CLAIM_SOURCE_BACKUP: u8 = 3;

/// Bit set of sources that MUST have a fresh claim before the floor may
/// advance. Everything not in the mask is optional: if it speaks its
/// claim counts, and if it is silent it is genuinely absent from the
/// deployment rather than merely quiet.
pub const fn source_bit(source: u8) -> u8 {
    1u8 << source
}

/// Default required set: the two sources that exist in slice B.
pub const DEFAULT_REQUIRED_SOURCES: u8 =
    source_bit(CLAIM_SOURCE_ACTIVE_READ) | source_bit(CLAIM_SOURCE_OPERATOR);

/// One fenced retention claim (`MSG_RETENTION_CLAIM`).
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetentionClaim {
    pub kpg_id: u16,
    pub source: u8,
    /// Holder identity within `source`. A source aggregates its own
    /// holders and republishes one claim; `claim_id` changing means a
    /// new holder took over and the `seq` monotonicity restarts.
    pub claim_id: u64,
    /// Oldest revision this source still needs retained.
    pub floor_revision: u64,
    /// Freshness bound, unix ms. `0` = never expires (a static
    /// operator floor). Non-zero and passed ⇒ the claim is STALE and
    /// blocks advancement.
    pub expiry_unix_ms: u64,
    /// Monotone within one `claim_id`; an older `seq` is dropped so a
    /// reordered or replayed frame cannot walk a claim backwards.
    pub seq: u32,
}

impl RetentionClaim {
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        if out.len() < GC_CLAIM_WIRE_LEN {
            return None;
        }
        out[0..2].copy_from_slice(&GC_CLAIM_VERSION.to_le_bytes());
        out[2..4].copy_from_slice(&((GC_CLAIM_WIRE_LEN - 4) as u16).to_le_bytes());
        out[4..6].copy_from_slice(&self.kpg_id.to_le_bytes());
        out[6] = self.source;
        out[7] = 0;
        out[8..16].copy_from_slice(&self.claim_id.to_le_bytes());
        out[16..24].copy_from_slice(&self.floor_revision.to_le_bytes());
        out[24..32].copy_from_slice(&self.expiry_unix_ms.to_le_bytes());
        out[32..36].copy_from_slice(&self.seq.to_le_bytes());
        out[36..40].copy_from_slice(&0u32.to_le_bytes());
        Some(GC_CLAIM_WIRE_LEN)
    }

    /// Parse exactly one claim. Fails closed on any other length, an
    /// unknown version, a declared length that disagrees with the fixed
    /// layout, or a source outside the slot table.
    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() != GC_CLAIM_WIRE_LEN {
            return None;
        }
        if u16::from_le_bytes([src[0], src[1]]) != GC_CLAIM_VERSION {
            return None;
        }
        if u16::from_le_bytes([src[2], src[3]]) as usize != GC_CLAIM_WIRE_LEN - 4 {
            return None;
        }
        let source = src[6];
        if source as usize >= MAX_SOURCES {
            return None;
        }
        Some(Self {
            kpg_id: u16::from_le_bytes([src[4], src[5]]),
            source,
            claim_id: u64::from_le_bytes([
                src[8], src[9], src[10], src[11], src[12], src[13], src[14], src[15],
            ]),
            floor_revision: u64::from_le_bytes([
                src[16], src[17], src[18], src[19], src[20], src[21], src[22], src[23],
            ]),
            expiry_unix_ms: u64::from_le_bytes([
                src[24], src[25], src[26], src[27], src[28], src[29], src[30], src[31],
            ]),
            seq: u32::from_le_bytes([src[32], src[33], src[34], src[35]]),
        })
    }
}

/// The replicated GC floor record, identical on the propose
/// (`MSG_GC_FLOOR_PROPOSE`) and committed (`MSG_GC_FLOOR_COMMITTED`)
/// paths.
///
/// Wire layout (`GC_FLOOR_VERSION` 1, all integers LE):
///
/// ```text
/// [version:u16][payload_len:u16]     // 0..2, 2..4   payload_len = 20
/// [kpg_id:u16][rsvd:u16]             // 4..8
/// [floor_revision:u64]               // 8..16
/// [proposer_id:u32]                  // 16..20
/// [claim_generation:u32]             // 20..24
/// ```
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GcFloorRecord {
    pub kpg_id: u16,
    pub floor_revision: u64,
    pub proposer_id: u32,
    /// Bumped by the proposer on every distinct proposal, so a stale
    /// committed record from a superseded proposal is identifiable.
    pub claim_generation: u32,
}

impl GcFloorRecord {
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        if out.len() < GC_FLOOR_WIRE_LEN {
            return None;
        }
        out[0..2].copy_from_slice(&GC_FLOOR_VERSION.to_le_bytes());
        out[2..4].copy_from_slice(&((GC_FLOOR_WIRE_LEN - 4) as u16).to_le_bytes());
        out[4..6].copy_from_slice(&self.kpg_id.to_le_bytes());
        out[6..8].copy_from_slice(&0u16.to_le_bytes());
        out[8..16].copy_from_slice(&self.floor_revision.to_le_bytes());
        out[16..20].copy_from_slice(&self.proposer_id.to_le_bytes());
        out[20..24].copy_from_slice(&self.claim_generation.to_le_bytes());
        Some(GC_FLOOR_WIRE_LEN)
    }

    /// Parse exactly one record. Fails closed on any other length, an
    /// unknown version or a disagreeing declared length.
    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() != GC_FLOOR_WIRE_LEN {
            return None;
        }
        if u16::from_le_bytes([src[0], src[1]]) != GC_FLOOR_VERSION {
            return None;
        }
        if u16::from_le_bytes([src[2], src[3]]) as usize != GC_FLOOR_WIRE_LEN - 4 {
            return None;
        }
        Some(Self {
            kpg_id: u16::from_le_bytes([src[4], src[5]]),
            floor_revision: u64::from_le_bytes([
                src[8], src[9], src[10], src[11], src[12], src[13], src[14], src[15],
            ]),
            proposer_id: u32::from_le_bytes([src[16], src[17], src[18], src[19]]),
            claim_generation: u32::from_le_bytes([src[20], src[21], src[22], src[23]]),
        })
    }
}

/// Why a floor advance could not be computed. Every variant is a
/// refusal to advance; there is no variant that means "advance
/// anyway". A caller that receives one holds the floor where it is,
/// which is always safe — history is merely retained longer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FloorBlocked {
    /// No claim table entry for this kpg yet.
    UnknownKpg,
    /// A REQUIRED source has never published a claim. Fail closed:
    /// silence is indistinguishable from a crashed holder.
    SourceMissing { source: u8 },
    /// A REQUIRED source's claim is past its expiry. Same reasoning —
    /// a stale claim proves the holder stopped reporting, not that it
    /// stopped needing history.
    SourceStale { source: u8 },
    /// The candidate does not move the floor forward. Not an error —
    /// just nothing to propose.
    NoAdvance { candidate: u64, committed: u64 },
    /// A proposal for this kpg is already outstanding: one at a time,
    /// until its record comes back or [`PROPOSE_AGAIN_MS`] has passed.
    ProposalOutstanding,
}

/// How long a proposal is waited for before the floor is proposed anew.
/// One refused by consensus, or lost with a leader, comes back as nothing;
/// two that both commit are one floor, since floors only rise.
pub const PROPOSE_AGAIN_MS: u64 = 10_000;

/// One source's slot in a kpg's claim set.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct ClaimSlot {
    pub claim_id: u64,
    pub floor_revision: u64,
    pub expiry_unix_ms: u64,
    pub seq: u32,
    pub present: bool,
    pub _pad: [u8; 3],
}

impl ClaimSlot {
    pub const fn empty() -> Self {
        Self {
            claim_id: 0,
            floor_revision: 0,
            expiry_unix_ms: 0,
            seq: 0,
            present: false,
            _pad: [0; 3],
        }
    }

    /// A claim with a non-zero expiry that `now_ms` has reached is
    /// stale. Freshness only; never an ordering input.
    pub fn is_stale(&self, now_ms: u64) -> bool {
        self.expiry_unix_ms != 0 && now_ms >= self.expiry_unix_ms
    }
}

/// Per-kpg claim set plus the floor decision state.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct KpgClaims {
    pub kpg_id: u16,
    pub seen: bool,
    pub awaiting_commit: bool,
    pub claim_generation: u32,
    /// The floor last observed as COMMITTED. The only value a caller
    /// may reclaim behind.
    pub committed_floor: u64,
    /// The floor of the outstanding proposal, if any. Grants nothing.
    pub proposed_floor: u64,
    pub proposed_at_ms: u64,
    pub slots: [ClaimSlot; MAX_SOURCES],
}

impl KpgClaims {
    pub const fn empty() -> Self {
        Self {
            kpg_id: 0,
            seen: false,
            awaiting_commit: false,
            claim_generation: 0,
            committed_floor: 0,
            proposed_floor: 0,
            proposed_at_ms: 0,
            slots: [ClaimSlot::empty(); MAX_SOURCES],
        }
    }
}

/// The GC floor decision machine for up to [`MAX_KPG`] ranges.
#[repr(C)]
pub struct ClaimTable {
    pub entries: [KpgClaims; MAX_KPG],
    pub len: u16,
    /// Bit set of sources that must be fresh — see [`source_bit`].
    pub required_sources: u8,
}

impl ClaimTable {
    pub fn init(&mut self, required_sources: u8) {
        let mut i = 0;
        while i < MAX_KPG {
            self.entries[i] = KpgClaims::empty();
            i += 1;
        }
        self.len = 0;
        self.required_sources = required_sources;
    }

    fn find(&self, kpg_id: u16) -> Option<usize> {
        let len = self.len as usize;
        let mut i = 0;
        while i < len {
            if self.entries[i].kpg_id == kpg_id {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    fn find_or_alloc(&mut self, kpg_id: u16) -> Option<usize> {
        if let Some(i) = self.find(kpg_id) {
            return Some(i);
        }
        let len = self.len as usize;
        if len >= MAX_KPG {
            return None;
        }
        self.entries[len] = KpgClaims::empty();
        self.entries[len].kpg_id = kpg_id;
        self.entries[len].seen = true;
        self.len += 1;
        Some(len)
    }

    /// Restate the operator's claim on every kpg: the last `retain`
    /// revisions below its active-read claim, all of them for `u32::MAX`.
    /// A kpg with no active-read claim gets none and stays blocked.
    pub fn claim_operator(&mut self, retain: u32) {
        let used = usize::from(self.len);
        for e in self.entries.iter_mut().take(used) {
            let active = e.slots[usize::from(CLAIM_SOURCE_ACTIVE_READ)];
            if !active.present {
                continue;
            }
            e.slots[usize::from(CLAIM_SOURCE_OPERATOR)] = ClaimSlot {
                floor_revision: match retain {
                    u32::MAX => 0,
                    n => active.floor_revision.saturating_sub(u64::from(n)),
                },
                present: true,
                ..ClaimSlot::empty()
            };
        }
    }

    /// Record one claim. Returns `false` when the claim is dropped:
    /// an unknown source, a full table, or a `seq` that does not move
    /// forward within the same `claim_id` (a replayed or reordered
    /// frame must not walk a claim backwards).
    pub fn observe_claim(&mut self, claim: &RetentionClaim) -> bool {
        let src = claim.source as usize;
        if src >= MAX_SOURCES {
            return false;
        }
        let Some(idx) = self.find_or_alloc(claim.kpg_id) else {
            return false;
        };
        let slot = &mut self.entries[idx].slots[src];
        if slot.present && slot.claim_id == claim.claim_id && claim.seq < slot.seq {
            return false;
        }
        slot.present = true;
        slot.claim_id = claim.claim_id;
        slot.floor_revision = claim.floor_revision;
        slot.expiry_unix_ms = claim.expiry_unix_ms;
        slot.seq = claim.seq;
        true
    }

    /// The floor the claims would permit, or why they permit nothing.
    ///
    /// The active-read claim is needed whatever the required set says: it
    /// is the one that names a revision of the store, and so the ceiling
    /// of the rest, any of which may ask for nothing (`u64::MAX`).
    pub fn candidate_floor(&self, kpg_id: u16, now_ms: u64) -> Result<u64, FloorBlocked> {
        let Some(idx) = self.find(kpg_id) else {
            return Err(FloorBlocked::UnknownKpg);
        };
        let e = &self.entries[idx];
        let required = self.required_sources | source_bit(CLAIM_SOURCE_ACTIVE_READ);
        let mut s = 0usize;
        while s < MAX_SOURCES {
            if required & source_bit(s as u8) != 0 {
                let slot = &e.slots[s];
                if !slot.present {
                    return Err(FloorBlocked::SourceMissing { source: s as u8 });
                }
                if slot.is_stale(now_ms) {
                    return Err(FloorBlocked::SourceStale { source: s as u8 });
                }
            }
            s += 1;
        }
        // Min over every claim that is present. A source that has gone stale
        // still constrains us to whatever it last asked for: dropping a
        // stale claim's floor would make staleness *raise* the floor.
        let candidate = e
            .slots
            .iter()
            .filter(|s| s.present)
            .fold(u64::MAX, |m, s| m.min(s.floor_revision));
        if candidate <= e.committed_floor {
            return Err(FloorBlocked::NoAdvance {
                candidate,
                committed: e.committed_floor,
            });
        }
        Ok(candidate)
    }

    /// Build the record to PROPOSE. Marks the kpg `awaiting_commit`;
    /// the returned record is deliberately NOT applied to
    /// `committed_floor` — only [`observe_committed_floor`](Self::
    /// observe_committed_floor) does that, and only when consensus
    /// hands the record back.
    pub fn plan_propose(
        &mut self,
        kpg_id: u16,
        now_ms: u64,
        proposer_id: u32,
    ) -> Result<GcFloorRecord, FloorBlocked> {
        let candidate = self.candidate_floor(kpg_id, now_ms)?;
        let Some(idx) = self.find(kpg_id) else {
            return Err(FloorBlocked::UnknownKpg);
        };
        let e = &mut self.entries[idx];
        if e.awaiting_commit && now_ms.saturating_sub(e.proposed_at_ms) < PROPOSE_AGAIN_MS {
            return Err(FloorBlocked::ProposalOutstanding);
        }
        e.claim_generation = e.claim_generation.wrapping_add(1);
        e.proposed_floor = candidate;
        e.proposed_at_ms = now_ms;
        e.awaiting_commit = true;
        Ok(GcFloorRecord {
            kpg_id,
            floor_revision: candidate,
            proposer_id,
            claim_generation: e.claim_generation,
        })
    }

    /// The proposal just planned never left: plan it again next time.
    pub fn unpropose(&mut self, kpg_id: u16) {
        if let Some(e) = self.find(kpg_id).and_then(|i| self.entries.get_mut(i)) {
            e.awaiting_commit = false;
        }
    }

    /// Fold a COMMITTED floor record in. This is the ONLY path that
    /// advances `committed_floor`, and therefore the only thing that
    /// can ever authorize physical reclamation.
    ///
    /// Returns `Some(floor)` when the committed floor moved forward.
    /// A record at-or-below the current floor is accepted and ignored
    /// (floors never retreat); a record for an unknown kpg establishes
    /// the entry, because a committed decision is authoritative even
    /// for a coordinator that has just started and has no claims yet.
    pub fn observe_committed_floor(&mut self, rec: &GcFloorRecord) -> Option<u64> {
        let idx = self.find_or_alloc(rec.kpg_id)?;
        let e = &mut self.entries[idx];
        // Our own outstanding proposal is settled by any committed
        // record at-or-above it: either it committed, or a different
        // one superseded it. Either way we are free to propose again.
        if e.awaiting_commit && rec.floor_revision >= e.proposed_floor {
            e.awaiting_commit = false;
            e.proposed_floor = 0;
        }
        if rec.floor_revision > e.committed_floor {
            e.committed_floor = rec.floor_revision;
            return Some(e.committed_floor);
        }
        None
    }

    /// The floor a caller may reclaim behind for `kpg_id`: the last
    /// COMMITTED one, and `0` (reclaim nothing) if there has never been
    /// one. There is deliberately no accessor for the proposed floor.
    pub fn committed_floor(&self, kpg_id: u16) -> u64 {
        match self.find(kpg_id) {
            Some(i) => self.entries[i].committed_floor,
            None => 0,
        }
    }
}
