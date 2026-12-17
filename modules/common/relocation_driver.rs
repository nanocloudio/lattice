//! Moving a range's replica from one node to another: which Raft
//! membership change comes next.
//!
//! The group's own configuration is the whole state. Clustor publishes it,
//! committed, at boot and at every change (`MSG_MEMBERSHIP_STATE`), so the
//! next step is read off it rather than remembered: a supervisor that
//! starts again, or one that missed a change, goes on from where the group
//! is.
//!
//! ```text
//!   target unknown                 ADD_LEARNER(target)
//!   target a learner, behind       wait: clustor ships it the snapshot
//!   target a learner, caught up    ADD_VOTER(target)     (a joint change)
//!   a joint change in progress     wait: clustor finishes it
//!   target and source voters       REMOVE_VOTER(source)  (a joint change)
//!   target a voter, source not     publish the map that says so
//! ```
//!
//! Clustor refuses a change it cannot take now (another is in progress, this
//! node does not lead), and answers one that is already so without doing
//! it again. A command is therefore sent until the configuration shows its
//! effect, never counted as done when it is sent.
//!
//! No I/O: `range_supervisor` does it.

use crate::clustor_wire::{
    MembershipState, ADMIN_OP_ADD_LEARNER, ADMIN_OP_ADD_VOTER, ADMIN_OP_REMOVE_VOTER,
};
use crate::range_lifecycle::partition_map::{
    OrderedRangeMap, RangeDescriptor, Replica, ReplicaRole, MAX_REPLICAS,
};

/// Move the ranges `partition`'s group serves from replica `source` to
/// replica `target`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Relocation {
    pub partition: u16,
    pub source: u8,
    pub target: u8,
}

/// What moves the relocation on.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Send this membership op for the group, naming `replica`.
    Admin { op: u8, replica: u8 },
    /// Nothing: the group is changing, or the learner catching up.
    Wait,
    /// The replica has moved: publish the map ([`relocated`]).
    Publish,
}

/// Is replica `id` in a configuration's set?
const fn holds(set: u8, id: u8) -> bool {
    id < 8 && set & (1 << id) != 0
}

/// The step that follows from the group's configuration.
pub fn next(r: &Relocation, group: &MembershipState) -> Action {
    let m = &group.membership;
    let admin = |op, replica| Action::Admin { op, replica };
    if m.joint != 0 {
        Action::Wait
    } else if holds(m.current, r.target) {
        if holds(m.current, r.source) {
            admin(ADMIN_OP_REMOVE_VOTER, r.source)
        } else {
            Action::Publish
        }
    } else if !holds(m.learners, r.target) {
        admin(ADMIN_OP_ADD_LEARNER, r.target)
    } else if holds(group.caught_up, r.target) {
        admin(ADMIN_OP_ADD_VOTER, r.target)
    } else {
        Action::Wait
    }
}

/// The payload of a `MSG_ADMIN_COMMAND` into `operations.admin_requests`:
/// `[conn_id:u16][partition:u16][op_code:u8][replica_id:u8]`. `partition`
/// is the group the command changes; each is its own.
pub fn encode_admin_command(conn_id: u16, partition: u16, op: u8, replica: u8) -> [u8; 6] {
    let ([c0, c1], [p0, p1]) = (conn_id.to_le_bytes(), partition.to_le_bytes());
    [c0, c1, p0, p1, op, replica]
}

/// Does `map` already show the replica moved, in every range of the
/// partition?
pub fn shows(map: &OrderedRangeMap, r: &Relocation) -> bool {
    let mut ranges = map
        .ranges()
        .iter()
        .filter(|d| d.binding.partition_id == r.partition)
        .peekable();
    ranges.peek().is_some() && ranges.all(|d| moved(d, r))
}

fn moved(d: &RangeDescriptor, r: &Relocation) -> bool {
    let has = |id| {
        d.replicas()
            .iter()
            .any(|x| x.node_id == u32::from(id) && x.role == ReplicaRole::Voter)
    };
    has(r.target) && !has(r.source)
}

/// `map` with the partition's ranges on their new replicas: the target a
/// voter and the leaseholder where the source was, the generation and the
/// placement epoch raised. `None` when the partition serves no range, or a
/// range cannot hold another replica.
pub fn relocated(map: &OrderedRangeMap, r: &Relocation) -> Option<OrderedRangeMap> {
    let mut out = OrderedRangeMap::new(map.routing_epoch);
    let mut any = false;
    for d in map.ranges() {
        let here = d.binding.partition_id == r.partition;
        any |= here;
        out.push(if here && !moved(d, r) {
            on_target(d, r)?
        } else {
            *d
        })?;
    }
    any.then_some(out)
}

fn on_target(d: &RangeDescriptor, r: &Relocation) -> Option<RangeDescriptor> {
    let (source, target) = (u32::from(r.source), u32::from(r.target));
    let mut replicas = [Replica::EMPTY; MAX_REPLICAS];
    let mut n = 0usize;
    let mut put = |x: Replica| {
        *replicas.get_mut(n)? = x;
        n += 1;
        Some(())
    };
    let mut failure_domain = 0;
    for x in d.replicas() {
        if x.node_id == target {
            failure_domain = x.failure_domain;
        } else if x.node_id != source {
            put(*x)?;
        }
    }
    put(Replica {
        node_id: target,
        role: ReplicaRole::Voter,
        failure_domain,
    })?;
    let mut binding = d.binding;
    binding.placement_epoch = binding.placement_epoch.checked_add(1)?;
    RangeDescriptor::new(
        d.database_id,
        d.partition_map_id,
        d.routing_kind,
        d.range_id,
        d.start_key(),
        d.end_key(),
        d.generation.checked_add(1)?,
        d.lifecycle,
        binding,
        replicas.get(..n)?,
        if d.leaseholder == source {
            target
        } else {
            d.leaseholder
        },
    )
}
