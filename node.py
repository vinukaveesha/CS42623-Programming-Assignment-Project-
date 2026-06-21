"""The Node class.

THE GOLDEN RULE OF THIS FILE: a node makes every decision using ONLY
  * its own fields, and
  * the messages currently in its own inbox, and
  * its local neighbor table (built purely from received messages).

A node NEVER reads the global node list, never sorts all nodes by energy, and
never peeks at another node's private state. The only way it learns about other
nodes is by receiving messages. The `Network` object passed into `process()` is
just the radio/wire: it carries messages and enforces range + energy cost.
"""

import math

from raft_state import RaftState
from messages import (
    MessageType,
    HelloMessage,
    HelloReplyMessage,
    LeaderAnnounceMessage,
    JoinGroupMessage,
    RequestVoteMessage,
    VoteResponseMessage,
    HeartbeatMessage,
    HeartbeatResponseMessage,
)

# ---- Group-formation tuning constants (easy to change) ----------------------
# A node's formation timer is inversely proportional to its energy: higher
# energy -> shorter timer -> declares leadership first (LEACH-style).
FORMATION_CONST = 400   # bigger -> longer formation timers overall
DISCOVERY_STEPS = 2     # steps reserved up-front so neighbor tables fill in
FORMATION_JITTER = 2    # random jitter (0..JITTER) added to break ties


def euclidean(ax, ay, bx, by):
    return math.sqrt((ax - bx) ** 2 + (ay - by) ** 2)


class Node:
    def __init__(self, node_id, x, y, energy, comm_range,
                 heartbeat_interval, et_min, et_max, rng):
        # ---- identity / physical state ----
        self.id = node_id
        self.x = float(x)
        self.y = float(y)
        self.energy = int(energy)
        self.alive = True
        self.comm_range = comm_range
        self.rng = rng

        # ---- messaging ----
        self.inbox = []        # messages to process THIS step
        self._pending = []     # messages delivered to us, become inbox NEXT step
        self.neighbors = {}    # id -> (x, y, energy)  (in-range nodes only)
        self.events = []       # human-readable actions this step (for the log)

        # ---- group / formation state ----
        self.group_id = None
        self.hello_sent = False
        self.formation_timer = None   # steps remaining until self-election
        self.joined = False
        self.declared_leader = False
        self.accepted_members = False
        # energy snapshot taken at the moment we announced leadership; used for a
        # SYMMETRIC tie-break so two simultaneous leaders never both step down.
        self.announce_energy = self.energy

        # ---- Raft state ----
        self.state = RaftState.FOLLOWER
        self.current_term = 0
        self.voted_for = None
        self.current_leader_id = None
        self.last_heartbeat_time = 0
        self.heartbeat_interval = heartbeat_interval
        self.et_min = et_min
        self.et_max = et_max
        self.election_timeout = rng.randint(et_min, et_max)
        self.votes_received = set()

        # ---- group roster bookkeeping (all learned from messages) ----
        self.group_members = set()      # ids this node believes are in its group
        self.member_last_seen = {}      # leader: id -> last step we heard from it
        self.last_heartbeat_sent = -10 ** 9

        # ---- election bookkeeping ----
        self.election_member_set = None  # voters counted for this election's majority
        self.vote_responders = set()     # who answered our REQUEST_VOTE last round

    # =====================================================================
    #  MAIN PER-STEP ENTRY POINT
    # =====================================================================
    def process(self, step, net):
        """Process inbox + check all timers. Called once per simulation step."""
        if not self.alive:
            return

        # (1) react to everything in our inbox, then clear it
        messages = self.inbox
        self.inbox = []
        for m in messages:
            self._handle(m, step, net)

        if not self.alive:        # we may have died while sending replies
            return

        # (2) neighbor discovery: broadcast a single HELLO at the very start
        if not self.hello_sent:
            net.broadcast(self, lambda to_id: HelloMessage(
                sender_id=self.id, x=self.x, y=self.y, energy=self.energy))
            self.hello_sent = True
            # start the energy-proportional formation timer
            self.formation_timer = (DISCOVERY_STEPS
                                    + math.ceil(FORMATION_CONST / max(self.energy, 1))
                                    + self.rng.randint(0, FORMATION_JITTER))

        # (3) formation timer (only while still ungrouped)
        if self.group_id is None and self.formation_timer is not None:
            self.formation_timer -= 1
            if self.formation_timer <= 0 and not self.joined:
                self._declare_leader(step, net)

        if not self.alive:
            return

        # (4) Raft timers (only once we belong to a group)
        if self.group_id is not None:
            if self.state == RaftState.LEADER:
                if step - self.last_heartbeat_sent >= self.heartbeat_interval:
                    self._send_heartbeats(step, net)
                    self._prune_dead_members(step)
            else:
                # FOLLOWER or CANDIDATE: did we miss heartbeats for too long?
                if step - self.last_heartbeat_time > self.election_timeout:
                    self._start_election(step, net)

    # =====================================================================
    #  INBOX DISPATCH
    # =====================================================================
    def _handle(self, m, step, net):
        t = m.type
        if t == MessageType.HELLO:
            self._on_hello(m, net)
        elif t == MessageType.HELLO_REPLY:
            self._on_hello_reply(m)
        elif t == MessageType.LEADER_ANNOUNCE:
            self._on_leader_announce(m, step, net)
        elif t == MessageType.JOIN_GROUP:
            self._on_join_group(m, step)
        elif t == MessageType.REQUEST_VOTE:
            self._on_request_vote(m, step, net)
        elif t == MessageType.VOTE_RESPONSE:
            self._on_vote_response(m, step, net)
        elif t == MessageType.HEARTBEAT:
            self._on_heartbeat(m, step, net)
        elif t == MessageType.HEARTBEAT_RESPONSE:
            self._on_heartbeat_response(m, step)

    # ---------------------------------------------------------------------
    #  DISTRIBUTED GROUP FORMATION  (Phase A: discovery, Phase B: self-election)
    # ---------------------------------------------------------------------
    def _on_hello(self, m, net):
        # The receiver computes the distance ITSELF from the coordinates in the
        # message. Optimization: if the sender is out of range, ignore it and do
        # NOT reply -- that saves energy on both sides.
        d = euclidean(self.x, self.y, m.x, m.y)
        if d > self.comm_range:
            return
        self.neighbors[m.sender_id] = (m.x, m.y, m.energy)
        net.unicast(self, m.sender_id, HelloReplyMessage(
            responder_id=self.id, x=self.x, y=self.y, energy=self.energy))

    def _on_hello_reply(self, m):
        d = euclidean(self.x, self.y, m.x, m.y)
        if d <= self.comm_range:
            self.neighbors[m.responder_id] = (m.x, m.y, m.energy)

    def _declare_leader(self, step, net):
        """Self-election: my timer fired and I heard no leader -> I lead.

        The group id is my own id (the founding leader's id); it stays constant
        even after future re-elections so the group keeps a stable identity.
        """
        self.state = RaftState.LEADER
        self.current_term = 1
        self.voted_for = self.id
        self.group_id = self.id
        self.current_leader_id = self.id
        self.declared_leader = True
        self.announce_energy = self.energy
        self.group_members = {self.id}
        self.member_last_seen = {self.id: step}
        self.last_heartbeat_time = step
        self.last_heartbeat_sent = step   # first heartbeat goes out one interval later
        self.events.append(
            f"Node {self.id} formation timer fired -> declares itself LEADER "
            f"of Group {self.group_id} (term 1)")
        net.broadcast(self, lambda to_id: LeaderAnnounceMessage(
            leader_id=self.id, x=self.x, y=self.y, energy=self.energy, term=1,
            group_id=self.group_id))

    def _on_leader_announce(self, m, step, net):
        # Already in a group -> ignore (we only ever send ONE join).
        if self.group_id is not None and not self.declared_leader:
            return

        if self.declared_leader:
            # Tie-break rule: I just declared but have no members yet. If I hear a
            # STRONGER leader (higher energy, or equal energy and lower id), I step
            # down and join it instead. Otherwise I keep my own leadership.
            if self.accepted_members:
                return
            # Compare announcement-time snapshots so the decision is symmetric:
            # the other leader runs the mirror-image comparison, so EXACTLY one
            # of us steps down (ids differ, so there is never a true tie).
            stronger = ((m.energy, -m.leader_id) > (self.announce_energy, -self.id))
            if not stronger:
                return
            self.events.append(
                f"Node {self.id} stepped down (heard stronger leader "
                f"Node {m.leader_id}) and joins Group {m.group_id}")
            self.declared_leader = False  # fall through to join below

        # Ungrouped (or just-stepped-down) -> join this leader.
        self._join_leader(m.leader_id, m.group_id, step, net)

    def _join_leader(self, leader_id, group_id, step, net):
        self.group_id = group_id
        self.current_leader_id = leader_id
        self.state = RaftState.FOLLOWER
        self.joined = True
        self.declared_leader = False
        self.voted_for = None
        self.current_term = max(self.current_term, 1)
        self.formation_timer = None
        self.last_heartbeat_time = step
        self.group_members = {self.id, leader_id}
        # Exactly one JOIN_GROUP is ever sent -> a node belongs to one group only.
        net.unicast(self, leader_id, JoinGroupMessage(
            joiner_id=self.id, leader_id=leader_id, group_id=group_id))
        self.events.append(
            f"Node {self.id} joined Group {group_id} (leader Node {leader_id})")

    def _on_join_group(self, m, step):
        # Only meaningful for the leader being joined.
        if self.state == RaftState.LEADER and m.group_id == self.group_id:
            self.group_members.add(m.joiner_id)
            self.member_last_seen[m.joiner_id] = step
            self.accepted_members = True
            self.events.append(
                f"Node {self.id} accepted Node {m.joiner_id} into Group {self.group_id}")

    # ---------------------------------------------------------------------
    #  SIMPLIFIED RAFT RE-ELECTION  (only when a leader dies)
    # ---------------------------------------------------------------------
    def _start_election(self, step, net):
        """A missed-heartbeat timeout fired: become CANDIDATE and gather votes."""
        was_candidate = (self.state == RaftState.CANDIDATE)

        self.state = RaftState.CANDIDATE
        self.current_term += 1
        self.voted_for = self.id
        self.votes_received = {self.id}
        self.last_heartbeat_time = step              # reset the timeout clock
        self.election_timeout = self.rng.randint(self.et_min, self.et_max)

        # Voter set = my last-known roster, minus the (dead) leader, minus me.
        targets = set(self.group_members)
        if self.current_leader_id is not None:
            targets.discard(self.current_leader_id)
        targets.discard(self.id)

        # On a RETRY, drop members that did not answer last round -> presumed dead.
        # This lets the majority denominator shrink to the truly-alive set so the
        # election can never hang.
        if was_candidate and self.election_member_set is not None:
            targets = {t for t in targets if t in self.vote_responders}

        self.events.append(
            f"Node {self.id} detected missing heartbeat -> became CANDIDATE "
            f"for term {self.current_term}")
        self.events.append(f"Node {self.id} voted for itself")

        # Rule 8: if I am the only alive node left, I become leader automatically.
        if not targets:
            self.election_member_set = {self.id}
            self._become_leader(step, net)
            return

        self.election_member_set = {self.id} | targets
        self.vote_responders = set()
        for t in targets:
            net.unicast(self, t, RequestVoteMessage(
                term=self.current_term, candidate_id=self.id,
                group_id=self.group_id, candidate_energy=self.energy))
            self.events.append(f"Node {self.id} sent REQUEST_VOTE to Node {t}")

    def _on_request_vote(self, m, step, net):
        # A newer term always makes us step back to FOLLOWER first.
        if m.term > self.current_term:
            self.current_term = m.term
            self.state = RaftState.FOLLOWER
            self.voted_for = None

        granted = False
        if m.group_id != self.group_id:
            reason = "different group"
        elif m.term < self.current_term:
            reason = "stale term"
        elif self.voted_for is not None and self.voted_for != m.candidate_id:
            reason = f"already voted for Node {self.voted_for}"
        else:
            granted = True
            reason = "ok"
            self.voted_for = m.candidate_id
            self.current_term = m.term
            self.last_heartbeat_time = step   # granting a vote resets our timer

        self.group_members.add(m.candidate_id)
        net.unicast(self, m.candidate_id, VoteResponseMessage(
            term=self.current_term, voter_id=self.id, candidate_id=m.candidate_id,
            vote_granted=granted, reason=reason, group_id=self.group_id))
        if granted:
            self.events.append(
                f"Node {self.id} granted vote to Node {m.candidate_id} "
                f"for term {m.term}")
        else:
            self.events.append(
                f"Node {self.id} rejected vote for Node {m.candidate_id} ({reason})")

    def _on_vote_response(self, m, step, net):
        if m.term > self.current_term:
            self.current_term = m.term
            self.state = RaftState.FOLLOWER
            self.votes_received.clear()
            return
        if self.state != RaftState.CANDIDATE:
            return

        self.vote_responders.add(m.voter_id)
        if m.vote_granted:
            self.votes_received.add(m.voter_id)

        # Majority = majority of currently-alive members (the dead leader is
        # already excluded from election_member_set).
        majority = len(self.election_member_set) // 2 + 1
        if len(self.votes_received) >= majority and self.state == RaftState.CANDIDATE:
            self.events.append(
                f"Node {self.id} received majority votes: "
                f"{len(self.votes_received)}/{len(self.election_member_set)}")
            self._become_leader(step, net)

    def _become_leader(self, step, net):
        self.state = RaftState.LEADER
        self.current_leader_id = self.id
        self.voted_for = self.id
        self.last_heartbeat_time = step
        # The new alive roster is exactly the voters we counted (dead leader gone).
        self.group_members = set(self.election_member_set)
        self.member_last_seen = {mid: step for mid in self.group_members}
        self.events.append(
            f"Node {self.id} became LEADER of Group {self.group_id} "
            f"for term {self.current_term}")
        self._send_heartbeats(step, net)

    # ---------------------------------------------------------------------
    #  HEARTBEATS
    # ---------------------------------------------------------------------
    def _send_heartbeats(self, step, net):
        self.last_heartbeat_sent = step
        self.last_heartbeat_time = step
        roster = sorted(self.group_members)
        for mid in roster:
            if mid == self.id:
                continue
            net.unicast(self, mid, HeartbeatMessage(
                term=self.current_term, leader_id=self.id,
                group_id=self.group_id, members=roster))
            self.events.append(f"Node {self.id} sent HEARTBEAT to Node {mid}")

    def _on_heartbeat(self, m, step, net):
        if m.term >= self.current_term:
            self.current_term = m.term
            self.state = RaftState.FOLLOWER
            self.current_leader_id = m.leader_id
            self.group_id = m.group_id
            self.voted_for = None
            self.last_heartbeat_time = step
            if m.members:
                self.group_members = set(m.members) | {self.id}
            net.unicast(self, m.leader_id, HeartbeatResponseMessage(
                term=self.current_term, follower_id=self.id,
                leader_id=m.leader_id, success=True, group_id=self.group_id))
        # heartbeat term < our term -> stale leader, ignore it

    def _on_heartbeat_response(self, m, step):
        if self.state == RaftState.LEADER and m.group_id == self.group_id:
            self.member_last_seen[m.follower_id] = step
            self.group_members.add(m.follower_id)

    def _prune_dead_members(self, step):
        """Leader drops members it hasn't heard from in a while (presumed dead).

        Keeps the roster -- and therefore the majority denominator -- honest.
        """
        cutoff = self.heartbeat_interval * 3
        for mid in list(self.group_members):
            if mid == self.id:
                continue
            if step - self.member_last_seen.get(mid, step) > cutoff:
                self.group_members.discard(mid)
                self.events.append(
                    f"Node {self.id} dropped unresponsive Node {mid} "
                    f"from Group {self.group_id}")

    # ---------------------------------------------------------------------
    def death_events(self):
        """Event lines to emit when this node has just died."""
        ev = [f"Node {self.id} died (energy depleted)"]
        if self.state == RaftState.LEADER:
            ev.append(f"Node {self.id} was the leader of Group {self.group_id}")
        return ev
