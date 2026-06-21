"""The Simulator: the clock + the network substrate + the two-phase step loop.

The Simulator holds the global node list ONLY as a message-delivery substrate
(a stand-in for the radio network) and as the clock. It never makes decisions on
behalf of a node.
"""

from node import euclidean
from group import Group
from raft_state import RaftState


class Network:
    """The radio/wire. Enforces range and energy cost; carries messages.

    A sent message costs the sender 2 energy and is delivered into the receiver's
    `_pending` buffer, which becomes its inbox on the NEXT step (one hop / step =
    simulated network latency).
    """

    def __init__(self, nodes, comm_range):
        self.nodes = nodes
        self.comm_range = comm_range
        self.step = 0
        self.transmissions = []   # (from_id, to_id, MessageType) this step, for viz

    def _charge_and_maybe_kill(self, sender):
        sender.energy -= 2                       # every transmission costs 2
        if sender.energy <= 0:
            sender.energy = 0
            if sender.alive:
                sender.alive = False
                sender.events.extend(sender.death_events())

    def unicast(self, sender, to_id, msg):
        if not sender.alive:
            return
        receiver = self.nodes[to_id]
        # Out of range -> not even attempted (no delivery, no cost).
        if euclidean(sender.x, sender.y, receiver.x, receiver.y) > self.comm_range:
            return
        msg.from_node_id = sender.id
        msg.to_node_id = to_id
        self._charge_and_maybe_kill(sender)
        self.transmissions.append((sender.id, to_id, msg.type))
        # Dead receivers: skip delivery but the sender still paid (above).
        if receiver.alive:
            receiver._pending.append(msg)

    def broadcast(self, sender, make_msg):
        """Send to every in-range node. Each in-range target is one transmission."""
        for receiver in self.nodes:
            if receiver.id == sender.id:
                continue
            if not sender.alive:        # ran out of energy mid-broadcast
                break
            if euclidean(sender.x, sender.y, receiver.x, receiver.y) > self.comm_range:
                continue
            msg = make_msg(receiver.id)
            msg.from_node_id = sender.id
            msg.to_node_id = receiver.id
            self._charge_and_maybe_kill(sender)
            self.transmissions.append((sender.id, receiver.id, msg.type))
            if receiver.alive:
                receiver._pending.append(msg)


class Simulator:
    def __init__(self, nodes, comm_range, max_steps, logger):
        self.nodes = nodes
        self.comm_range = comm_range
        self.max_steps = max_steps
        self.logger = logger
        self.net = Network(nodes, comm_range)
        self.step = 0
        self.groups = {}
        self._reported_inactive = set()   # groups already logged as inactive

    def _build_groups(self):
        """Rebuild the Group views from node state (bookkeeping only)."""
        groups = {}
        for n in self.nodes:
            if n.group_id is None:
                continue
            groups.setdefault(n.group_id, Group(n.group_id)).members.append(n)
        for g in groups.values():
            g.refresh()
        self.groups = groups

    def run(self, visualizer=None):
        self.logger.log("=" * 50)
        self.logger.log("DISTRIBUTED NODE-GROUP SIMULATION (Raft re-election)")
        self.logger.log(f"Nodes: {len(self.nodes)} | range: {self.comm_range} | "
                        f"max steps: {self.max_steps}")
        self.logger.log("=" * 50)

        while self.step < self.max_steps and any(n.alive for n in self.nodes):
            self.step += 1
            self.net.step = self.step
            self.net.transmissions = []
            step_events = []

            # ---- reset per-step scratch ----
            for n in self.nodes:
                n.events = []

            # ---- PHASE 0: energy drain (1 per step for being alive) + death ----
            for n in self.nodes:
                if n.alive:
                    n.energy -= 1
                    if n.energy <= 0:
                        n.energy = 0
                        n.alive = False
                        step_events.extend(n.death_events())

            # ---- PHASE 1: process. Each alive node reads its inbox + timers ----
            for n in self.nodes:
                n.process(self.step, self.net)

            # gather every node's action log produced this step
            for n in self.nodes:
                step_events.extend(n.events)

            # ---- PHASE 2: delivery. Pending messages become next step's inbox ----
            for n in self.nodes:
                if n._pending:
                    n.inbox.extend(n._pending)
                    n._pending = []

            # ---- bookkeeping views + logging ----
            self._build_groups()
            self._note_inactive_groups(step_events)
            self.logger.log_step(self.step, step_events, self.nodes, self.groups)

            # ---- live visualization ----
            if visualizer is not None:
                summary = step_events[-1] if step_events else ""
                visualizer.update(self.step, self.nodes, self.groups,
                                  self.net.transmissions, summary)

        self._finish()
        return self.step

    def _note_inactive_groups(self, step_events):
        for gid, g in self.groups.items():
            if not g.active and gid not in self._reported_inactive:
                self._reported_inactive.add(gid)
                step_events.append(f"Group {gid} is now INACTIVE (all members dead)")

    def _finish(self):
        alive = sum(1 for n in self.nodes if n.alive)
        reason = "all nodes dead" if alive == 0 else "max steps reached"
        self.logger.log("=" * 50)
        self.logger.log(f"SIMULATION ENDED at step {self.step} ({reason}). "
                        f"Surviving nodes: {alive}/{len(self.nodes)}")
        self.logger.log("=" * 50)
