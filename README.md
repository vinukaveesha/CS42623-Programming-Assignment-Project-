# Distributed Node-Group Simulation with Raft Re-Election

A single-threaded, tick-based (discrete-step) simulation in Python where wireless
nodes form **groups around self-elected leaders** using a **fully distributed**
energy-proportional timer, and where a dead leader is replaced by a **simplified
Raft leader election**. The objective is to **maximize system lifetime** by
keeping nodes alive as long as possible and avoiding unnecessary messages.

There are **no threads** and **no central coordinator deciding anything**. Each
node decides everything using only its own fields, its own inbox, and a local
neighbor table it builds purely from received messages.

---

## Installation

Requires Python 3.8+.

```bash
pip install matplotlib
```

`matplotlib` is only needed for the live visualization. If it is not installed
(or there is no display), the program automatically falls back to headless mode
and just writes the log.

---

## Running

```bash
# default run with live Matplotlib view
python main.py inputs/input1.txt

# tune step pacing, range, and length
python main.py inputs/input1.txt --step 0.5 --range 20 --max-steps 300

# headless (no view), custom log file, reproducible seed
python main.py inputs/input1.txt --no-viz --output run1.txt --seed 42

# the larger multi-cluster sample
python main.py inputs/input2.txt --no-viz --seed 7
```

### Command-line arguments

| Argument | Default | Meaning |
|---|---|---|
| `input_file` (positional) | — | path to the triplet input file (required) |
| `--step` | `1.0` | step size: real seconds paused per step (live-view pacing) |
| `--range` | `20` | communication / grouping / heartbeat radius |
| `--max-steps` | `500` | maximum simulation steps |
| `--output` | `simulation_log.txt` | log file path |
| `--heartbeat-interval` | `2` | steps between leader heartbeats |
| `--election-timeout-min` | `3` | min randomized election timeout (steps) |
| `--election-timeout-max` | `6` | max randomized election timeout (steps) |
| `--seed` | none | random seed for reproducible runs |
| `--no-viz` | off | run headless (logging only) |

The simulation stops when **all nodes are dead** or **max-steps** is reached, and
closes the figure / flushes the log cleanly.

Other easily-changeable tuning constants live at the top of `node.py`:
`FORMATION_CONST`, `DISCOVERY_STEPS`, `FORMATION_JITTER`.

---

## Input format

A text file of `(x, y, initial_energy)` triplets:

```
(2,3,345),(12,45,234),(35,45,533),(1,38,234),(4,5,50),(50,3,98),(22,2,144),(34,33,233),(11,39,235)
```

Each triplet becomes one node. Nodes get **unique integer ids starting from 0**
in file order. The path is a terminal argument, so it can be changed without
editing code.

Two samples are provided:

* `inputs/input1.txt` — the provided 9-node sample (forms a few small groups,
  with at least one leader death + re-election).
* `inputs/input2.txt` — a larger 15-node sample with **three spatial clusters**
  (around `(5,5)`, `(50,50)`, `(90,10)`). Several groups form, leaders die as
  energy drains, and re-elections clearly occur. An observed run
  (`--seed 7`) forms Groups 0, 5 and 10 and performs ~4 re-elections before all
  nodes deplete around step ~228.

---

## Output format

The full log is written to the output `.txt` file **and** mirrored to the
console. Each step logs the wall-clock timestamp, the step number, the actions
taken, the group membership / leader / term, and every node's energy and state:

```
--------------------------------------------------
Wall Clock Time: 2026-06-21T10:15:20
Simulation Step: 82

Actions:
- Node 3 detected missing heartbeat -> became CANDIDATE for term 2
- Node 3 voted for itself
- Node 3 sent REQUEST_VOTE to Node 8

Groups:
Group 1:
Leader: (none - no leader (electing))
Current Term: 2
Members: Node 1(dead), Node 3(alive), Node 8(alive)

Node States:
Node 1: energy=0, alive=false, group=1, raftState=LEADER, term=1
Node 3: energy=64, alive=true, group=1, raftState=CANDIDATE, term=2
Node 8: energy=71, alive=true, group=1, raftState=FOLLOWER, term=1
```

Energy is **never displayed below 0**.

---

## The live visualization

Updated once per step, paced by `--step` seconds (`plt.ion()` + `plt.pause`), in
the same single main loop (no threads):

* each node is a circle at `(x, y)` annotated with its **id** and **energy**;
* **LEADER** = gold (larger), **CANDIDATE** = orange, **FOLLOWER** = blue,
  **DEAD** = gray `x`;
* thin lines connect followers to their leader, colored per group;
* a dashed circle of radius `range` is drawn around each leader;
* per-step messages are drawn as fading arrows: **green** heartbeats,
  **red** vote messages, **purple** formation (HELLO / announce / join);
* the title shows the step, wall-clock time, active term(s) and the latest event;
* a legend explains the colors/markers.

Use `--no-viz` for fast/automated runs.

---

## How "no threads" still simulates distribution

Every node owns an **inbox**. Each simulation step is processed in two phases so
behavior is fully deterministic:

1. **Process phase** — every alive node reads its inbox, reacts (updates its own
   state, possibly produces outgoing messages), and clears what it handled.
2. **Delivery phase** — messages produced this step are delivered into the
   receivers' inboxes, to be processed on the **next** step.

This one-hop-per-step model naturally simulates network latency: a vote
round-trip or an election takes several steps. The authoritative clock is the
integer **step counter**; `datetime.now()` is used only for log/display
timestamps.

`send_message` (the `Network` substrate in `simulator.py`):

1. does nothing if the sender is dead;
2. ignores anything farther than `range` (out-of-range = not even attempted);
3. deducts **2 energy** from the sender, marking it dead if energy hits 0;
4. delivers into the receiver's inbox only if the receiver is alive;
5. records the transmission (for the log / viz);
6. if the receiver is dead, skips delivery but still charges the sender.

---

## Energy model

* every alive node loses **1 energy per step** just for being alive;
* every **message sent costs the sender 2 energy** (a broadcast charges 2 per
  in-range recipient — each delivery is one transmission);
* energy is clamped at 0; `energy <= 0` -> `alive = False`;
* a dead node cannot send, receive, lead, vote, or participate in elections.

---

## Distributed group formation (energy-timer self-election — NO central sort)

**Phase A — Neighbor discovery (message-based distance).** Each node broadcasts a
`HELLO` carrying `(id, x, y, energy)`. A receiver computes the Euclidean distance
itself from the message; if the sender is farther than `range` it is **ignored
and not replied to** (saving energy). In-range nodes reply with `HELLO_REPLY`.
From these messages each node builds a **local neighbor table** — the only view
of the network it ever uses.

**Phase B — Self-election by energy-proportional timer (LEACH-style).** Each
ungrouped node starts a formation timer **inversely proportional to its own
energy** (`DISCOVERY_STEPS + ceil(FORMATION_CONST / energy) + jitter`), so
higher-energy nodes tend to declare first. When the timer fires and the node has
not joined a group and has heard no `LEADER_ANNOUNCE`, it **declares itself
leader** (Raft `LEADER`, term 1, votes for itself, `group_id = its own id`) and
broadcasts `LEADER_ANNOUNCE` to in-range neighbors.

A node that hears a `LEADER_ANNOUNCE` while ungrouped **joins** that leader: it
sends exactly **one** `JOIN_GROUP`, sets its `group_id`, becomes a `FOLLOWER`,
and cancels its formation timer. One `JOIN_GROUP` ⇒ a node belongs to exactly one
group.

**Tie-break / split announcements.** If a node has just declared leadership but
has not yet accepted any members, and it hears a **stronger** announcement, it
steps down and joins instead. "Stronger" = higher energy, or equal energy and
lower id — compared using each leader's **announcement-time energy snapshot** so
the comparison is symmetric and **exactly one** of two simultaneous leaders ever
steps down (no mutual swaps).

**Orphan node.** If a node's timer fires with no in-range leader, it simply
becomes the leader of a single-node group — the natural distributed outcome.

---

## Simplified Raft re-election (only when a leader dies)

Each follower tracks `last_heartbeat_time` and a randomized `election_timeout`
(between `--election-timeout-min/max`). If
`current_step - last_heartbeat_time > election_timeout`, it starts an election:

1. become `CANDIDATE`, increment `current_term`, vote for itself;
2. send `REQUEST_VOTE` to the alive same-group members it knows (within range);
3. on `REQUEST_VOTE`: bump term and revert to `FOLLOWER` if the request term is
   newer; grant the vote if the candidate is alive, same group, term is current,
   and it has not already voted for someone else this term; else reject;
4. on `VOTE_RESPONSE`: revert to follower on a newer term; otherwise count
   granted votes;
5. on reaching a **majority of currently-alive group members**, become `LEADER`
   and immediately send heartbeats;
6. on `HEARTBEAT` with term ≥ own: become `FOLLOWER`, adopt the term and leader,
   reset the heartbeat timer.

**Knowing the group without central state.** The leader piggy-backs its current
alive-member **roster** on every heartbeat, and prunes members it stops hearing
from. A follower therefore learns its fellow members purely from messages, and
when the leader dies it uses that last-known roster (minus the dead leader) both
to decide who to ask for votes and to compute the majority. On a retry it drops
non-responders, so an election can never hang.

**Majority** = majority of currently-alive members (5→3, 4→3, 3→2, 2→2, 1→auto).
If only one alive node remains it becomes leader automatically without asking for
votes. If all members are dead the group is marked inactive and logged.

Split votes resolve the standard Raft way: randomized timeouts make one candidate
fire first and reach a higher term, and the other reverts to follower.

> Full Raft **log replication is out of scope** — only leader election after a
> leader dies is implemented.

---

## Project layout

```
distributed-sim/
  main.py          CLI parsing, wiring, main loop
  simulator.py     Network substrate + two-phase step loop
  node.py          Node class (LOCAL-ONLY decisions)
  group.py         Group bookkeeping view (logging/viz only)
  raft_state.py    RaftState enum (FOLLOWER, CANDIDATE, LEADER)
  messages.py      MessageType enum + message dataclasses
  input_parser.py  parse + validate triplets -> list[Node]
  logger.py        SimulationLogger (file + console)
  visualizer.py    Matplotlib live view
  inputs/
    input1.txt
    input2.txt
```

---

## Assumptions

1. Group formation is **fully distributed** — nodes discover in-range neighbors
   by message passing and self-elect via energy-proportional timers; there is
   **no central energy sort**.
2. Communication/grouping radius (= heartbeat range) is configurable, default 20.
3. A node decides everything from its own state, inbox and neighbor table only.
4. Each node sends exactly one `JOIN_GROUP`, so it belongs to exactly one group.
5. Raft states are `FOLLOWER`, `CANDIDATE`, `LEADER`, using `current_term` and
   `voted_for`.
6. A candidate becomes leader only with a majority of **currently-alive** members.
7. Heartbeats detect leader liveness; missing heartbeats trigger re-election.
8. Simulation time is an integer step counter; each step pauses `--step` real
   seconds for the live view. Wall-clock timestamps are for logging only.
9. Energy: 1/step for being alive, 2 per message sent; clamped at 0; dead nodes
   are inert.
10. Single-threaded with a two-phase (process → deliver) step model; no real
    concurrency.
11. Full Raft log replication is out of scope — only leader election after a
    leader dies.
12. Group members within a cluster are assumed mutually in range (tight
    clusters), so a candidate can reach the members it learned from heartbeats.
