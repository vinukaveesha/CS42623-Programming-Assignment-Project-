"""Raft node roles for this simplified leader-election simulation.

No ring order is used in this version (we do NOT do ring/bully election).
A node is always in exactly one of these three states.
"""

from enum import Enum


class RaftState(Enum):
    FOLLOWER = "FOLLOWER"
    CANDIDATE = "CANDIDATE"
    LEADER = "LEADER"
