"""Message types and message dataclasses exchanged between nodes.

Every message is delivered through the Network substrate (see simulator.py).
A node only ever sees the messages that land in its own inbox, so a message is
the ONLY way one node learns anything about another node.

All dataclass fields have defaults so we can freely subclass `Message` without
running into dataclass field-ordering errors.
"""

from dataclasses import dataclass, field
from enum import Enum, auto


class MessageType(Enum):
    HELLO = auto()               # neighbor discovery broadcast
    HELLO_REPLY = auto()         # reply from an in-range node during discovery
    LEADER_ANNOUNCE = auto()     # a node declares itself a group leader
    JOIN_GROUP = auto()          # a node joins a leader's group
    REQUEST_VOTE = auto()        # Raft candidate requests a vote
    VOTE_RESPONSE = auto()       # Raft follower grants/rejects a vote
    HEARTBEAT = auto()           # leader proves it is alive
    HEARTBEAT_RESPONSE = auto()  # follower acknowledges a heartbeat


@dataclass
class Message:
    """Common fields carried by every message."""
    type: MessageType = None
    from_node_id: int = -1
    to_node_id: int = -1
    group_id: int = None
    term: int = 0


@dataclass
class HelloMessage(Message):
    sender_id: int = -1
    x: float = 0.0
    y: float = 0.0
    energy: int = 0

    def __post_init__(self):
        self.type = MessageType.HELLO


@dataclass
class HelloReplyMessage(Message):
    responder_id: int = -1
    x: float = 0.0
    y: float = 0.0
    energy: int = 0

    def __post_init__(self):
        self.type = MessageType.HELLO_REPLY


@dataclass
class LeaderAnnounceMessage(Message):
    leader_id: int = -1
    x: float = 0.0
    y: float = 0.0
    energy: int = 0

    def __post_init__(self):
        self.type = MessageType.LEADER_ANNOUNCE


@dataclass
class JoinGroupMessage(Message):
    joiner_id: int = -1
    leader_id: int = -1

    def __post_init__(self):
        self.type = MessageType.JOIN_GROUP


@dataclass
class RequestVoteMessage(Message):
    candidate_id: int = -1
    candidate_energy: int = 0

    def __post_init__(self):
        self.type = MessageType.REQUEST_VOTE


@dataclass
class VoteResponseMessage(Message):
    voter_id: int = -1
    candidate_id: int = -1
    vote_granted: bool = False
    reason: str = ""

    def __post_init__(self):
        self.type = MessageType.VOTE_RESPONSE


@dataclass
class HeartbeatMessage(Message):
    leader_id: int = -1
    # The leader's current alive-member roster, piggy-backed on the heartbeat so
    # followers learn who their fellow group members are WITHOUT reading any
    # global state. When the leader dies, a follower uses this last-known roster
    # to know who to ask for votes and how big a majority it needs.
    members: list = field(default_factory=list)

    def __post_init__(self):
        self.type = MessageType.HEARTBEAT


@dataclass
class HeartbeatResponseMessage(Message):
    follower_id: int = -1
    leader_id: int = -1
    success: bool = True

    def __post_init__(self):
        self.type = MessageType.HEARTBEAT_RESPONSE
