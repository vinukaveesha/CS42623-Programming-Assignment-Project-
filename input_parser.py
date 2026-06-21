import re

from node import Node

_TRIPLET_RE = re.compile(r"\(\s*(-?\d+)\s*,\s*(-?\d+)\s*,\s*(-?\d+)\s*\)")


def parse_nodes(path, comm_range, heartbeat_interval, et_min, et_max, rng):
    with open(path, "r") as f:
        text = f.read()

    triplets = _TRIPLET_RE.findall(text)
    if not triplets:
        raise ValueError(
            f"No valid (x,y,energy) triplets found in {path!r}. "
            f"Expected format like: (2,3,345),(12,45,234)")

    nodes = []
    for node_id, (x, y, energy) in enumerate(triplets):
        energy = int(energy)
        if energy <= 0:
            raise ValueError(
                f"Node {node_id} has non-positive initial energy ({energy}).")
        nodes.append(Node(node_id, int(x), int(y), energy, comm_range,
                          heartbeat_interval, et_min, et_max, rng))
    return nodes
