import os
from datetime import datetime

class SimulationLogger:
    def __init__(self, path, to_console=True):
        self.path = path
        self.to_console = to_console
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._f = open(path, "w")

    def log(self, text):
        if self.to_console:
            print(text)
        self._f.write(text + "\n")
        self._f.flush()

    def log_step(self, step, events, nodes, groups):
        lines = []
        lines.append("-" * 50)
        lines.append(f"Wall Clock Time: {datetime.now().isoformat(timespec='seconds')}")
        lines.append(f"Simulation Step: {step}")
        lines.append("")

        lines.append("Actions:")
        if events:
            lines.extend(f"- {e}" for e in events)
        else:
            lines.append("- (no notable actions)")
        lines.append("")

        lines.append("Groups:")
        if groups:
            for gid in sorted(groups):
                g = groups[gid]
                lines.append(f"Group {gid}:")
                if g.leader is not None:
                    lines.append(f"Leader: Node {g.leader.id}")
                    lines.append(f"Current Term: {g.leader.current_term}")
                else:
                    status = "inactive (all dead)" if not g.active else "no leader (electing)"
                    lines.append(f"Leader: (none - {status})")
                    terms = [n.current_term for n in g.members]
                    lines.append(f"Current Term: {max(terms) if terms else 0}")
                members = ", ".join(
                    f"Node {n.id}({'alive' if n.alive else 'dead'})"
                    for n in sorted(g.members, key=lambda x: x.id))
                lines.append(f"Members: {members}")
        else:
            lines.append("(no groups formed yet)")
        lines.append("")

        lines.append("Node States:")
        for n in nodes:
            lines.append(
                f"Node {n.id}: energy={n.energy}, "
                f"alive={'true' if n.alive else 'false'}, "
                f"group={n.group_id}, raftState={n.state.value}, "
                f"term={n.current_term}")
        lines.append("")

        self.log("\n".join(lines))

    def close(self):
        try:
            self._f.flush()
            self._f.close()
        except Exception:
            pass
