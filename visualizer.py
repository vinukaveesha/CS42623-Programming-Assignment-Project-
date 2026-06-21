"""Live Matplotlib visualization of the simulation.
"""

from datetime import datetime

import matplotlib.pyplot as plt
import matplotlib.lines as mlines
from matplotlib.patches import Circle

from raft_state import RaftState
from messages import MessageType

# role -> (marker color, marker size)
_ROLE_STYLE = {
    RaftState.LEADER: ("gold", 360),
    RaftState.CANDIDATE: ("orange", 220),
    RaftState.FOLLOWER: ("royalblue", 170),
}


class Visualizer:
    def __init__(self, comm_range, step_size, nodes):
        self.comm_range = comm_range
        self.step_size = step_size
        self._group_colors = {}
        self._cmap = plt.get_cmap("tab10")

        xs = [n.x for n in nodes]
        ys = [n.y for n in nodes]
        margin = max(10.0, comm_range * 0.6)
        self._xlim = (min(xs) - margin, max(xs) + margin)
        self._ylim = (min(ys) - margin, max(ys) + margin)

        plt.ion()
        self.fig, self.ax = plt.subplots(figsize=(10, 8))
        self.fig.canvas.manager.set_window_title("Distributed Node-Group Simulation")
        self.fig.subplots_adjust(left=0.08, right=0.97, top=0.90, bottom=0.07)

    def _apply_fixed_frame(self):
        """Re-assert the fixed, stable axes layout after every ax.clear()."""
        ax = self.ax
        ax.set_xlim(self._xlim)
        ax.set_ylim(self._ylim)
        ax.set_aspect("equal", adjustable="box")  
        ax.set_autoscale_on(True)                
        ax.set_xlabel("x")
        ax.set_ylabel("y")
        ax.grid(True, alpha=0.25)

    def _color_for(self, group_id):
        if group_id not in self._group_colors:
            idx = len(self._group_colors) % 10
            self._group_colors[group_id] = self._cmap(idx)
        return self._group_colors[group_id]

    def update(self, step, nodes, groups, transmissions, summary):
        ax = self.ax
        ax.clear()
        self._apply_fixed_frame()

        # dashed range circle around each leader
        for g in groups.values():
            if g.leader is not None:
                ax.add_patch(Circle(
                    (g.leader.x, g.leader.y), self.comm_range, fill=False,
                    linestyle="--", linewidth=0.8, alpha=0.25,
                    color=self._color_for(g.group_id)))

        for g in groups.values():
            if g.leader is None:
                continue
            c = self._color_for(g.group_id)
            for n in g.members:
                if n.alive and n.id != g.leader.id:
                    ax.plot([n.x, g.leader.x], [n.y, g.leader.y],
                            color=c, linewidth=1.0, alpha=0.5, zorder=1)

        for from_id, to_id, mtype in transmissions:
            f, t = nodes[from_id], nodes[to_id]
            if mtype in (MessageType.REQUEST_VOTE, MessageType.VOTE_RESPONSE):
                color = "red"
            elif mtype in (MessageType.HEARTBEAT, MessageType.HEARTBEAT_RESPONSE):
                color = "green"
            else:
                color = "purple"
            ax.annotate("", xy=(t.x, t.y), xytext=(f.x, f.y),
                        arrowprops=dict(arrowstyle="->", color=color, alpha=0.45),
                        zorder=2)

        for n in nodes:
            if not n.alive:
                ax.scatter(n.x, n.y, c="lightgray", marker="X", s=170,
                           edgecolors="dimgray", linewidths=1.0, zorder=3)
                role = "DEAD"
            else:
                color, size = _ROLE_STYLE[n.state]
                ax.scatter(n.x, n.y, c=color, s=size, edgecolors="black",
                           linewidths=1.0, zorder=3)
                role = n.state.value[0]  # L / C / F

            ax.annotate(str(n.id), (n.x, n.y), ha="center", va="center",
                        fontsize=8, fontweight="bold", zorder=5)
            grp = n.group_id if n.group_id is not None else "-"
            label = f"e={n.energy} | g{grp} | {role}"
            ax.annotate(label, (n.x, n.y), textcoords="offset points",
                        xytext=(0, -13), ha="center", va="top", fontsize=6.5,
                        zorder=5,
                        bbox=dict(boxstyle="round,pad=0.15", fc="white",
                                  ec="gray", alpha=0.75))

        terms = sorted({g.leader.current_term for g in groups.values()
                        if g.leader is not None})
        alive = sum(1 for n in nodes if n.alive)
        clock = datetime.now().strftime("%H:%M:%S")
        line2 = (summary[:90] if summary else "...")
        title = (f"Step {step}  |  {clock}  |  alive: {alive}/{len(nodes)}  |  "
                 f"terms: {terms}\n{line2}")
        ax.set_title(title, fontsize=10)

        ax.legend(handles=self._legend_handles(), loc="upper right",
                  fontsize=7, framealpha=0.9)
        plt.pause(self.step_size)

    @staticmethod
    def _legend_handles():
        def dot(color, label):
            return mlines.Line2D([], [], color=color, marker="o", linestyle="None",
                                 markersize=9, markeredgecolor="black", label=label)
        return [
            dot("gold", "Leader"),
            dot("orange", "Candidate"),
            dot("royalblue", "Follower"),
            mlines.Line2D([], [], color="gray", marker="x", linestyle="None",
                          markersize=9, label="Dead"),
            mlines.Line2D([], [], color="green", label="Heartbeat msg"),
            mlines.Line2D([], [], color="red", label="Vote msg"),
            mlines.Line2D([], [], color="purple", label="Formation msg"),
        ]

    def finish(self):
        """Keep the final frame on screen until the user closes the window."""
        plt.ioff()
        try:
            plt.show()
        except Exception:
            pass

    def close(self):
        try:
            plt.close(self.fig)
        except Exception:
            pass
