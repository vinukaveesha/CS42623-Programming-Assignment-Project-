class Group:
    def __init__(self, group_id):
        self.group_id = group_id
        self.members = []     # list of Node refs that report this group_id
        self.leader = None    # the alive node currently in LEADER state, if any
        self.active = True

    def alive_members(self):
        return [n for n in self.members if n.alive]

    def majority(self):
        alive = len(self.alive_members())
        return alive // 2 + 1 if alive else 0

    def refresh(self):
        """Recompute leader + active flag from member states."""
        leaders = [n for n in self.members
                   if n.alive and n.state.value == "LEADER"]
        self.leader = leaders[0] if leaders else None
        self.active = len(self.alive_members()) > 0
