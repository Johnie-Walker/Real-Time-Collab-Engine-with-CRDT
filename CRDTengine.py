
# crdt_engine.py

# A Last-Writer-Wins (LWW) Map CRDT with Lamport clocks.

# This is the HEART of the project and the part you will whiteboard in an
# interview. Read every line until you can re-derive `merge()` from scratch.
# (See the "Learn it by re-deriving" exercise in README.md.)

# Why this converges — the 3 laws every CRDT merge must satisfy:

#   1. Commutative:  merge(a, b) == merge(b, a)
#      -> delivery ORDER doesn't matter.
#   2. Associative:  merge(merge(a, b), c) == merge(a, merge(b, c))
#      -> grouping doesn't matter.
#   3. Idempotent:   merge(a, a) == a
#      -> receiving the same op twice is harmless (safe over an unreliable network).

# We get all three for free by resolving every write with a single
# TOTAL ORDER over writes: the pair (lamport_timestamp, node_id).
# "Last writer" = the write with the largest (timestamp, node_id).
# Because that's a max over a total order, it is automatically commutative,
# associative and idempotent.

# The node_id is the tie-breaker. Without it, two concurrent writes with the
# SAME timestamp on different replicas could resolve differently on each
# replica and the replicas would DIVERGE. (This was the bug in the original
# project.) The tie-break makes the choice arbitrary-but-identical everywhere.

from __future__ import annotations
from dataclasses import dataclass, field
from typing import Any, Optional


# Lamport clock
class LamportClock:
    """A logical clock. It has nothing to do with wall-clock time.

    Rules (Leslie Lamport, 1978):
      - Before you create a local event, tick() -> counter grows by 1.
      - When you receive a remote event stamped `ts`, pull your clock up:
        update(ts) sets counter = max(local, ts) + 1.

    This guarantees: if event A causally happened-before event B, then
    A.timestamp < B.timestamp. (The reverse is NOT implied — equal-ish
    timestamps can be concurrent, which is exactly why we need the node_id
    tie-break in merge().)
    """

    def __init__(self) -> None:
        self.counter: int = 0

    def tick(self) -> int:
        """Advance the clock for a NEW local operation and return the stamp."""
        self.counter += 1
        return self.counter

    def update(self, received_ts: int) -> int:
        """Advance the clock after RECEIVING a remote op stamped `received_ts`."""
        self.counter = max(self.counter, received_ts) + 1
        return self.counter


# Operations & stored records
@dataclass(frozen=True)
class Operation:
    """A single, self-contained edit that can be shipped to any replica.

    IMPORTANT: an operation carries its OWN (ts, node). The stamp is assigned
    once, at the origin replica, and never changes as the op travels. That is
    what makes op-based sync work: every replica merges the identical op and
    lands in the identical state, no matter what order ops arrive in.
    """
    op_type: str          # "set" or "delete"
    key: str
    value: Any            # ignored for "delete"
    ts: int               # Lamport timestamp
    node: str             # replica id (the tie-breaker)

    def to_dict(self) -> dict:
        return {
            "op_type": self.op_type,
            "key": self.key,
            "value": self.value,
            "ts": self.ts,
            "node": self.node,
        }

    @staticmethod
    def from_dict(d: dict) -> "Operation":
        return Operation(
            op_type=d["op_type"],
            key=d["key"],
            value=d.get("value"),
            ts=int(d["ts"]),
            node=str(d["node"]),
        )


@dataclass
class _Record:
    """What we actually store per key. A deleted key keeps a tombstone
    (its stamp) so that a late-arriving older 'set' can't resurrect it."""
    value: Any
    ts: int
    node: str
    deleted: bool = False

    @property
    def stamp(self) -> tuple[int, str]:
        return (self.ts, self.node)


# The engine
class LWWMap:
    """A map (dict) whose values are Last-Writer-Wins registers.

    Public surface you will use:
      - set(key, value)   : make a local write, returns the Operation to ship
      - delete(key)       : make a local delete, returns the Operation to ship
      - merge(op)         : integrate ANY operation (local or remote); returns
                            True if local state changed
      - get_state()       : {key: value} with tombstones hidden
    """

    def __init__(self, node_id: str) -> None:
        self.node_id: str = node_id
        self.clock: LamportClock = LamportClock()
        self._store: dict[str, _Record] = {}

    # local edits 
    def set(self, key: str, value: Any) -> Operation:
        op = Operation("set", key, value, self.clock.tick(), self.node_id)
        self.merge(op)
        return op

    def delete(self, key: str) -> Operation:
        op = Operation("delete", key, None, self.clock.tick(), self.node_id)
        self.merge(op)
        return op

    #the core: merge
    def merge(self, op: Operation) -> bool:
        # Integrate one operation. This is the whole CRDT in ~10 lines.

        # The rule: keep whichever write has the larger (ts, node) — a plain
        # tuple comparison, which is our total order. Equal stamp => same write
        # => no-op (that's the idempotence guarantee).

        # Keep our logical clock ahead of anything we've seen. This preserves
        # causality: any op we generate AFTER merging `op` will out-stamp it.
        self.clock.update(op.ts)

        incoming_stamp = (op.ts, op.node)
        existing = self._store.get(op.key)

        # First time we ever see this key -> just take it.
        if existing is None:
            self._store[op.key] = _Record(op.value, op.ts, op.node,
                                           deleted=(op.op_type == "delete"))
            return True

        # We've seen it. Take the incoming write ONLY if it's strictly greater
        # in the total order. Strictly-greater (not >=) is what gives us
        # idempotence: replaying the same op changes nothing.
        if incoming_stamp > existing.stamp:
            existing.value = op.value
            existing.ts = op.ts
            existing.node = op.node
            existing.deleted = (op.op_type == "delete")
            return True

        return False

    # reads
    def get_state(self) -> dict[str, Any]:
        # The user-visible document: live keys only, tombstones hidden.
        return {k: r.value for k, r in self._store.items() if not r.deleted}

    def snapshot(self) -> list[dict]:
        # Full internal state as shippable ops — used for initial sync and
        # for persisting/restoring the document.
        return [
            Operation(
                "delete" if r.deleted else "set", k, r.value, r.ts, r.node
            ).to_dict()
            for k, r in self._store.items()
        ]

    def load_snapshot(self, ops: list[dict]) -> None:
        for d in ops:
            self.merge(Operation.from_dict(d))
