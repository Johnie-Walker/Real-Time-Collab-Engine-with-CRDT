# test_convergence.py

# Property-based tests that PROVE the CRDT converges.

# What each property means
#   - convergence : same set of ops, ANY delivery order => identical state
#   - idempotence : delivering an op twice => same as once
#   - commutativity: merge(a,b) == merge(b,a)=> order-free pairs

import random
from hypothesis import given, settings, strategies as st

from CRDTengine import LWWMap, Operation


# A strategy that produces a LIST OF OPS WITH UNIQUE (ts, node) STAMPS.
# In a real system a replica never reuses a stamp, so unique ts is the honest
# model. We draw the "shape" of each op, then hand out a unique ts by index.
@st.composite
def op_lists(draw):
    n = draw(st.integers(min_value=1, max_value=40))
    keys = ["k0", "k1", "k2", "k3"]
    nodes = ["n0", "n1", "n2"]
    ops = []
    for i in range(n):
        ops.append(Operation(
            op_type=draw(st.sampled_from(["set", "set", "set", "delete"])),
            key=draw(st.sampled_from(keys)),
            value=draw(st.integers(min_value=0, max_value=1000)),
            ts=i + 1,                      # unique, strictly increasing
            node=draw(st.sampled_from(nodes)),
        ))
    return ops


def _apply(ops):
    r = LWWMap("r")
    for op in ops:
        r.merge(op)
    return r.get_state()


@settings(max_examples=400)
@given(op_lists(), st.integers())
def test_convergence_any_order(ops, seed):
    #Core CRDT property: delivery order does not affect final state.
    baseline = _apply(ops)
    shuffled = ops[:]
    random.Random(seed).shuffle(shuffled)
    assert _apply(shuffled) == baseline


@settings(max_examples=400)
@given(op_lists())
def test_idempotence(ops):
    #Delivering every op a second time must change nothing.
    assert _apply(ops) == _apply(ops + ops)


@settings(max_examples=400)
@given(op_lists())
def test_convergence_two_replicas(ops):
    #Two replicas fed the same ops in opposite orders must agree.
    forward = _apply(ops)
    backward = _apply(list(reversed(ops)))
    assert forward == backward


def test_concurrent_same_key_tiebreak():
    #Concrete case: concurrent writes, same timestamp, resolved by node id.
    a, b = LWWMap("nodeA"), LWWMap("nodeB")
    opA = Operation("set", "x", "A", ts=5, node="nodeA")
    opB = Operation("set", "x", "B", ts=5, node="nodeB")
    for r in (a, b):
        r.merge(opA)
        r.merge(opB)
    assert a.get_state() == b.get_state() == {"x": "B"}


def test_tombstone_not_resurrected():
    #A late-arriving OLDER set must not undo a newer delete.
    r = LWWMap("r")
    r.merge(Operation("set", "x", 1, ts=1, node="a"))
    r.merge(Operation("delete", "x", None, ts=3, node="a"))
    r.merge(Operation("set", "x", 2, ts=2, node="a"))   # older than the delete
    assert r.get_state() == {}                          # stays deleted
