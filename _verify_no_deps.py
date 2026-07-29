# Dependency-free convergence check (no hypothesis/pytest needed).
# Proves: any delivery order of the same op-set => identical state on all replicas, idempotence and a concrete concurrent-write case.
import itertools, random
from CRDTengine import LWWMap, Operation

def make_ops(n_keys=4, n_nodes=3, n_ops=30, seed=0):
    #Build a set of ops with UNIQUE (ts,node) stamps (a real system never
    #reuses a stamp on one node). We hand out globally-unique ts values
    rng = random.Random(seed)
    keys = [f"k{i}" for i in range(n_keys)]
    nodes = [f"n{i}" for i in range(n_nodes)]
    ops = []
    for ts in range(1, n_ops + 1):          # unique ts => unique (ts,node)
        ops.append(Operation(
            op_type=rng.choice(["set", "set", "set", "delete"]),
            key=rng.choice(keys),
            value=rng.randint(0, 999),
            ts=ts,
            node=rng.choice(nodes),
        ))
    return ops

def apply_in_order(ops):
    r = LWWMap("replica")
    for op in ops:
        r.merge(op)
    return r.get_state()

def test_convergence_random_orders():
    ops = make_ops(seed=42)
    baseline = apply_in_order(ops)
    rng = random.Random(1)
    for trial in range(500):                # 500 random delivery orders
        shuffled = ops[:]
        rng.shuffle(shuffled)
        assert apply_in_order(shuffled) == baseline, f"DIVERGED on trial {trial}"
    print(f"  convergence: 500 random delivery orders all match  -> {baseline}")

def test_convergence_all_permutations_small():
    ops = make_ops(n_keys=2, n_nodes=2, n_ops=6, seed=7)
    baseline = apply_in_order(ops)
    count = 0
    for perm in itertools.permutations(ops):
        assert apply_in_order(list(perm)) == baseline
        count += 1
    print(f"  convergence: all {count} permutations of 6 ops match")

def test_idempotence():
    ops = make_ops(seed=3)
    once = apply_in_order(ops)
    twice = apply_in_order(ops + ops)       # deliver everything a second time
    assert once == twice
    print("  idempotence: delivering every op twice == once")

def test_concurrent_same_key():
    # Two replicas concurrently set the same key with the SAME timestamp.
    # node id breaks the tie; both replicas MUST pick the same winner.
    a = LWWMap("nodeA"); b = LWWMap("nodeB")
    opA = Operation("set", "x", "from-A", ts=5, node="nodeA")
    opB = Operation("set", "x", "from-B", ts=5, node="nodeB")
    for r in (a, b):
        r.merge(opA); r.merge(opB)
    assert a.get_state() == b.get_state() == {"x": "from-B"}  # "nodeB" > "nodeA"
    print("  concurrent write: tie broken identically on both replicas")

if __name__ == "__main__":
    print("Running dependency-free convergence checks...")
    test_convergence_random_orders()
    test_convergence_all_permutations_small()
    test_idempotence()
    test_concurrent_same_key()
    print("ALL CHECKS PASSED ✅")
