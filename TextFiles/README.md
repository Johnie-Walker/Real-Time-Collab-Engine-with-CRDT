# CRDT Engine — real-time convergent key/value store

A distributed **Last-Writer-Wins (LWW) map** built on **Lamport clocks**, synced
over **WebSockets + Redis pub/sub**. Multiple server replicas accept concurrent
writes with no coordinator and provably converge to the same state — verified
with property-based tests.

> _TODO (you): add your name, a repo link, and a screenshot/GIF of two tabs
> converging. A 5-second GIF here is worth a paragraph._

---

## The problem it solves

If several users (or several servers) edit shared data at the same time, and the
network reorders, duplicates, or delays messages, how do all copies end up
**identical** without locking or electing a leader? A **Conflict-free Replicated
Data Type (CRDT)** answers this: if the merge function is **commutative,
associative, and idempotent**, replicas converge no matter the delivery order.

This engine implements that for a key/value map.

## How it works

Every edit is an immutable **operation** carrying its own stamp `(ts, node)`:

- `ts` — a **Lamport timestamp** (a logical counter, not wall-clock time).
- `node` — the replica id, used as a **tie-breaker**.

`merge(op)` keeps whichever write has the larger `(ts, node)` — a plain tuple
comparison, i.e. a **total order** over writes. Because "keep the max over a
total order" is inherently commutative, associative, and idempotent, convergence
falls out for free. Deletes leave a **tombstone** (the stamp is kept) so a
late, older `set` can't resurrect a deleted key.

### Architecture

```
 Browser tab ──ws──┐                        ┌──ws── Browser tab
 Browser tab ──ws──┤                        ├──ws── Browser tab
                   ▼                        ▼
             ┌───────────┐   Redis    ┌───────────┐
             │  Server A │  pub/sub   │  Server B │     each server = 1 replica
             │  LWWMap   │◀─ ops bus ─▶│  LWWMap   │     (its own engine)
             └───────────┘            └───────────┘
```

Flow for one edit:

1. Client sends an **intent** `{op_type, key, value}` over its WebSocket.
2. The server **stamps** it (Lamport tick + node id), merges it locally, and
   **publishes the operation** to Redis.
3. **Every** server hears the op on the bus, merges it into its own engine, and
   broadcasts the resulting state to its own clients.

Same op + same merge rule on every replica ⇒ every replica converges.

> **Design note — the bug this fixes.** An earlier version published the whole
> *clean* state (`{key: value}`, stamps stripped) and the listener only
> forwarded it to browsers without merging. With two servers the engines
> diverged, and the payload couldn't be merged anyway. Switching to **op-based**
> sync (ship the stamped operation, every replica merges it) is the fix.

## Run it

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env        # then set REDIS_URL (local redis or Upstash rediss://)
uvicorn main:app --reload
```

Open <http://localhost:8000> in **two tabs** and edit from both — the merged
document updates identically in every tab. To demo true multi-replica
convergence, run two servers (`--port 8000` and `--port 8001`) against the same
Redis and open one tab on each.

## Test it — this is the important part

```bash
pytest -v
```

`test_convergence.py` uses **property-based testing** (Hypothesis): it generates
random operation sets, delivers them in random / reversed / duplicated orders
across replicas, and asserts every replica ends **identical**. This is how the
CRDT laws are *proven*, not just hoped for. There's also a zero-dependency
sanity check: `python _verify_no_deps.py` (exhaustively tests all permutations
of a small op set).

## Learn it by re-deriving (do this before interviews)

The engine ships working so the repo is always demo-ready. To actually *own* the
core:

1. Open `crdt_engine.py`, delete the **body** of `LWWMap.merge()`.
2. Reimplement it from this spec: _update the Lamport clock; if the key is new,
   take the op; otherwise take it only if `(op.ts, op.node)` is strictly greater
   than the stored stamp._
3. Run `pytest`. Green = you've got it. Repeat until you can do it from a blank
   file. This is what you'll whiteboard.

## Design decisions & trade-offs

- **LWW map, not a text CRDT.** LWW is the right primitive for key/value state.
  Collaborative *text* needs a sequence CRDT (RGA/Logoot) — noted as future work.
- **Lamport clock, not wall-clock time.** Wall clocks drift and skew between
  machines; a logical clock gives a consistent causal order without synced time.
- **`node_id` tie-break.** Makes concurrent same-timestamp writes resolve
  **identically on every replica** — the difference between converging and
  silently diverging.
- **Op-based sync.** Ships small stamped ops over Redis instead of whole state;
  every replica merges, so engines stay consistent, not just the browser view.
- **Tombstones for deletes.** Correct semantics at the cost of unbounded growth;
  production systems add causal-stability GC (future work).

## Future work (aware, not implemented)

Sequence CRDT for collaborative text (RGA), delta-state sync to shrink messages,
hybrid logical clocks, tombstone garbage collection, per-document rooms.

## Layout

```
crdt_engine.py        LWWMap + LamportClock  (the core — own this)
main.py               FastAPI + Redis op-based sync
connection_manager.py WebSocket fan-out
index.html            convergence demo UI
test_convergence.py   Hypothesis property tests
_verify_no_deps.py    zero-dependency convergence check
```
