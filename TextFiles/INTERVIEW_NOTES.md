# Interview notes — read the night before

Private prep. Not part of the shipped project (you can .gitignore it if you like).

## The 5 things you MUST be able to say

1. **The three merge laws.** A CRDT merge is commutative, associative, and
   idempotent → replicas converge regardless of delivery order, grouping, or
   duplicate messages. My engine gets all three by resolving every write with a
   single total order `(lamport_ts, node_id)` and keeping the max.

2. **Op-based vs state-based.** State-based ships the whole state and merges by a
   join; op-based ships individual operations and needs them delivered
   (at-least-once is fine because merge is idempotent). I use **op-based** — small
   messages, and every replica merges the same stamped op.

3. **Lamport timestamps + tie-break.** A logical counter: `tick()` before a local
   event, `update(ts)=max(local,ts)+1` on receive. If A causally precedes B then
   `A.ts < B.ts`. Equal/concurrent stamps are broken by `node_id` so every
   replica picks the same winner.

4. **Consistency model.** Eventual consistency, specifically **Strong Eventual
   Consistency** (replicas that received the same ops are in the same state). In
   **CAP** terms CRDTs are **AP** — available and partition-tolerant, no
   coordination needed; you give up linearizability.

5. **LWW-register vs OR-Set.** LWW keeps the latest write per key (what I built).
   An OR-Set tags each add with a unique id and only removes the adds it has
   observed, so concurrent add/remove resolves cleanly — the standard next step.

## The 4 probes they will throw, with answers

- **"Why not just use a database / a lock?"** A lock needs a coordinator and
  blocks on partitions; a single DB is a single point of coordination. CRDTs let
  every replica accept writes offline and merge later with zero coordination —
  that's the whole point for multi-region / offline-first apps.

- **"Two users edit the same key at the same instant — what happens?"** Both edits
  become ops with stamps `(ts, node)`. Merge keeps the larger stamp. If the
  timestamps tie, `node_id` breaks it — and because that rule is identical on
  every replica, they all pick the same winner and stay consistent.

- **"What if messages arrive out of order or twice?"** Doesn't matter. Merge is
  commutative (order-free) and idempotent (a duplicate op is a no-op because it's
  not strictly greater than what's stored). I prove this with property tests that
  fuzz random and duplicated delivery orders.

- **"Why Lamport time instead of the system clock?"** Wall clocks on different
  machines drift and can go backwards (NTP corrections). A logical clock gives a
  consistent causal ordering without trusting synchronized time.

## If pushed on limits (answer honestly)

- Tombstones grow unbounded → production needs causal-stability GC. Not implemented.
- LWW silently drops the losing concurrent write → fine for state, wrong for text;
  text needs a sequence CRDT (RGA). Noted as future work.
- One shared document, no per-room isolation yet.

Saying "I know that exists, I haven't implemented it, here's what it'd take" is a
strong answer — it shows you know the boundary of your own system.

## Deliberately SKIPPED (know the name only)

Semilattice/join proofs · HLC internals · delta-state math · RGA/Logoot
algorithms & interleaving anomalies · vector-clock GC · OpSets formalism.
None are expected at placement level.
