# Enact — Distributed Matchmaking Engine

**A squad-based battle-royale matchmaking coordination service.**

> This is not a game. It is the **matchmaking control plane** a game would call.
> The game client and game servers are stubs / API contracts. The project is the
> coordination layer — where the hard distributed-systems problems live.

This document describes the system **as built**. It records **decisions and their
justifications** (Decision → Why → Alternative rejected).

> The single most important idea is §4 (the atomic conditional write). Every other
> correctness property is a re-application of it. If you internalize one thing, internalize
> that.

---

## 1. The Spine (the one invariant everything serves)

> **Every waiting player/squad is placed into at most one squad and at most one lobby; a
> squad never exceeds 4 and a lobby never exceeds 100; a lobby launches exactly once, at or
> after its deadline, when it meets a time-decaying viability floor (bot-backfilled at the
> hard cap); and no player is ever lost, duplicated, or double-counted — under any amount of
> concurrency or any single-node crash.**

If you cannot trace a technology in this doc back to a clause of that sentence, it is a
buzzword and it does not belong here.

### 1.1 What "naive Postgres" cannot do (the justification for everything that follows)

Naive design: one `queue` table, a cron loop doing
`SELECT ... WHERE status='waiting' ORDER BY priority LIMIT N FOR UPDATE`, mark matched.

It breaks on three axes:

1. **Concurrency** — two matcher instances run the same query. `FOR UPDATE` makes the
   second **block** for the *entire* duration of the first's transaction. With a long fill
   window, matchers sit blocked holding DB connections → connection-pool exhaustion,
   throughput collapse. (See §4, §11.)
2. **Disconnect invisibility** — Postgres has no idea a player closed their tab. The row
   sits `waiting` forever. Requires an external liveness signal. (See §7 heartbeats.)
3. **Read-modify-write races** — `SELECT count` then `UPDATE count+1` has a window where
   two writers both read the old value → a 5-member squad in a 4-max game. This is the
   canonical lost-update bug and it is **store-independent** (Postgres, Redis, in-memory,
   round-robin pointers all have it). (See §4.)

---

## 2. Product Shape

- **Match** = up to **25 squads × 4 players = 100-player lobby**, partitioned by region + rank.
- **Squad** = up to 4 players. Two kinds, with **different durability**:
  - **Pre-made party** (friends who queued together) — an **atomic unit and a promise**.
    Durable in Postgres. Always lands in ONE squad; never split.
  - **Ad-hoc squad** (solo players bundled for uniformity) — a **convenience bundle**.
    Ephemeral in Redis. Torn apart / shrunk freely.
- **Hybrid queueing**: a player queues **either solo or as a pre-made party** (locked or unlocked).

> **Why squad-based BR and not 1v1/ticketing?** It has the richest allocation problem
> (nested reservation: squads *and* lobbies are both contended scarce resources) and a real
> scale/backpressure story, while exercising nested reservation (squads and lobbies are both
> contended scarce resources).

---

## 3. Invariants & Policies (deliberately chosen, not accidental)

### 3.1 Correctness invariants (hard — never violated)

- A squad never exceeds **4**; a lobby never exceeds **25 squads / 100 players**.
- A lobby launches **exactly once** (never zero, never twice).
- No player is in two squads; no squad is in two lobbies; no player/squad is lost.

These hold under arbitrary concurrency and single-node crashes. All of them reduce to §4.

### 3.2 Lobby viability — a **time-decaying floor**

A lobby launches at its deadline **only if it meets a floor that relaxes as it ages**
(`decaySchedule` in `deadline.go`; tier ages scaled by `ENACT_DECAY_SCALE`, default = prod):

| Lobby age | Launch if… |
|---|---|
| by 2 min | ≥ 75 players |
| by 4 min | ≥ 60 players |
| by 5 min (hard cap) | ≥ 50, else **bot-backfill to 50 and launch** |

- Above the floor, individual drops are **tolerated** — launch under-full (§3.3).
- Below the floor at a tier deadline → **advance to the next tier and re-arm** (keep filling).
- The decaying floor **guarantees every lobby eventually launches**, bounding how long any
  player waits — without needing a per-player SLO tracker.

### 3.3 Exactness is NOT required; under-fill is tolerated

A lobby launches with **whatever it has** at its deadline (above the floor). This is a
deliberate liveness/quality tradeoff: a fast, slightly-under-full game beats a slow full one.
Because of this, **a player placed in a lobby is never migrated elsewhere** — if a squad in a
filling lobby loses a member (disconnect), the lobby simply carries on with fewer players and
launches on schedule. There is **no cross-lobby migration** and **no per-player SLO clock**;
the decaying floor is what bounds wait time.

### 3.4 Bots are a disclosed, metered fallback — never a way to look full

> ❌ Bots to make a metric go green = gaming the metric.
> ✅ Bots as a **labeled** fallback below viable human count. Real players go in
> `matches.player_ids`; bots are counted in `matches.bot_count`. The dashboard shows bot
> **counts** and **seat-share**, not just a "% of matches", so degradation is legible at seat
> granularity (a "% of matches" reads as 100% for one bot-filled lobby; seat-share tells the
> truth).

---

## 4. THE CORE CONCEPT — Atomic Conditional Write (read this twice)

Every scarce-resource operation in this system is the same counter:
`squad fill (count<4)`, `lobby fill (squads<25)`, the party seed (`add N iff count+N≤4`), the
idempotent launch flip, the reaper's squad-remove.

### 4.1 The bug (store-independent)

```
counter = 3
# two players run this concurrently:
x = read(counter)   # both read 3          <-- THE WINDOW
x = x + 1           # both compute 4
write(counter, x)   # both write 4 -> one join lost (or count -> 5)
```

The window is **between read and write**, when the state lives across *two round-trips*.

### 4.2 The fix — make check+act ONE atomic operation

- **Redis** (single-threaded → a Lua script runs uninterrupted). Actual `fillSquad` script:
  ```lua
  if redis.call('SISMEMBER', members_key, player) == 1 then return 0 end   -- idempotent
  local count = tonumber(redis.call('GET', count_key) or '0')
  if count >= cap then return -1 end                                       -- FULL: reject
  redis.call('SADD', members_key, player); count = redis.call('INCR', count_key)
  if count >= cap then return 2 end                                        -- now full
  return 1                                                                 -- room remains
  ```
- **Postgres** (the launch): `UPDATE lobbies SET status='launched' WHERE lobby_id=$1 AND
  status='filling' RETURNING lobby_id;` — zero rows ⇒ someone already launched ⇒ no-op.

**Why >4 is impossible:** the store serializes concurrent writers on the one key. The second
writer runs *after* the first completes and sees `count=4`, so its `>= cap` check rejects it.
**There is no window** — check and increment are one uninterruptible step. *Proven:* 100
goroutines racing one squad → exactly 4 admitted, 96 rejected (`TestFillSquad_NoOversell`).

### 4.3 Optimistic vs Pessimistic — decided by **contention per key**, not total volume

> **Optimistic wins when conflicts are RARE; pessimistic wins when conflicts are COMMON or
> the op is too expensive to redo.**

- **Squad-fill / lobby-fill → OPTIMISTIC** (conditional write, retry the rare loser). Writes
  spread across thousands of keys → collision on any single key is near-zero. Pessimistic
  here would re-create the blocking bottleneck of §1.1(1).
- **Find-open-squad/lobby** is itself check-then-act, so its only safe form is the same
  optimism: `SRANDMEMBER` a candidate → attempt the atomic fill → on `ErrFull` drop it from
  the open-set and retry another; after a few losses **force-create** a fresh one (a
  forward-progress guarantee — see the liveness note in §12).
- **Lobby-launch → not a throughput problem → needs IDEMPOTENCY** (§4.4): two things rarely
  launch the *same* lobby, but a double-launch is catastrophic.

### 4.4 Idempotency = the same weapon, worn differently

`UPDATE lobbies SET status='launched' WHERE status='filling' RETURNING` — first caller flips
it and proceeds; every retry matches **zero rows** and no-ops. Plus `matches.lobby_id UNIQUE`
as a second, DB-level guard. Fire the launch a hundred times → it launches once.

> This single idea (§4) also defeats the **zombie owner** (§11) and turns Kafka's
> **at-least-once** delivery into **exactly-once effect** (§10). First concept, last needed.

---

## 5. State Machine

```
   player / party arrives
          │
          ▼
   ┌──────────────┐   overflow waits here = BACKPRESSURE (a spike = a longer queue, not a crash)
   │   QUEUED      │
   └──────┬───────┘
   atomic assign to a squad (INCR-if-<4, optimistic); a party atomically seeds ONE squad
          ▼
   ┌──────────────┐   ad-hoc squad = ephemeral (Redis); party membership = durable (Postgres)
   │ SQUAD_FORMING│   heartbeats keep members alive; a dead member is removed (reaper)
   └──────┬───────┘
   squad FULL (or a locked party) → atomic assign squad to a lobby (INCR-if-<25 squads)
          ▼
   ┌──────────────┐   decaying-floor DEADLINE armed in the Redis lobby_deadlines ZSET (durable)
   │ LOBBY_FILLING│   a member disconnect just shrinks the squad; the lobby carries on (§3.3)
   └──────┬───────┘
   deadline fires AND count ≥ tier floor (or hard-cap bot-fill)
          ▼
   ┌──────────────┐   idempotent conditional write, in ONE Postgres txn with the outbox event
   │  LAUNCHED     │
   └──────┬───────┘
   outbox row → relay → ═══ KAFKA: match-lifecycle (12 partitions, keyed by lobby_id) ═══
                          │                    │                       │
                          ▼                    ▼                       ▼
                  game-server allocator   dashboard event-log     (retry topic → DLQ
                  (idempotent, dedup)     (own offset)             on consumer failure)
```

A lobby below its floor at a deadline **advances a tier and re-arms** (it does not unwind).
There is no migration path — a placed player stays in their lobby (§3.3).

**Match completion → re-queue (the population cycles).** A launched match runs for
`matchDuration` (10 min, scaled by `ENACT_DECAY_SCALE`), then its players go **back into
matchmaking** so the population is self-sustaining. At launch we snapshot a *re-queue plan*
(each squad's real members + region/bucket + party id/lock) to Redis and schedule the match in
a `match_completions` ZSET. A completion loop (same atomic-claim pattern as the deadline loop)
flips the match `active → completed` (idempotent) and re-queues each entity **exactly as it
originally queued**: a party via `JoinParty` (same members + lock), solo players via `Join`;
**bots are not re-queued** (§3.4). Reuses the existing atomic/idempotent join path, so re-queue
is not a special case. If the Redis plan is lost on a crash, players simply don't auto-re-queue
— no correctness impact.

---

## 6. The Dual-Write Problem & the Transactional Outbox (§9 backbone)

The launch must do two things that other systems need to know about: change durable state
(the match record) **and** emit an event. Doing them as two separate writes — "write the DB,
then publish to Kafka" — is a **dual write**: a crash between them leaves the DB and the event
stream permanently out of sync. There is no transaction spanning Postgres and Kafka.

**Solution — the transactional outbox:** write the state change **and** an outbox event row
in **one Postgres transaction**. They commit atomically; there is no partial state. A separate
**relay** then publishes unpublished outbox rows to Kafka and marks them published
(at-least-once; consumers are idempotent → exactly-once *effect*). This is the concrete
answer to "why CDC/outbox instead of dual writes." (Debezium CDC on the outbox is the
production alternative; we use a small Go relay to keep the local system dependency-light —
same guarantees, one fewer moving part.)

**Consistency model — approximate gate + authoritative commit.** The Redis lobby count is a
fast, eventually-consistent **gate** ("this lobby *looks* ready → attempt a launch"); the
launch itself is the authoritative, idempotent Postgres write. A stale gate can cost a
**wasted launch attempt**, never a wrong outcome. This is why we don't keep Redis perfectly
fresh with synchronous dual-writes.

> **What we deliberately did NOT build:** a cross-lobby player-migration saga. An earlier
> design routed a starving player `lobby_A → matchmaking → lobby_B` through a "safe home
> state." We removed it: a placed player stays in their lobby, under-fill is tolerated (§3.3),
> and the decaying floor bounds wait time. Knowing *when a saga is unnecessary* is the point —
> we only reach for durable-intent + reconciliation when a step can't be made safe otherwise,
> and here it can't arise because there is no cross-store move.

---

## 7. Failure Detection (heartbeats / leases)

Lease-based liveness (`heartbeat.go`). Each active player has a death-deadline in the Redis
`player_deadlines` ZSET; every heartbeat pushes it to `now + hbTimeout`. A **reaper loop**
(1s) atomically claims lapsed players (`ZRANGEBYSCORE` + `ZREM` in one Lua — so multiple
reapers never double-process) and cleans up: atomic `SREM`+`DECR` from their squad
(idempotent, never negative) and marks them disconnected in Postgres.

- **interval ≠ timeout** (beat every 10s, dead after 30s = 3 missed beats → one dropped
  packet is not fatal).
- The **server clock** (`m.now`) decides "elapsed", never the client's.
- The interactive kill path (`ForceDisconnect`) runs the *same* cleanup immediately rather
  than waiting for the lease to lapse — the demo exercises the real disconnect path.

---

## 8. Storage Design (the full board — matches the migrations)

### 8.1 PostgreSQL — DURABLE source of truth
*Rule: survives a crash, or represents a promise/record.*

```sql
-- Authoritative player state (migrations/0001).
players(  player_id UUID PK, mmr INT, region TEXT,
          phase TEXT CHECK (phase IN ('team_building','matchmaking','lobby_assigned','in_match')),
          current_lobby_id UUID NULL, updated_at TIMESTAMPTZ )

-- A launched match is a permanent record. lobby_id UNIQUE = idempotent-launch guard.
matches(  match_id UUID PK, lobby_id UUID UNIQUE, player_ids UUID[], region TEXT,
          bot_count INT DEFAULT 0, launched_at TIMESTAMPTZ, status TEXT )

-- Lobby durable record + the target of the idempotent launch flip.
lobbies(  lobby_id UUID PK, region TEXT, rank_bucket TEXT,
          status TEXT CHECK (status IN ('filling','launched','compensated')), created_at TIMESTAMPTZ )

-- A pre-made party is a PROMISE => durable (migrations/0002). Ad-hoc squads are NOT here.
parties(  party_id UUID PK, member_ids UUID[], region TEXT, mmr INT,
          is_locked BOOL, created_at TIMESTAMPTZ )   -- 1..4 members

-- TRANSACTIONAL OUTBOX (migrations/0003): state change + event in ONE txn (no dual write).
-- A relay publishes unpublished rows to Kafka keyed by aggregate_id (lobby_id), then marks
-- published. aggregate_id preserves per-lobby order into the partitioned topic.
outbox(   id BIGSERIAL PK, aggregate TEXT, aggregate_id TEXT, event_type TEXT,
          payload JSONB, published BOOL DEFAULT false, created_at TIMESTAMPTZ )
```

> **No `squads` table, no per-player SLO column, no `migrations` saga table.** Squads are a
> transient computation (Redis, lost-on-crash = re-queue = shrug). There is no SLO clock and
> no cross-lobby migration (§3.3), so neither `queue_entered_at` nor a migration-intent table
> exists. Durability follows *semantics*: parties (a promise) and matches (a record) are
> durable; squads (a computation) are ephemeral.

### 8.2 Redis — EPHEMERAL hot path
*Rule: transient, high-frequency, disposable-if-lost, needs atomic ops.*

| Key / structure | Holds | Why Redis |
|---|---|---|
| `squad:{id}:count`, `squad:{id}:members` (SET) | squad membership + count | atomic `INCR`-if-<4 (Lua); ~seconds-lived; lose = re-queue |
| `lobby:{id}:squads` (SET), `lobby:{id}:count` | lobby's squads + count | atomic squad-into-lobby; player count derived from member sets |
| `lobby:{id}:meta` (HASH: `created_at`, `tier`, `bot_count`) | decay state | drives the decaying floor |
| `open_squads:{region}:{bucket}`, `open_lobbies:{region}:{bucket}` (SET) | the open-set to pick from | optimistic pick-or-create (§4.3) |
| `lobby_deadlines` (ZSET, score = fire-at) | when each lobby is due | **durable-enough timer**, NOT in matcher memory → a new owner reconstructs due lobbies after a rebalance (§11.2) |
| `player_deadlines` (ZSET), `player:{id}:squad` | liveness deadline + reverse lookup | reaper (§7) |

> Redis's "lose on crash" is *fine* for seconds-lived squads/lobbies (players re-queue) and
> *unacceptable* for a launched match (→ Postgres). Same reason ad-hoc squads are Redis but
> parties are Postgres.

### 8.3 Kafka — the EVENT LOG / backbone
Topic **`match-lifecycle`**, keyed by **`lobby_id`**, **12 partitions** (§10). Plus
`match-lifecycle.retry` and `match-lifecycle.dlq` (§10.2). KRaft mode (no ZooKeeper).

### 8.4 The read model — a DERIVED view (CQRS)
`internal/readmodel`: a background poller computes a dashboard snapshot into an in-memory
cache; `GET /stats` and the `/ws` WebSocket serve the **cache**, so dashboard reads never
contend with the write hot path. Eventually consistent — fine, because humans read the view;
the matcher reads authoritative state. It **blends** the polled snapshot (live filling state,
which isn't event-sourced) with **Kafka-consumer-derived facts** (provisioned count, the
event-log ring) — realistic CQRS. `compute()` is the seam: it could be swapped for a fully
Kafka-fed view without touching handlers or UI.

---

## 9. Event Backbone — Outbox → Relay → Kafka

### 9.1 Why an event log (not direct calls)
When a lobby launches, several things must know: allocate a game server, update the read
model, record analytics. Direct calls couple the matcher to every consumer's uptime and to
its own knowledge of who listens. The event log decouples them: the matcher appends ONE event
and is done; **independent consumers** each read at their own offset. A slow/down consumer
doesn't block others or the producer; adding a consumer needs zero matcher changes; and the
log is **replayable** (reset a consumer group → rebuild its state from history — verified).

### 9.2 Events (derived from state transitions, filtered by "who consumes this")
| Event | Emitted on | Consumers |
|---|---|---|
| `match.launched` | `LOBBY_FILLING → LAUNCHED` (in the launch txn) | allocator → provision · event-log → dashboard |

High-frequency internal ticks (squad-count changes, heartbeats) are **not** events — they
stay in Redis. Not everything is an event; not every event is durable.

### 9.3 Data-flow direction (non-negotiable)
```
Postgres (truth) + outbox  --[one atomic txn]-->  relay  -->  Kafka  -->  consumers
```
Consumers are downstream of the log; the matcher never waits on them.

---

## 10. Kafka Topic, Partitioning & Failure Handling

### 10.1 Partitioning — key = `lobby_id`, 12 partitions
- **Why `lobby_id`:** a lobby's lifecycle events must stay ordered; Kafka orders within a
  partition only, so keying by lobby puts a lobby's events on one partition, in order.
- **Why 12:** partition count caps consumer parallelism (≤1 consumer per partition per group)
  — 12 is comfortable headroom. Increasing it later remaps `hash(key)%N` and breaks keyed
  ordering, so we slightly over-provision up front rather than repartition a live topic. Not
  200, because partitions cost files/replication/rebalance overhead for parallelism we'll
  never use.
- **Hot partitions:** `lobby_id` is safe — lobbies are numerous and short-lived, so the hash
  spreads load. (Partitioning by `region` would create hot partitions — rejected.)

### 10.2 Retry topic + DLQ — DIFFERENT stages, DIFFERENT behavior
```
transient failure → RETRY topic (auto re-attempt, escalating; commit the original offset so
                                  the partition head advances → NO head-of-line blocking)
   → still failing after N attempts = POISON
      → DEAD LETTER QUEUE (quarantine; NOT retried; surfaced on the dashboard for a human)
```
They cannot be the same place — one auto-retries, one deliberately stops. Sending a transient
failure to the DLQ would abandon work that would have recovered. *Verified live:* injected
poison → DLQ, `provisioned=0`; injected transient → retried once → recovered, `provisioned=1`.

### 10.3 Exactly-once effect on at-least-once delivery
Kafka is at-least-once; a consumer may re-read after a crash/rebalance. We don't fight for
exactly-once delivery — we make consumers **idempotent** (the allocator dedups on `lobby_id`)
→ at-least-once delivery + idempotent consumer = exactly-once *effect*.

---

## 11. Multi-Node Coordination — Partitioned Ownership

Run **N matcher nodes** (one node = a SPOF). Each lobby's timer needs exactly one owner.

### 11.1 Chosen: partitioned ownership via Kafka consumer groups (not a leader)
- **Why not a single leader:** caps throughput at one node + adds a failover gap.
- Each node joins the `matcher-nodes` consumer group on `match-lifecycle`; Kafka assigns it a
  subset of the 12 partitions and **rebalances** on join/leave. A node owns the lobbies whose
  `hash(lobby_id) % 12` ∈ its partitions; its deadline loop skips un-owned lobbies (re-arms
  them for the owner). **One mechanism (Kafka partitioning) solves both ordering AND
  ownership** — no separate etcd/ZooKeeper. (We use kafka-go's low-level `ConsumerGroup`
  because it exposes `Generation.Assignments`; `PartitionFor` mirrors the `Hash` balancer math
  exactly so ownership aligns with how the relay keyed the event.)

### 11.2 Crash → rebalance → failover
- **Deadlines live in Redis** (`lobby_deadlines` ZSET), not matcher memory — an in-memory
  `time.AfterFunc` would die with the process and orphan the lobby. A new owner reconstructs
  due lobbies from Redis. *Verified live:* 2 nodes split `[2,3,4,6,7,9]`/`[0,1,5,8,10,11]`;
  killed node A → Kafka rebalanced → node B inherited all 12 and picks up A's deadlines.
- **Reprocessing** after a rebalance is made safe by idempotency (§10.3).

### 11.3 Zombie owner — defeated by idempotency, NOT fencing tokens
A GC-paused node can wake up thinking it still owns a lobby and try to launch it. The launch
is an idempotent conditional write (§4.4): the zombie's launch matches zero rows and no-ops.
**So fencing tokens are unnecessary** — idempotency is the backstop. (Fencing tokens would be
needed only for a non-idempotent side-effect with no dedup key; the game-server provisioning
call carries a dedup key, so it's idempotent too.)

---

## 12. Technology Justification (every tech earned)

| Tech | Earned by | Alternative rejected & why |
|---|---|---|
| **Go** | concurrency-heavy coordination service | Java/Rust — goroutines fit; simpler than Rust here |
| **PostgreSQL** | durable truth (players, matches, parties, outbox) | — |
| **Redis** | atomic ephemeral ops (squad/lobby counts), timers, open-sets | Postgres advisory locks — would block the hot path (§1.1) |
| **Kafka** | durable, replayable, multi-consumer log + partitioned ownership | RabbitMQ (no replay/retention/log semantics); Redis Streams (RAM-bound retention). Kafka's consumer-group + partition model *is* the ownership mechanism. |
| **Go relay** (outbox → Kafka) | ship outbox rows with no extra containers | Debezium/CDC — heavier (Kafka Connect JVM + logical replication); noted as the prod alternative |
| **WebSocket** | push live dashboard state | polling — wasteful, laggy |
| **Prometheus/Grafana/OTel** | *(future)* prove the SLO with numbers; trace a match | — |
| **K8s + Helm** | *(future)* run N matcher nodes; the ownership story | docker-compose — fine locally, doesn't demonstrate multi-node ownership |

**Liveness note (a real bug found and fixed):** the optimistic
pick-retry loop originally didn't drop a full target on `ErrFull`, so under heavy contention a
join could re-pick full squads/lobbies and exhaust its retries. **Correctness never broke**
(the atomic fill still never oversold) — it was a pure *liveness* failure, only visible under
load. Fix: drop the loser's target from the open-set and, after a few losses, force-create a
fresh one. Lesson: **optimistic concurrency guarantees safety, not progress** — you need an
explicit progress guarantee or a hot key starves the losers.

---

## 13. Common questions → sections

| Question | Section |
|---|---|
| Why Kafka not RabbitMQ/Redis Streams? | §8.3, §9.1, §12 |
| Why CDC/outbox instead of dual writes? | §6, §9 |
| Why choreography (events) not orchestration? | §9 (consumers react to a log) |
| How ensure idempotency? | §4.4, §10.3 |
| How handle retries / poison messages / DLQ? | §10.2 |
| What if a service/node crashes halfway? | §6 (outbox txn), §11.2 |
| How guarantee eventual consistency? | §6, §8.4 |
| How replay events? | §9.1 (verified: reset group → replay) |
| How partition topics? | §10.1 |
| What happens when consumers lag? | §10.2 (head-of-line), §8.4 (read model decoupled) |
| How scale to millions of events? | §10.1 partitions, §11 partitioned ownership, backpressure §3.3 |
| How prevent duplicate processing? | §10.3, §4.4 |
| Distributed locks / leader election / fencing? | §11 (partitioned ownership; idempotency > fencing) |

Every one of these has a **live, demonstrable answer in the running system**.

---

## 14. What's Built (status)

**Steps 1–4 complete, driven live, all integration tests green** (`ENACT_IT=1 go test ./internal/matching`):

- **Atomic core** (`matcher.go`, `party.go`): `fillSquad` (INCR-if-<4 Lua), `seedSquadWithParty`
  (atomic add-N-iff-fits — a party never splits or overflows), `fillLobbyAndMaybeLaunch`
  (atomic squad-into-lobby + idempotent launch in one Postgres txn with the outbox event).
  Proven: 10k concurrent joins → 0 oversized squads, launched == distinct matches, 0 players
  in two squads; party top-up/idempotency/locked tests.
- **Decaying-floor timer** (`deadline.go`): Redis ZSET deadlines, 1s poll with atomic claim,
  tiers 75→60→bots, labeled bot-backfill. Verified live via `ENACT_DECAY_SCALE`.
- **Match completion → re-queue** (`completion.go`): a `match_completions` ZSET + poll loop;
  on completion, players re-queue (parties re-formed with original members + lock, bots dropped)
  so the population cycles. Tested: `TestCompletion_ReQueuesPlayers`, `..._ReformsLockedParty`.
- **Heartbeats + reaper** (`heartbeat.go`): lease-based liveness, atomic idempotent squad-remove.
- **Event backbone** (`relay/`, `consumer/`): transactional outbox → Go relay → Kafka;
  independent allocator + event-log consumers; replay verified.
- **Retry + DLQ** (`consumer/retry.go`): transient → retry topic; poison → DLQ; fault injection.
- **Multi-node ownership** (`ownership/`): Kafka-consumer-group partition assignment; kill-node
  failover verified; zombie owner defeated by idempotent launch (no fencing).
- **Interactive console** (`api/dashboard.go`): drill lobbies → squads → players; spawn into
  region/bucket; kill a specific player; per-lobby countdown; Kafka event panel; fault buttons;
  node + owned-partitions in the header.

**Config:** `ENACT_PG_URL`, `ENACT_REDIS_ADDR`, `ENACT_HTTP_ADDR`, `ENACT_KAFKA_BROKERS`,
`ENACT_NODE_ID`, `ENACT_DECAY_SCALE`.

---

## 15. Open Items (the "victory lap" — optional, Tier-2)

- [ ] Observability: Prometheus/Grafana + an OTel trace spanning matcher → Kafka → allocator.
- [ ] Honest load-test numbers (throughput, p99) and a documented breaking point.
- [ ] K8s + Helm deploy (formalizes the multi-node ownership story).
- [ ] Party-vs-ad-hoc *disconnect* nuance (locked party plays short / unlocked backfills) —
      currently a disconnect just shrinks the squad and the lobby carries on (§3.3), which is
      correct; the party-specific reaction is a polish item.

---

## Appendix A — The one-paragraph elevator version

> Enact is a squad-based battle-royale **matchmaking control plane** in Go. Players queue solo
> or as parties; the engine forms up-to-100-player lobbies that launch on a **time-decaying
> viability floor** (bot-backfilled, labeled, at the hard cap). Correctness rests on **atomic
> conditional writes** (no oversized squads, idempotent launches), a **two-store split** (Redis
> for ephemeral hot state, Postgres for durable truth) kept consistent by a **transactional
> outbox → relay → Kafka** pipeline (no dual writes), and **partitioned ownership via Kafka
> consumer groups** across N nodes (no single leader; zombie owners are harmless because every
> side-effect is idempotent, so no fencing tokens). A placed player is never migrated —
> under-fill is tolerated and the decaying floor bounds wait time. The read model is CQRS
> (dashboard reads never touch the hot path), and retry-topic/DLQ handle consumer failures.
> Every design decision is demonstrable live in the running system.
