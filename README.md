# Enact

**A distributed matchmaking control plane for squad-based battle royale.**

Enact is not a game — it is the coordination layer a game would call. Players queue solo or as pre-made parties; the engine packs them into squads of four, lobbies of up to 100, and launches matches on a **time-decaying viability floor** (with labeled bot backfill at the hard cap). Every hard property — no double-booking, no double-launch, crash survival — reduces to one idea: **the atomic conditional write**.

The live dashboard's star metric is **`double-books: 0`**. Under 5k concurrent joins, player disconnects, Kafka failures, and node crashes, it stays there.

## 🎥 Demo & System Walkthrough

Watch Enact process thousands of concurrent player joins, form balanced squads and lobbies, recover from failures, and maintain **`double-books: 0`** throughout the simulation.

👉 **[Watch the Demo Video](https://drive.google.com/file/d/11CQQLgPPA9vVYDgyE5vFGD8aJ4cip_dL/view?usp=sharing)**
---

## At a glance

| | |
|---|---|
| **Language** | Go 1.25 |
| **Hot path** | Redis (Lua scripts — atomic squad/lobby fills) |
| **Durable truth** | Postgres (lobbies, matches, parties, transactional outbox) |
| **Event log** | Kafka 7.6 KRaft → relay → allocator / read-model / retry / DLQ |
| **Scale model** | N matcher nodes, no leader — partition ownership via Kafka consumer groups |
| **Proof** | 10k concurrent joins integration test — zero oversized squads, zero double-launches |

---

## Architecture

```
  client ──REST──▶ Matcher (N nodes) ──Lua──▶ Redis   squads · lobbies · timers · heartbeats
                       │
                       ├─ deadline loop (decaying floor: 75 → 60 → 50 + bots)
                       ├─ reaper loop   (lease-based disconnect cleanup)
                       │
                       └─ launch: ONE Postgres txn { match row + outbox row }
                                          │
                               relay ─────┴──▶ Kafka  match-lifecycle  (12 partitions, key=lobby_id)
                                                 │              │                │
                                           allocator      event-log         retry topic → DLQ
                                          (idempotent)    (dashboard)       (fault injection demo)

  ownership: matcher nodes join consumer group "matcher-nodes" → each owns a partition slice
             → Kafka rebalances on crash → survivor inherits Redis deadlines (no fencing needed;
               launch is idempotent)
```

**Two stores by semantics:** Redis holds ephemeral hot state (queue position, squad membership, countdown timers). Postgres holds durable truth (launched matches, party promises, outbox events). They stay consistent through a **transactional outbox** — state change and event commit in one transaction, so there is no dual write.

Full decision log with rejected alternatives: [`docs/DESIGN.md`](docs/DESIGN.md).

---

## Quick start

**Prerequisites:** Docker, Go 1.25+

```bash
# 1. Infra
docker compose -f docker-compose.yml up -d
sleep 8
go run scripts/migrate.go

# 2. Run (single node)
ENACT_NODE_ID=A ENACT_HTTP_ADDR=:8080 ENACT_DECAY_SCALE=0.05 go run ./cmd/matchmaker

# 3. Dashboard
open http://localhost:8080
```

`ENACT_DECAY_SCALE=0.05` compresses lobby tier deadlines (~6s / ~12s / ~15s) so demos don't wait 2–5 minutes. Production default is `1.0`.

### Multi-node (partition ownership + failover)

```bash
# Terminal A
ENACT_NODE_ID=A ENACT_HTTP_ADDR=:8080 ENACT_DECAY_SCALE=0.05 go run ./cmd/matchmaker

# Terminal B
ENACT_NODE_ID=B ENACT_HTTP_ADDR=:8081 ENACT_DECAY_SCALE=0.05 go run ./cmd/matchmaker
```

Each dashboard header shows `node X · owns N/12`. Kill one node (Ctrl-C) — after ~10s Kafka session timeout, the survivor inherits all 12 partitions and picks up in-flight lobby deadlines from Redis.

---

## Live demo

Open **http://localhost:8080** — a chaos console with real-time WebSocket updates.

| Action | What it proves |
|---|---|
| **+ spawn 5k** | Atomic fills under load; `double-books` stays 0 |
| **✕ kill player** | Disconnect path; lobby survives under-full |
| **Spawn 40 into `us-east` / `diamond`** | Decaying floor → bot backfill → launch |
| **inject transient / poison** | Retry topic vs DLQ — different failure classes, different destinations |
| **Kill a matcher node** | Partition rebalance; no match lost, no double launch |

```bash
curl -sXPOST 'localhost:8080/sim/spawn?n=5000'
curl -s localhost:8080/stats | python3 -m json.tool
curl -sXPOST 'localhost:8080/fault/poison?n=2'
curl -sXPOST 'localhost:8080/sim/spawn?n=80&region=us-east&bucket=gold'
```

### Reset state (clean demo run)

```bash
docker exec enact-redis redis-cli FLUSHDB
docker exec enact-postgres psql -U enact -d enact -c \
  "TRUNCATE players,lobbies,matches,parties,outbox;"
```

To also reset Kafka offsets and consumer groups, recreate topics with 12 partitions — see
[`docs/DESIGN.md`](docs/DESIGN.md) §14.

---

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/queue/join` | Solo player joins matchmaking `{player_id, region, mmr}` |
| `POST` | `/party` | Pre-made party queues together `{party_id, members[], region, mmr, is_locked}` |
| `POST` | `/heartbeat` | Client liveness signal `{player_id}` |
| `GET` | `/stats` | Dashboard snapshot (CQRS read model + Kafka facts) |
| `GET` | `/ws` | WebSocket — pushes combined payload every 1s |
| `GET` | `/events` | Recent `match.launched` events from Kafka |
| `POST` | `/sim/spawn?n=&region=&bucket=` | Demo load generator |
| `POST` | `/sim/kill?player=` | Force-disconnect a player |
| `POST` | `/fault/transient?n=` | Inject N transient allocator failures |
| `POST` | `/fault/poison?n=` | Inject N permanent failures → DLQ |
| `GET` | `/healthz` | Liveness probe |

---

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `ENACT_PG_URL` | `postgres://enact:enact@localhost:5432/enact?sslmode=disable` | Postgres connection |
| `ENACT_REDIS_ADDR` | `localhost:6379` | Redis connection |
| `ENACT_KAFKA_BROKERS` | `localhost:9092` | Kafka broker list (comma-separated) |
| `ENACT_HTTP_ADDR` | `:8080` | HTTP listen address |
| `ENACT_NODE_ID` | derived from HTTP addr | Shown on dashboard; used in ownership group |
| `ENACT_DECAY_SCALE` | `1.0` | Scales lobby tier ages (demo: `0.05`) |

---

## Correctness proof

The adversarial concurrency test fires **10,000 concurrent joins** and asserts:

- no squad exceeds 4 members
- no lobby launches twice
- no player appears in two squads

```bash
docker compose -f docker-compose.yml up -d
go run scripts/migrate.go
ENACT_IT=1 go test ./internal/matching -run TestConcurrentJoins -v
```

Additional integration tests (require `ENACT_IT=1`):

```bash
ENACT_IT=1 go test ./internal/matching -v
```

---

## Project layout

```
cmd/matchmaker/          Service entrypoint — wires matcher, relay, consumers, dashboard
internal/
  matching/              Atomic core: squad fill, lobby fill, launch, deadlines, heartbeats, parties
  ownership/             Kafka consumer-group partition ownership across matcher nodes
  relay/                 Transactional outbox → Kafka producer
  consumer/              Allocator (idempotent), retry/DLQ, event log
  readmodel/             CQRS dashboard snapshot (polls Redis + Postgres)
  api/                   REST edge + live chaos dashboard (WebSocket)
  sim/                   Load generator + chaos controller for demos
  store/                 Postgres + Redis connection setup
migrations/              SQL schema (players, lobbies, matches, parties, outbox)
scripts/migrate.go       Migration runner
docs/
  DESIGN.md              Full architecture — decisions and rejected alternatives
docker-compose.yml       Postgres 16 · Redis 7 · Kafka 7.6 (KRaft)
```

---

## Design highlights

| Question | Answer |
|---|---|
| Why zero double-books? | Every capacity check is one atomic conditional write — no read-then-write window |
| Why tolerate under-full lobbies? | A fast slightly-smaller game beats a perfect game that never launches |
| Why outbox instead of dual writes? | State change + event in one Postgres txn — can't half-fail |
| Why Kafka? | Replay, independent multi-consumer offsets, partition assignment = ownership |
| Retry vs DLQ? | Transient auto-recovers on retry topic; poison quarantines — different behavior, different place |
| No fencing tokens? | Launch is idempotent — a zombie owner's UPDATE matches zero rows and no-ops |
| Bots? | Labeled last resort at the hard cap; `bot_count` stored separately, never hidden in player list |

---

## What's built

- **Atomic core** — `fillSquad`, `seedSquadWithParty`, `fillLobbyAndMaybeLaunch` (Redis Lua + idempotent Postgres launch)
- **Decaying-floor timer** — Redis ZSET deadlines, tiered floors (75 → 60 → 50 + bots)
- **Heartbeats + reaper** — lease-based liveness, atomic disconnect cleanup
- **Transactional outbox → Kafka** — Go relay, no Debezium dependency for local demo
- **Retry + DLQ** — transient/poison fault injection with live dashboard counters
- **Multi-node ownership** — 12-partition consumer group, kill-node failover verified
- **Interactive dashboard** — drill lobbies → squads → players, spawn, kill, fault inject, partition view
