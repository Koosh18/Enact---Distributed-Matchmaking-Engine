# Enact — Distributed Matchmaking Engine

Squad-based battle-royale **matchmaking control plane**. See [`docs/DESIGN.md`](docs/DESIGN.md)
for the full architecture and the *why* behind every decision.

## Status: Step 1 — the atomic core (in progress)

Building correctness-first. The current slice: players join → atomic squad-fill →
atomic lobby-fill → idempotent launch. No timers/Kafka/UI yet (Steps 2–4).

## Run it

```bash
# 1. bring up local infra (Postgres + Redis + Kafka)
docker compose up -d

# 2. apply the schema
go run scripts/migrate.go

# 3. run the service (single node)
go run ./cmd/matchmaker            # listens on :8080

# 3b. OR run TWO nodes to see partitioned ownership + kill-node failover (§11)
ENACT_NODE_ID=A ENACT_HTTP_ADDR=:8080 go run ./cmd/matchmaker &
ENACT_NODE_ID=B ENACT_HTTP_ADDR=:8081 go run ./cmd/matchmaker &
# each dashboard header shows which of the 12 lobby-partitions that node owns;
# kill one node -> Kafka rebalances -> the survivor inherits all 12.

# 4. open the live dashboard
open http://localhost:8080         # chaos dashboard: spawn players, kill a player,
                                   # watch lobbies fill + "double-books: 0" hold
```

### The demo (the whole pitch)

1. Open `http://localhost:8080`.
2. Click **+ 5k players** → watch queue depth spike, lobbies fill against their decay tiers,
   matches launch, and **double-books stay 0**.
3. Click **Kill a player** → that player stops heartbeating; ~30s later the reaper reaps them,
   their squad decrements — and double-books is still 0.
4. Everything is served from a cached snapshot (read model, §8.4), so the dashboard never
   touches the matching hot path.

### Or drive it by hand

```bash
curl -sXPOST 'localhost:8080/sim/spawn?n=5000'      # spawn load
curl -s localhost:8080/stats                        # snapshot
curl -sXPOST localhost:8080/sim/kill                # chaos: kill a player's heartbeat
```

## The proof (Tier 0 deliverable)

The adversarial concurrency test fires 10k concurrent joins and asserts:
**no oversized squads, no double-launches, no player in two squads.**

```bash
docker compose up -d
go run scripts/migrate.go
ENACT_IT=1 go test ./internal/matching -run TestConcurrentJoins -v
```

If your atomic conditional writes are correct, it passes. If there's any
read-modify-write window, it finds it.

## Layout

```
cmd/matchmaker      service entrypoint (HTTP)
internal/store      Postgres + Redis connection setup (plumbing)
internal/matching   THE ATOMIC CORE — matcher.go has the TODO(you) functions
internal/api        REST edge (POST /queue/join)
migrations          SQL schema
scripts/migrate.go  migration runner
```

## What's yours to implement

`internal/matching/matcher.go` has two `TODO(you)` functions with full contracts:
- `fillSquad` — atomic INCR-if-<4 (Redis Lua)
- `fillLobbyAndMaybeLaunch` — atomic squad-into-lobby + idempotent launch (Redis + Postgres)

plus `pickOpenSquad` / `pickOpenLobby` (find-or-create, optimistic-retry-on-loss).
