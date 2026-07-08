# Enact — Demo Video Script

**Target length: 5–7 minutes.** One job: show the invariants HOLDING while you inject chaos.
The emotional beat is always *"watch this NOT break."* `double-books: 0` is the star.

> Golden rule: **never show something you can't explain in one sentence.** If a panel is on
> screen, you're saying why it matters. Dead air on a metric = a question you can't answer.

---

## 0. Pre-flight (do this BEFORE you hit record — never record setup)

```bash
# clean infra
docker compose -f docker-compose.yml up -d          # postgres + redis + kafka
sleep 8
go run scripts/migrate.go
docker exec enact-redis redis-cli FLUSHDB
docker exec enact-postgres psql -U enact -d enact -c \
  "TRUNCATE players,lobbies,matches,parties,outbox;"
# fresh kafka topics (clean offsets so the demo starts from zero)
for t in match-lifecycle match-lifecycle.retry match-lifecycle.dlq; do
  docker exec enact-kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic $t 2>/dev/null
done; sleep 2
for t in match-lifecycle match-lifecycle.retry match-lifecycle.dlq; do
  docker exec enact-kafka kafka-topics --bootstrap-server localhost:9092 --create \
    --topic $t --partitions 12 --replication-factor 1
done
for g in matcher-nodes game-server-allocator dashboard-eventlog alloc-main alloc-retry; do
  docker exec enact-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group $g --delete 2>/dev/null
done
```

**Two terminals + a browser.** Use `ENACT_DECAY_SCALE=0.05` so lobby timeouts fire in ~6–15s
instead of 2–5 min (say this on camera — it's an honest demo speed-up, not a cheat).

```bash
# Terminal A — node A
ENACT_NODE_ID=A ENACT_HTTP_ADDR=:8080 ENACT_DECAY_SCALE=0.05 go run ./cmd/matchmaker
# Terminal B — node B (start it ~5s after A so you can narrate the rebalance)
ENACT_NODE_ID=B ENACT_HTTP_ADDR=:8081 ENACT_DECAY_SCALE=0.05 go run ./cmd/matchmaker
```
Browser: **http://localhost:8080** (node A's dashboard). Optionally a 2nd tab on `:8081`.

Rehearse the whole thing **twice** off-camera. The kill-node rebalance takes ~10–40s (Kafka
session timeout) — know that pause is coming so you can talk through it instead of freezing.

---

## 1. Cold open — the pitch (0:00–0:30)

**On screen:** the dashboard, empty, header showing `node A · owns 12/12`.

> "This is Enact — a squad-based battle-royale matchmaking engine. It forms 100-player lobbies
> from players and pre-made parties. The interesting part isn't that it matches people — it's
> that it never sells the same seat twice, launches every match exactly once, and survives
> node crashes and stream failures. That top-left counter, **double-books**, is the whole
> point: it stays at zero no matter what I do to the system. Let me try to break it."

*(Point at `double-books: 0`. Set the frame: everything after this is an attempt to move it.)*

---

## 2. Normal operation — form matches under load (0:30–1:30)

**Do:** set spawn = 5000, region/bucket = random → click **+ spawn** (or a few smaller bursts
so the panels animate).

**Narrate while it fills:**
> "I'm spawning 5,000 players across regions and skill buckets. Watch the queue — players get
> packed into squads of 4, squads into 100-player lobbies. Each lobby has a countdown timer to
> its launch deadline."

**Do:** expand one filling lobby → expand a squad → show the 4 player chips.
> "I can drill in: this is one lobby, its 25 squads, and the actual players in each squad.
> These are real rows in Redis and Postgres — not a mockup."

**Point at the tiles:**
> "Matches launched is climbing, players-waiting is draining, and **double-books is still
> zero** — under five thousand concurrent joins. The reason is the core invariant: every
> squad-fill and lobby-fill is a single atomic conditional write, so two players can never
> both claim the last seat."

---

## 3. Chaos #1 — kill a specific player (1:30–2:30)

**Do:** expand a *filling* lobby, find a full (4/4) squad, click the **✕** on one player.

**Narrate:**
> "Players disconnect. I'll kill this specific player — this stops their heartbeat and runs
> the real disconnect path immediately."

**Point:** that squad drops to **3/4** and gets a **`−1 left`** tag; the lobby stays alive.
> "Their squad dropped to three, tagged as having lost a member — but the lobby didn't unwind.
> This is a deliberate design choice: I tolerate under-full lobbies. A slightly-smaller game
> that launches now beats a perfect game that never launches. And critically — **double-books
> is still zero**. The disconnect is handled by a lease-based reaper: no heartbeat for 30
> seconds and you're removed, atomically."

---

## 4. The timeout / decaying floor (2:30–3:30)

**Do:** spawn a *small* batch into ONE partition so it can't fill — e.g. region `us-east`,
bucket `diamond`, n = 40. Expand it and watch the `⏱` countdown.

**Narrate:**
> "Here's a lobby that won't fill — only 40 players in this bracket. Watch its timer. A naive
> system either waits forever or drops these players. Enact uses a **decaying floor**: it
> needs 75 players in the first tier, 60 in the next, and at the final deadline it backfills
> with bots and launches anyway."

**When it launches (bot-filled):** point at the **bot backfill** tile.
> "It launched with 40 real players plus 10 bots. Notice I show the bot **count** and
> **seat-share**, not a vanity percentage — degradation is visible, never hidden. Bots are a
> disclosed last resort, not a way to fake the metric."

---

## 5. Chaos #2 — Kafka failures: retry vs DLQ (3:30–4:45)

This is the streaming story. **Do:** click **inject transient×3**, then spawn a batch to
launch a match.

**Narrate:**
> "When a match launches, the event goes through a transactional outbox to Kafka, and a
> game-server allocator consumes it. I just injected a *transient* failure — a temporary blip.
> Watch: the event goes to a retry topic, gets re-attempted, and succeeds — the server is
> provisioned. The retried counter ticked up; nothing dead-lettered."

**Point:** `retried / DLQ` tile shows `3 / 0`; `servers provisioned` climbs.

**Do:** click **inject poison×2**, spawn again.
> "Now a *poison* message — one that fails forever. This is different: after exhausting
> retries, it goes to the dead-letter queue for a human to inspect. It does NOT retry forever
> and does NOT block the partition behind it."

**Point:** `retried / DLQ` now shows a DLQ count; that tile turns red.
> "Retry and DLQ are deliberately different: transient failures auto-recover; poison messages
> quarantine. Sending a transient failure to the DLQ would abandon work that would've
> recovered — so they can't be the same place."

---

## 6. Chaos #3 — kill a whole node (the finale) (4:45–6:00)

**On screen:** both dashboards (or narrate node A's header). Node A `owns 6/12`, node B `owns 6/12`.

**Narrate:**
> "I'm running two matcher nodes. They don't use a leader — they split ownership through a
> Kafka consumer group. Node A owns six of the twelve lobby-partitions, node B owns the other
> six. Each node only manages the lobbies it owns."

**Do:** kill node B's terminal (Ctrl-C). Keep talking through the ~10–40s rebalance.
> "I'm killing node B. Kafka will detect it's gone after the session timeout and rebalance —
> node A should inherit all twelve partitions, and pick up node B's in-flight lobby deadlines,
> because those live in Redis, not in the dead process's memory."

**Point (when node A's header flips to `owns 12/12`):**
> "There it is — node A now owns all twelve partitions and is running the matches node B was
> responsible for. No match was lost, nothing double-launched. And I don't need fencing tokens
> for the crash window, because the launch is idempotent: even if both nodes briefly thought
> they owned a lobby, only the first launch takes effect — the second matches zero rows and
> no-ops."

**Land it:** point at `double-books: 0`.
> "Through five thousand concurrent joins, player disconnects, stream failures, and a node
> crash — **double-books never left zero.**"

---

## 7. The 45-second architecture beat (6:00–6:45)

Cut to a **single architecture diagram** (draw it once, screenshot it, or use the one below).
Trace the path with your cursor:

```
 client ──REST──▶ Matcher (N nodes) ──atomic Lua──▶ Redis (ephemeral: squads/lobbies/timers)
                      │
                      └─ launch: ONE Postgres txn { match row + outbox row }  (no dual write)
                                         │
                              relay ─────┘──▶ Kafka  match-lifecycle (12 partitions, key=lobby_id)
                                                │           │              │
                                          allocator    read-model    retry topic → DLQ
                                        (idempotent)   (CQRS, WS)
   ownership: nodes join a Kafka consumer group → each owns a partition-slice → rebalance on crash
```

> "Two stores by *semantics*: Redis for ephemeral hot state, Postgres for durable truth. They
> stay consistent through a transactional outbox — the state change and the event commit in
> one Postgres transaction, so there's no dual write to go wrong. Kafka is the event log:
> replayable, multi-consumer, and its partition assignment doubles as my node-ownership
> mechanism. Every hard property reduces to one idea — the atomic conditional write."

---

## 8. Close (6:45–7:00)

> "Everything you saw is a running behavior I can trigger live, not slides. The design doc
> walks through every decision and the alternative I rejected. Thanks for watching."

---

## Cheat-sheet: the one-liners to have memorized

| If they'd ask… | Say |
|---|---|
| Why zero double-books? | "Every capacity check is one atomic conditional write — no read-then-write window." |
| Why tolerate under-full lobbies? | "Fast slightly-smaller game > slow perfect game; the decaying floor bounds wait time." |
| Why outbox? | "State change + event in one Postgres txn — no dual write that can half-fail." |
| Why Kafka not a queue? | "Replay + independent multi-consumer offsets + partition assignment = my ownership mechanism." |
| Retry vs DLQ? | "Transient auto-recovers on a retry topic; poison quarantines. Different behavior → different place." |
| No fencing tokens? | "The launch is idempotent, so a zombie owner's launch no-ops. Fencing only if the side-effect weren't idempotent." |
| Bots? | "Labeled last resort at the hard cap; I show bot seat-share so degradation is visible." |

---

## Recording tips

- **Zoom the browser to ~125%** so tiles/counters are legible in the recording.
- Pre-open the two terminals side-by-side with the dashboard; don't fumble windows on camera.
- The kill-node rebalance has a real pause — **rehearse talking through it** (explain *why*
  it's pausing: "Kafka is waiting out the session timeout before it decides B is dead").
- If a burst is mid-flight when you glance at `/stats`, counts lag ~1s (read model refresh) —
  don't panic, just wait a beat.
- Keep the mouse still except when pointing — jittery cursors read as nervous.
- One clean take of each section, edit together. Don't try to nail 7 minutes live.
```
