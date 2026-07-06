-- Transactional OUTBOX (DESIGN.md §9). The launch writes the match row AND an outbox event
-- row in ONE Postgres transaction — so the state change and "an event to publish" commit
-- atomically. No dual write: we never "write DB, then separately publish and maybe crash."
-- A relay (internal/relay) reads unpublished rows and produces them to Kafka, then marks
-- them published (at-least-once; consumers are idempotent). This is the "why CDC/outbox
-- instead of dual writes" answer, made concrete.
CREATE TABLE IF NOT EXISTS outbox (
    id          BIGSERIAL PRIMARY KEY,        -- ordering + relay cursor
    aggregate   TEXT   NOT NULL,              -- e.g. 'lobby'
    aggregate_id TEXT  NOT NULL,              -- the partition key (lobby_id) — preserves per-lobby order
    event_type  TEXT   NOT NULL,              -- 'match.launched', ...
    payload     JSONB  NOT NULL,
    published   BOOLEAN NOT NULL DEFAULT false,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The relay polls this: unpublished rows in insertion order.
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox (id) WHERE published = false;
