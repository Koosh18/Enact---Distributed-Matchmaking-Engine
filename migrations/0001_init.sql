-- Step 1 subset of the storage board (DESIGN.md §8.1).
-- Only the durable tables the atomic core needs. Outbox/migrations/parties come later.

CREATE TABLE IF NOT EXISTS players (
    player_id        UUID PRIMARY KEY,
    mmr              INT  NOT NULL,
    region           TEXT NOT NULL,
    phase            TEXT NOT NULL DEFAULT 'matchmaking'
                       CHECK (phase IN ('team_building','matchmaking','lobby_assigned','in_match')),
    current_lobby_id UUID NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS lobbies (
    lobby_id    UUID PRIMARY KEY,
    region      TEXT NOT NULL,
    rank_bucket TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'filling'
                  CHECK (status IN ('filling','launched','compensated')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A launched match is a PERMANENT record. lobby_id UNIQUE is the idempotent-launch guard:
-- a second launch for the same lobby violates the unique constraint => provably launch-once.
CREATE TABLE IF NOT EXISTS matches (
    match_id    UUID PRIMARY KEY,
    lobby_id    UUID NOT NULL UNIQUE,
    player_ids  UUID[] NOT NULL,
    region      TEXT NOT NULL,
    bot_count   INT NOT NULL DEFAULT 0,
    launched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    status      TEXT NOT NULL DEFAULT 'active'
);
