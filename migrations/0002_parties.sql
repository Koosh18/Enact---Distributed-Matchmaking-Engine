-- Parties (DESIGN.md §2, §8.1). A pre-made party is a PROMISE => durable in Postgres,
-- unlike ad-hoc squads (ephemeral, Redis). This is durability-by-semantics: two things
-- that look alike in the data model (a group of <=4 players) have different durability
-- because they MEAN different things.
CREATE TABLE IF NOT EXISTS parties (
    party_id   UUID PRIMARY KEY,
    member_ids UUID[] NOT NULL,
    region     TEXT   NOT NULL,
    mmr        INT    NOT NULL,          -- party MMR (Step 1: representative; avg/max is a Step 2 refinement)
    is_locked  BOOLEAN NOT NULL DEFAULT false,   -- locked => own closed squad, no random fill
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (cardinality(member_ids) BETWEEN 1 AND 4)
);
