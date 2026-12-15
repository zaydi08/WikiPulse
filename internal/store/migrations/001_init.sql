-- 001: core tables.
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Every article edit we've seen (all wikis). A TimescaleDB "hypertable" looks
-- like one table but is stored as one chunk per day. Queries for "the last hour"
-- only touch today's chunk, and dropping old data is deleting whole chunks
-- (instant) instead of DELETE-ing millions of rows.
CREATE TABLE IF NOT EXISTS edits (
    event_id        uuid        NOT NULL,  -- meta.id: unique per event
    event_time      timestamptz NOT NULL,  -- meta.dt: when the edit happened
    wiki            text        NOT NULL,
    title           text        NOT NULL,
    user_name       text        NOT NULL,
    is_bot          boolean     NOT NULL,
    is_unregistered boolean     NOT NULL,  -- temporary account or IP
    edit_type       text        NOT NULL,  -- 'edit' | 'new'
    rev_id          bigint,
    rev_parent      bigint,
    len_old         integer,
    len_new         integer,
    is_revert       boolean     NOT NULL DEFAULT false,
    reverted_user   text,
    comment         text,
    -- The primary key makes re-delivered events no-ops (ON CONFLICT DO NOTHING).
    -- Hypertables require the partitioning column in every unique index.
    PRIMARY KEY (event_id, event_time)
);
SELECT create_hypertable('edits', by_range('event_time', INTERVAL '1 day'), if_not_exists => TRUE);

-- One row per incident (spike / edit war / vandalism burst). The processor emits
-- the same alert_id again when an incident grows, so writes are upserts.
CREATE TABLE IF NOT EXISTS detections (
    alert_id      text        PRIMARY KEY,
    kind          text        NOT NULL CHECK (kind IN ('spike', 'edit_war', 'vandalism')),
    wiki          text        NOT NULL,
    title         text        NOT NULL,
    started_at    timestamptz NOT NULL,             -- event time the incident began
    last_at       timestamptz NOT NULL,             -- event time of the latest update
    stored_at     timestamptz NOT NULL DEFAULT now(), -- wall clock of first write (latency metric)
    updates       integer     NOT NULL DEFAULT 0,
    peak_edits    integer,
    editors       integer,
    expected      double precision,
    z             double precision,
    reverts       integer,
    participants  text[],
    payload       jsonb       NOT NULL
);
-- The live feed: "newest incidents first", optionally of one kind.
CREATE INDEX IF NOT EXISTS detections_last_at_idx      ON detections (last_at DESC);
CREATE INDEX IF NOT EXISTS detections_kind_last_at_idx ON detections (kind, last_at DESC);
-- "Has this article had incidents before?"
CREATE INDEX IF NOT EXISTS detections_article_idx      ON detections (wiki, title, started_at DESC);
