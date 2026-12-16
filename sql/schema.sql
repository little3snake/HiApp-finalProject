-- run this file with psql via start.ps1
-- in pgadmin query tool, skip this file and use sql queries on the selected database
-- \gexec, \connect and \ir are psql commands

SELECT 'CREATE DATABASE auction' WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = 'auction'
) \gexec
SELECT 'CREATE DATABASE notifications' WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = 'notifications'
) \gexec

\connect auction
CREATE TABLE IF NOT EXISTS lots (
    id UUID PRIMARY KEY,
    title TEXT NOT NULL,
    start_cents INT8 NOT NULL CHECK (start_cents > 0),
    step_cents INT8 NOT NULL CHECK (step_cents > 0),
    closes_at TIMESTAMPTZ NOT NULL,
    closed_at TIMESTAMPTZ,
    price_cents INT8,
    leader TEXT,
    CHECK ((price_cents IS NULL) = (leader IS NULL)),
    CHECK (price_cents IS NULL OR price_cents >= start_cents)
);
CREATE INDEX IF NOT EXISTS lots_due ON lots (closes_at) WHERE closed_at IS NULL;

CREATE TABLE IF NOT EXISTS bids (
    lot_id UUID NOT NULL REFERENCES lots(id),
    request_id UUID NOT NULL,
    bidder TEXT NOT NULL,
    amount_cents INT8 NOT NULL CHECK (amount_cents > 0),
    accepted_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (lot_id, request_id)
) PARTITION BY HASH (lot_id);
CREATE TABLE IF NOT EXISTS bids_p0 PARTITION OF bids FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE IF NOT EXISTS bids_p1 PARTITION OF bids FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE IF NOT EXISTS bids_p2 PARTITION OF bids FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE IF NOT EXISTS bids_p3 PARTITION OF bids FOR VALUES WITH (MODULUS 4, REMAINDER 3);
CREATE INDEX IF NOT EXISTS bids_history ON bids (lot_id, amount_cents DESC)
    INCLUDE (request_id, bidder, accepted_at);

\ir place_bid.sql

CREATE TABLE IF NOT EXISTS outbox (
    event_id UUID PRIMARY KEY,
    lot_id UUID NOT NULL UNIQUE REFERENCES lots(id),
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (created_at, event_id)
    WHERE published_at IS NULL;

\ir close_auction.sql

\connect notifications
CREATE TABLE IF NOT EXISTS winner_notifications (
    event_id UUID PRIMARY KEY,
    lot_id UUID NOT NULL UNIQUE,
    bidder TEXT NOT NULL,
    amount_cents INT8 NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
