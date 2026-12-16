-- Seed historical lots for repeatable partition and access-plan demonstrations.
INSERT INTO lots (id, title, start_cents, step_cents, closes_at, closed_at, price_cents, leader)
SELECT md5('partition-demo-' || lot_number)::uuid, 'Historical lot ' || lot_number,
       10000, 100, '2020-01-01T12:00:00Z', '2020-01-01T12:00:00Z', 22700, 'bidder-128'
FROM generate_series(1, 64) AS lot_number
ON CONFLICT (id) DO NOTHING;

INSERT INTO bids (lot_id, request_id, bidder, amount_cents, accepted_at)
SELECT md5('partition-demo-' || lot_number)::uuid,
       md5('partition-demo-bid-' || bid_number)::uuid, 'bidder-' || bid_number,
       9900 + 100 * bid_number, '2020-01-01T11:00:00Z'::timestamptz + bid_number * interval '1 second'
FROM generate_series(1, 64) AS lot_number
CROSS JOIN generate_series(1, 128) AS bid_number
ON CONFLICT (lot_id, request_id) DO NOTHING;

VACUUM (ANALYZE) bids;

SELECT tableoid::regclass AS partition, count(*) AS bid_count
FROM bids GROUP BY tableoid ORDER BY partition;

EXPLAIN (ANALYZE, BUFFERS)
SELECT request_id, bidder, amount_cents, accepted_at
FROM bids WHERE lot_id = md5('partition-demo-1')::uuid
ORDER BY amount_cents DESC LIMIT 50;
