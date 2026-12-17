-- Dummy data: adds :rows records spread over four entity types and the last 365 days.
-- Numbering continues from the highest existing id, so re-running adds rows with new, unique keys.
-- Usage: psql -v rows=500000 -f db/seed.sql
INSERT INTO archival.archive_records (record_key, entity_type, payload, created_at)
SELECT
    t.entity_type || '-' || lpad(g::text, 8, '0'),
    t.entity_type,
    jsonb_build_object(
        'customer_id', 1000 + (g * 7919) % 5000,
        'amount',      round((10 + random() * 990)::numeric, 2),
        'currency',    (ARRAY['USD','EUR','GBP','INR'])[1 + g % 4],
        'status',      (ARRAY['NEW','PAID','SHIPPED','CLOSED','CANCELLED'])[1 + (g * 31) % 5],
        'region',      (ARRAY['us-east','us-west','eu-central','ap-south'])[1 + (g * 13) % 4],
        'notes',       md5(g::text)
    ),
    now() - (random() * interval '365 days')
FROM (SELECT coalesce(max(id), 0) AS base FROM archival.archive_records) b
CROSS JOIN LATERAL generate_series(b.base + 1, b.base + :rows) AS g
CROSS JOIN LATERAL (
    SELECT (ARRAY['order','invoice','shipment','customer'])[1 + g % 4] AS entity_type
) t;
