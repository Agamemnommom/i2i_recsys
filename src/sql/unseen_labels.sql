-- Diagnostic targets only. Metadata at contact time is never passed to retrieval or ranking.
WITH unseen AS (
    SELECT DISTINCT e.user_id, e.item_id, e.microcat_id, e.region_id
    FROM events e SEMI JOIN queries USING (user_id) ANTI JOIN items USING (item_id)
    WHERE e.action=2 AND e.ts >= {cut} AND e.ts < {cut} + {day}
)
SELECT DISTINCT q.q, u.item_id FROM unseen u JOIN queries q USING (user_id, microcat_id, region_id)
WHERE u.item_id <> q.anchor_item_id
