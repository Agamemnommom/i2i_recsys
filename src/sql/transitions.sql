-- Directed edge A -> B: a buyer viewed A, then contacted B within one day.
-- Both events must already have arrived before the scoring cutoff.
CREATE TABLE transitions AS
WITH anchors AS (
    SELECT DISTINCT anchor_item_id AS item_id FROM active_queries
), views AS (
    SELECT user_id, microcat_id, region_id, item_id AS anchor_item_id, ts
    FROM events SEMI JOIN anchors USING (item_id)
    WHERE action=0 AND ts >= {cut} - 14*{day} AND ts < {cut}
), messages AS (
    SELECT user_id, microcat_id, region_id, item_id, ts FROM events
    WHERE action=2 AND ts >= {cut} - 14*{day} AND ts < {cut}
), per_buyer AS (
    SELECT DISTINCT v.anchor_item_id, m.item_id, v.user_id
    FROM views v JOIN messages m USING (user_id, microcat_id, region_id)
    WHERE m.ts > v.ts AND m.ts <= v.ts + {day} AND v.anchor_item_id <> m.item_id
), counts AS (
    SELECT anchor_item_id, item_id, count(*)::INTEGER AS transition_users
    FROM per_buyer GROUP BY anchor_item_id, item_id
)
SELECT c.*, transition_users / sqrt(3 + i.msgs7) AS transition_score,
       row_number() OVER (PARTITION BY anchor_item_id ORDER BY transition_score DESC, c.item_id)::INTEGER AS pos
FROM counts c JOIN items i USING (item_id)
JOIN (SELECT DISTINCT anchor_item_id, microcat_id, region_id FROM active_queries) a
    USING (anchor_item_id, microcat_id, region_id)
QUALIFY pos <= 80;
