-- Rank positions are one-based. Keep source ranks for the second stage.
CREATE OR REPLACE TEMP TABLE retrieved AS
WITH sources AS (
    SELECT b.q, p.item_id, p.pos AS personal_pos, NULL::INTEGER AS neighbor_pos,
           NULL::INTEGER AS local_pos, NULL::INTEGER AS region_pos, NULL::INTEGER AS transition_pos
    FROM batch b JOIN personal p USING (user_id, microcat_id, region_id)
    UNION ALL
    SELECT b.q, n.item_id, NULL, n.pos, NULL, NULL, NULL
    FROM batch b JOIN neighbors n USING (anchor_item_id)
    UNION ALL
    SELECT b.q, l.item_id, NULL, NULL, l.pos, NULL, NULL
    FROM batch b JOIN locality l USING (microcat_id, region_id, location_id)
    UNION ALL
    SELECT b.q, r.item_id, NULL, NULL, NULL, r.pos, NULL
    FROM batch b JOIN regional r USING (microcat_id, region_id)
    UNION ALL
    SELECT b.q, t.item_id, NULL, NULL, NULL, NULL, t.pos
    FROM batch b JOIN transitions t USING (anchor_item_id)
), combined AS (
    SELECT q, item_id, max(personal_pos) AS personal_pos, max(neighbor_pos) AS neighbor_pos,
           max(local_pos) AS local_pos, max(region_pos) AS region_pos, max(transition_pos) AS transition_pos
    FROM sources GROUP BY q, item_id
), eligible AS (
    SELECT s.*,
           coalesce(2.8 / (12 + personal_pos), 0) + coalesce(1.5 / (12 + neighbor_pos), 0)
         + coalesce(0.9 / (18 + local_pos), 0) + coalesce(1.0 / (24 + region_pos), 0)
         + coalesce(1.4 / (18 + transition_pos), 0) AS fusion
    FROM combined s JOIN batch b USING (q)
    ANTI JOIN (SELECT user_id, item_id FROM user_items WHERE contacted) m
        ON b.user_id=m.user_id AND s.item_id=m.item_id
    WHERE s.item_id <> b.anchor_item_id
)
SELECT * FROM eligible
QUALIFY row_number() OVER (PARTITION BY q ORDER BY fusion DESC, item_id) <= 100;
