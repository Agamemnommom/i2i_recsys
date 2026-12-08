-- A half-hour basket is a user's interactions in one microcategory and region.
-- Materialize only baskets that contain a requested anchor. Cutoffs are on day boundaries.
CREATE TEMP TABLE anchor_set AS SELECT DISTINCT anchor_item_id AS item_id FROM active_queries;
CREATE TEMP TABLE seed_baskets AS
SELECT DISTINCT user_id, microcat_id, region_id, floor(ts / {half_hour})::INTEGER AS slot
FROM events SEMI JOIN anchor_set USING (item_id)
WHERE ts >= {cut} - {week} AND ts < {cut};

CREATE TEMP TABLE basket_items AS
WITH visits AS (
    SELECT user_id, item_id, microcat_id, region_id, floor(ts / {half_hour})::INTEGER AS slot, ts, action
    FROM events WHERE ts >= {cut} - {week} AND ts < {cut}
), distinct_items AS (
    SELECT user_id, microcat_id, region_id, slot, item_id, min(ts) AS first_touch,
           max((action=2)::INTEGER) AS sent_message
    FROM visits SEMI JOIN seed_baskets USING (user_id, microcat_id, region_id, slot)
    GROUP BY user_id, microcat_id, region_id, slot, item_id
)
SELECT * FROM distinct_items
QUALIFY row_number() OVER (
    PARTITION BY user_id, microcat_id, region_id, slot ORDER BY first_touch, item_id
) <= 40;

CREATE TABLE neighbors AS
WITH seeds AS (SELECT * FROM basket_items SEMI JOIN anchor_set USING (item_id)),
per_buyer AS (
    SELECT a.item_id AS anchor_item_id, b.item_id, a.user_id, max(b.sent_message) AS sent_message
    FROM seeds a JOIN basket_items b USING (user_id, microcat_id, region_id, slot)
    WHERE a.item_id <> b.item_id GROUP BY a.item_id, b.item_id, a.user_id
), counts AS (
    SELECT anchor_item_id, item_id, count(*)::INTEGER AS co_users,
           sum(sent_message)::INTEGER AS co_msgs
    FROM per_buyer GROUP BY anchor_item_id, item_id
)
SELECT c.*, (co_users + 2 * co_msgs) / sqrt(10 + i.views7) AS similarity,
       row_number() OVER (PARTITION BY anchor_item_id ORDER BY similarity DESC, c.item_id)::INTEGER AS pos
FROM counts c JOIN items i USING (item_id)
JOIN (SELECT DISTINCT anchor_item_id, microcat_id, region_id FROM active_queries) a
    USING (anchor_item_id, microcat_id, region_id)
QUALIFY pos <= 100;

DROP TABLE basket_items;
DROP TABLE seed_baskets;
DROP TABLE anchor_set;
