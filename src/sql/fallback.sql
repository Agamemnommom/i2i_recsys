-- This path also covers groups whose popular items were all contacted by this buyer.
INSERT INTO retrieved
SELECT n.q, i.item_id, NULL, NULL, NULL, NULL, NULL, 0.0
FROM need n JOIN items i USING (microcat_id, region_id)
ANTI JOIN retrieved p ON n.q=p.q AND i.item_id=p.item_id
ANTI JOIN (SELECT user_id, item_id FROM user_items WHERE contacted) u
    ON n.user_id=u.user_id AND i.item_id=u.item_id
WHERE i.item_id <> n.anchor_item_id
QUALIFY row_number() OVER (PARTITION BY n.q ORDER BY i.popularity DESC, i.item_id) <= n.missing;
