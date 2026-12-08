-- Run once per disjoint item shard. All times use the same microsecond clock.
INSERT INTO activity
SELECT item_id,
       max(struct_pack(t := ts, cat := microcat_id, reg := region_id, loc := location_id)) AS meta,
       count(*) FILTER (WHERE ts >= $cut - 7 * $day AND action = 0)::INTEGER AS views7,
       count(*) FILTER (WHERE ts >= $cut - 7 * $day AND action = 1)::INTEGER AS favs7,
       count(*) FILTER (WHERE ts >= $cut - 7 * $day AND action = 2)::INTEGER AS msgs7,
       count(*) FILTER (WHERE ts >= $cut - $day AND action = 0)::INTEGER AS views1,
       count(*) FILTER (WHERE ts >= $cut - $day AND action = 2)::INTEGER AS msgs1
FROM read_parquet($part)
WHERE ts < $cut
GROUP BY item_id;
