SELECT r.q, r.item_id, r.fusion, coalesce(r.personal_pos, 0) AS personal_pos,
       coalesce(r.neighbor_pos, 0) AS neighbor_pos, coalesce(r.local_pos, 0) AS local_pos,
       coalesce(r.region_pos, 0) AS region_pos,
       coalesce(r.transition_pos, 0) AS transition_pos, coalesce(t.transition_users, 0) AS transition_users,
       coalesce(t.transition_score, 0) AS transition_score,
       coalesce(n.co_users, 0) AS co_users, coalesce(n.co_msgs, 0) AS co_msgs,
       coalesce(n.similarity, 0) AS similarity,
       (i.location_id=b.location_id)::INTEGER AS same_location,
       i.views7, i.favs7, i.msgs7, i.views1, i.msgs1, i.popularity,
       (i.msgs7 + 1.0) / (i.views7 + 20.0) AS message_rate,
       (i.views1 + 1.0) / (i.views7 + 7.0) AS recent_share,
       coalesce(({cut} - i.last_event)/{hour}, -1) AS item_age_h,
       coalesce(u.user_views, 0) AS user_views, coalesce(u.user_favs, 0) AS user_favs,
       coalesce(({cut} - u.last_touch)/{hour}, -1) AS touch_age_h,
       coalesce(({cut} - u.last_fav)/{hour}, -1) AS favorite_age_h,
       coalesce(abs(u.last_touch - b.anchor_view_offset_us)/{hour}, -1) AS anchor_gap_h,
       coalesce((u.last_touch >= b.anchor_view_offset_us)::INTEGER, 0) AS touched_since_anchor,
       ({cut} - b.anchor_view_offset_us)/{hour} AS anchor_age_h
FROM retrieved r JOIN batch b USING (q) JOIN items i USING (item_id)
LEFT JOIN user_items u ON b.user_id=u.user_id AND r.item_id=u.item_id
LEFT JOIN neighbors n ON b.anchor_item_id=n.anchor_item_id AND r.item_id=n.item_id
LEFT JOIN transitions t ON b.anchor_item_id=t.anchor_item_id AND r.item_id=t.item_id
