"""Дополнительная оценка для неполного исторического каталога."""

from data import DAY
from ranking import ndcg10, rankings, read_targets


def unseen_targets(db, cutoff):
    # Эти контакты используются только для дополнительной оценки.
    return db.execute("""
        WITH unseen AS (
            SELECT DISTINCT e.user_id, e.item_id, e.microcat_id, e.region_id
            FROM events e SEMI JOIN queries USING (user_id) ANTI JOIN items USING (item_id)
            WHERE e.action=2 AND e.ts >= $cutoff AND e.ts < $end
        )
        SELECT DISTINCT q.q, u.item_id
        FROM unseen u JOIN queries q USING (user_id, microcat_id, region_id)
        WHERE u.item_id <> q.anchor_item_id
    """, {"cutoff": cutoff, "end": cutoff + DAY}).fetchall()


def evaluate_catalog(db, fold, model, unseen):
    truth = read_targets(db, fold)
    for q, item in unseen:
        truth[q].add(item)

    recall = ndcg = 0.0
    for q, pool, _, ranked in rankings(db, fold, model):
        relevant = truth.get(q)
        if relevant:
            recall += len(relevant.intersection(pool)) / len(relevant)
            ndcg += ndcg10(ranked, relevant)

    positive_queries = len(truth)
    return {
        "additional_pairs": len(unseen),
        "positive_queries": positive_queries,
        "ndcg10_positive": ndcg / positive_queries if positive_queries else 0.0,
        "recall100_positive": recall / positive_queries if positive_queries else 0.0,
    }
