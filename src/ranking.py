"""Train a small LambdaMART model and score one candidate batch at a time."""

import csv
from collections import defaultdict
from math import log2

import lightgbm as lgb
import numpy as np

from data import sql_path

FEATURES = """
    fusion personal_pos neighbor_pos local_pos region_pos co_users co_msgs similarity
    transition_pos transition_users transition_score
    same_location views7 favs7 msgs7 views1 msgs1 popularity message_rate recent_share
    item_age_h user_views user_favs touch_age_h favorite_age_h anchor_gap_h
    touched_since_anchor anchor_age_h
""".split()


def matrix(columns):
    data = np.empty((len(columns[FEATURES[0]]), len(FEATURES)), dtype=np.float32)
    for index, name in enumerate(FEATURES):
        data[:, index] = columns[name]
    return data


def training_data(db, fold):
    pool = sql_path(fold / "features/*.parquet")
    labels = sql_path(fold / "labels.parquet")
    columns = db.execute(f"""
        WITH mixed AS (
            SELECT q FROM read_parquet({pool}) LEFT JOIN read_parquet({labels}) l USING (q, item_id)
            GROUP BY q HAVING count(l.item_id) > 0 AND count(l.item_id) < count(*)
        )
        SELECT f.q, {', '.join(FEATURES)}, (l.item_id IS NOT NULL)::INTEGER AS label
        FROM read_parquet({pool}) f SEMI JOIN mixed USING (q)
        LEFT JOIN read_parquet({labels}) l USING (q, item_id)
        ORDER BY f.q, f.item_id
    """).fetchnumpy()
    _, sizes = np.unique(columns["q"], return_counts=True)
    return matrix(columns), columns["label"], sizes


def fit(db, folds):
    parts = [training_data(db, fold) for fold in folds]
    x, y, sizes = (np.concatenate(arrays) for arrays in zip(*parts))
    if not len(sizes):
        raise ValueError("No training query contains both a retrieved positive and a negative")
    dataset = lgb.Dataset(x, label=y, group=sizes, feature_name=FEATURES)
    params = {
        "objective": "lambdarank", "metric": "ndcg", "ndcg_eval_at": [10],
        "lambdarank_truncation_level": 13, "learning_rate": 0.05, "num_leaves": 15,
        "min_data_in_leaf": 80, "lambda_l2": 3.0, "num_threads": 3,
        "deterministic": True, "force_col_wise": True, "seed": 42, "verbosity": -1,
    }
    model = lgb.train(params, dataset, num_boost_round=100)
    return model, {"queries": int(len(sizes)), "pairs": int(len(y)), "positive_pairs": int(y.sum())}


def rankings(db, fold, model):
    for path in sorted((fold / "features").glob("part-*.parquet")):
        columns = db.execute(f"SELECT * FROM read_parquet({sql_path(path)}) ORDER BY q, item_id").fetchnumpy()
        if not len(columns["q"]):
            continue
        scores = model.predict(matrix(columns), num_threads=3)
        query_ids, starts, counts = np.unique(columns["q"], return_index=True, return_counts=True)
        for query, start, count in zip(query_ids, starts, counts):
            rows = slice(start, start + count)
            items = columns["item_id"][rows]
            fusion = columns["fusion"][rows]
            # lexsort uses the last key as primary. The numeric ID resolves exact ties.
            ranked = np.lexsort((items, -fusion, -scores[rows]))[:10]
            heuristic = np.lexsort((items, -fusion))[:10]
            yield int(query), items, items[heuristic], items[ranked]


DISCOUNTS = [1 / log2(i + 2) for i in range(10)]


def ndcg10(recommendations, relevant):
    if not relevant:
        return 0.0
    dcg = sum(d for item, d in zip(recommendations, DISCOUNTS) if item in relevant)
    return dcg / sum(DISCOUNTS[:min(10, len(relevant))])


def evaluate(db, fold, model):
    total = db.execute(f"SELECT count(*) FROM read_parquet({sql_path(fold / 'queries.parquet')})").fetchone()[0]
    truth = defaultdict(set)
    for q, item in db.execute(f"SELECT * FROM read_parquet({sql_path(fold / 'labels.parquet')})").fetchall():
        truth[q].add(item)
    # Sensitivity analysis: suppose every new item contacted later was already eligible.
    extended = {q: set(ids) for q, ids in truth.items()}
    unseen = db.execute(f"SELECT * FROM read_parquet({sql_path(fold / 'unseen_labels.parquet')})").fetchall()
    for q, item in unseen:
        extended.setdefault(q, set()).add(item)
    popular = defaultdict(list)
    for q, item in db.execute(f"""
        SELECT q, item_id FROM read_parquet({sql_path(fold / 'pop_baseline.parquet')}) ORDER BY q, pos
    """).fetchall():
        popular[q].append(item)

    totals = {"regional_popularity": 0., "rank_fusion": 0., "lambdamart": 0.}
    totals["regional_popularity"] = sum(ndcg10(popular[q], truth[q]) for q in sorted(truth))
    recall = pool_size = hit_queries = 0
    extended_recall = extended_ndcg = 0.0
    for q, pool, heuristic, ranked in rankings(db, fold, model):
        pool_size += len(pool)
        if q not in truth:
            continue
        relevant = truth[q]
        hits = len(relevant.intersection(pool))
        hit_queries += int(hits > 0)
        recall += hits / len(relevant)
        totals["rank_fusion"] += ndcg10(heuristic, relevant)
        totals["lambdamart"] += ndcg10(ranked, relevant)
        extended_recall += hits / len(extended[q])
        extended_ndcg += ndcg10(ranked, extended[q])

    return {
        "queries": total, "positive_queries": len(truth), "relevant_query_item_pairs": sum(map(len, truth.values())),
        "positive_queries_with_a_retrieved_hit": hit_queries, "mean_candidates": pool_size / total,
        "ndcg10_positive": {k: v / len(truth) for k, v in totals.items()},
        "ndcg10_all_empty_as_zero": {k: v / total for k, v in totals.items()},
        "recall100_positive": recall / len(truth), "recall100_all_empty_as_zero": recall / total,
        "including_unseen_future_items": {
            "additional_pairs": len(unseen), "positive_queries": len(extended),
            "ndcg10_positive": extended_ndcg / len(extended),
            "recall100_positive": extended_recall / len(extended),
        },
    }


def write_answer(db, fold, model, dest):
    lists = {q: items.tolist() for q, _, _, items in rankings(db, fold, model)}
    queries = db.execute(f"SELECT q, request_id FROM read_parquet({sql_path(fold / 'queries.parquet')}) ORDER BY q")
    with dest.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(["request_id", "item_ids"])
        for q, request_id in queries.fetchall():
            writer.writerow([request_id, " ".join(map(str, lists.get(q, [])))])
