"""Materialize at most 100 eligible candidates per query, in bounded batches."""

from time import perf_counter

from data import HOUR, sql_path
from snapshot import read_sql


def write_candidates(db, fold, cutoff, active, baseline=False):
    start = perf_counter()
    features = fold / "features"
    features.mkdir(exist_ok=True)
    batch_size = 2000
    for idx, first in enumerate(range(1, active + 1, batch_size)):
        db.execute(f"""
            CREATE OR REPLACE TEMP VIEW batch AS SELECT * FROM active_queries
            WHERE seq >= {first} AND seq < {first + batch_size}
        """)
        db.execute(read_sql("candidates.sql"))
        db.execute("""
            CREATE OR REPLACE TEMP TABLE need AS
            SELECT b.q, b.user_id, b.anchor_item_id, b.microcat_id, b.region_id,
                   10 - count(r.item_id) AS missing
            FROM batch b LEFT JOIN retrieved r USING (q) GROUP BY ALL HAVING missing > 0
        """)
        if db.execute("SELECT count(*) FROM need").fetchone()[0]:
            db.execute(read_sql("fallback.sql"))
        path = sql_path(features / f"part-{idx:04}.parquet")
        query = read_sql("features.sql").format(cut=cutoff, hour=HOUR)
        db.execute(f"COPY ({query}) TO {path} (FORMAT PARQUET)")

    if baseline:
        db.execute(f"""
            COPY (
                SELECT q.q, r.item_id, r.pos FROM queries q JOIN regional r USING (microcat_id, region_id)
                ANTI JOIN (SELECT user_id, item_id FROM user_items WHERE contacted) m
                    ON q.user_id=m.user_id AND r.item_id=m.item_id
                WHERE r.item_id <> q.anchor_item_id
                QUALIFY row_number() OVER (PARTITION BY q.q ORDER BY r.pos) <= 10
            ) TO {sql_path(fold / 'pop_baseline.parquet')} (FORMAT PARQUET)
        """)
    print(f"{fold.name}: features written in {perf_counter()-start:.1f}s", flush=True)
