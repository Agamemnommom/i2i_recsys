"""Отбор до 100 кандидатов и расчёт признаков батчами."""

from time import perf_counter

from data import HOUR, sql_path
from snapshot import read_sql


def write_candidates(db, fold, cutoff, active, baseline=False):
    start = perf_counter()
    features = fold / "features"
    features.mkdir(exist_ok=True)
    batch_size = 2000
    select_candidates = read_sql("candidates.sql")
    build_features = read_sql("features.sql").format(cut=cutoff, hour=HOUR)
    for idx, first in enumerate(range(1, active + 1, batch_size)):
        db.execute(f"""
            CREATE OR REPLACE TEMP VIEW batch AS SELECT * FROM active_queries
            WHERE seq >= {first} AND seq < {first + batch_size}
        """)
        db.execute(select_candidates)
        db.execute("""
            CREATE OR REPLACE TEMP TABLE need AS
            SELECT b.q, b.user_id, b.anchor_item_id, b.microcat_id, b.region_id,
                   10 - count(r.item_id) AS missing
            FROM batch b LEFT JOIN retrieved r USING (q) GROUP BY ALL HAVING missing > 0
        """)
        if db.execute("SELECT count(*) FROM need").fetchone()[0]:
            # Добираем до десяти из полного каталога группы.
            db.execute("""
                INSERT INTO retrieved
                SELECT n.q, i.item_id, NULL, NULL, NULL, NULL, NULL, 0.0
                FROM need n JOIN items i USING (microcat_id, region_id)
                ANTI JOIN retrieved p ON n.q=p.q AND i.item_id=p.item_id
                ANTI JOIN (SELECT user_id, item_id FROM user_items WHERE contacted) u
                    ON n.user_id=u.user_id AND i.item_id=u.item_id
                WHERE i.item_id <> n.anchor_item_id
                QUALIFY row_number() OVER (PARTITION BY n.q ORDER BY i.popularity DESC, i.item_id) <= n.missing;
            """)
        path = sql_path(features / f"part-{idx:04}.parquet")
        db.execute(f"COPY ({build_features}) TO {path} (FORMAT PARQUET)")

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
    print(f"{fold.name}: признаки за {perf_counter()-start:.1f} с", flush=True)
