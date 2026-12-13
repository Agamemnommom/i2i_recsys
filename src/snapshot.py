"""Каталог, запросы и списки кандидатов на момент отсечки."""

from pathlib import Path
from time import perf_counter

from data import DAY, HOUR, SHARDS, sql_path

SQL = Path(__file__).with_name("sql")


def read_sql(name):
    return (SQL / name).read_text(encoding="utf-8")


def item_snapshot(db, data, history, cutoff, test):
    db.execute("""
        CREATE TABLE activity (
            item_id INTEGER, meta STRUCT(t BIGINT, cat INTEGER, reg INTEGER, loc INTEGER),
            views7 INTEGER, favs7 INTEGER, msgs7 INTEGER, views1 INTEGER, msgs1 INTEGER)
    """)
    # Каждый шард содержит свой набор объявлений.
    aggregate = """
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
    """
    for shard in range(SHARDS):
        part = (history / f"shard={shard}" / "*.parquet").as_posix()
        db.execute(aggregate, {"part": part, "cut": cutoff, "day": DAY})

    if test:
        source = f"""
            SELECT c.*, a.meta.t AS last_event,
                   coalesce(views7, 0) AS views7, coalesce(favs7, 0) AS favs7,
                   coalesce(msgs7, 0) AS msgs7, coalesce(views1, 0) AS views1,
                   coalesce(msgs1, 0) AS msgs1
            FROM read_parquet({sql_path(data / 'catalog.parquet')}) c
            LEFT JOIN activity a USING (item_id)
        """
    else:
        # Исторический каталог восстанавливаем из событий до отсечки.
        source = """
            SELECT item_id, meta.cat AS microcat_id, meta.reg AS region_id,
                   meta.loc AS location_id, meta.t AS last_event,
                   views7, favs7, msgs7, views1, msgs1 FROM activity
        """
    db.execute(f"""
        CREATE TABLE items AS SELECT *,
            views7 + 3*favs7 + 8*msgs7 + 2*views1 + 8*msgs1 AS popularity
        FROM ({source})
    """)
    db.execute("DROP TABLE activity")


def make_queries(db, data, cutoff, sample_size):
    if sample_size is None:
        source = f"SELECT * FROM read_parquet({sql_path(data / 'requests.parquet')})"
    else:
        # Выбираем запросы по хешу до построения меток.
        source = f"""
            WITH anchors AS (
                SELECT user_id, item_id AS anchor_item_id, max(ts) AS anchor_view_offset_us
                FROM events WHERE ts >= {cutoff - 6*HOUR} AND ts < {cutoff} AND action = 0
                GROUP BY user_id, item_id
            )
            SELECT concat('r_', a.user_id, '_', a.anchor_item_id) AS request_id, a.*
            FROM anchors a JOIN items i ON a.anchor_item_id=i.item_id
            WHERE i.region_id IS NOT NULL AND i.microcat_id IS NOT NULL
            ORDER BY hash(a.user_id, a.anchor_item_id), a.user_id, a.anchor_item_id LIMIT {sample_size}
        """
    # Сохраняем запросы без метаданных. Для них выдача будет пустой.
    db.execute(f"""
        CREATE TABLE queries AS
        SELECT row_number() OVER (ORDER BY request_id)::INTEGER AS q, r.*,
               i.microcat_id, i.region_id, i.location_id
        FROM ({source}) r LEFT JOIN items i ON r.anchor_item_id = i.item_id
    """)


def personal_history(db, cutoff):
    db.execute(f"""
        CREATE TABLE user_items AS
        SELECT user_id, item_id, count(*) FILTER (WHERE action=0)::INTEGER AS user_views,
               count(*) FILTER (WHERE action=1)::INTEGER AS user_favs,
               bool_or(action=2) AS contacted, max(ts) AS last_touch,
               max(ts) FILTER (WHERE action=1) AS last_fav
        FROM events SEMI JOIN queries USING (user_id)
        WHERE ts < {cutoff} GROUP BY user_id, item_id
    """)


def make_labels(db, cutoff):
    db.execute(f"""
        CREATE TABLE labels AS
        WITH future AS (
            SELECT DISTINCT user_id, item_id
            FROM events SEMI JOIN queries USING (user_id)
            WHERE action=2 AND ts >= {cutoff} AND ts < {cutoff + DAY}
        )
        SELECT q.q, f.item_id FROM future f JOIN items i USING (item_id)
        JOIN queries q USING (user_id, microcat_id, region_id)
        ANTI JOIN (SELECT user_id, item_id FROM user_items WHERE contacted) old
            ON f.user_id=old.user_id AND f.item_id=old.item_id
        WHERE f.item_id <> q.anchor_item_id
    """)


def popular_lists(db, name, keys, size):
    # Храним только верхние позиции в нужных группах.
    db.execute(f"""
        CREATE TABLE {name} AS
        WITH lists AS (
            SELECT {keys}, arg_min(item_id, struct_pack(p := -popularity, i := item_id), {size}) AS ids
            FROM items SEMI JOIN active_queries USING ({keys}) GROUP BY {keys}
        )
        SELECT {keys}, unnest(ids) AS item_id, generate_subscripts(ids, 1)::INTEGER AS pos FROM lists
    """)


def build_snapshot(db, data, history, fold, cutoff, sample_size, training_only):
    t = perf_counter()
    db.execute(f"CREATE VIEW events AS SELECT * FROM read_parquet({sql_path(history / 'shard=*/*.parquet')})")
    item_snapshot(db, data, history, cutoff, sample_size is None)
    make_queries(db, data, cutoff, sample_size)
    personal_history(db, cutoff)
    if sample_size is not None:
        make_labels(db, cutoff)
        db.execute(f"COPY labels TO {sql_path(fold / 'labels.parquet')} (FORMAT PARQUET)")
    db.execute(f"COPY queries TO {sql_path(fold / 'queries.parquet')} (FORMAT PARQUET)")

    # В обучении пропускаем запросы без положительных меток.
    keep = "SEMI JOIN labels USING (q)" if training_only else ""
    db.execute(f"""
        CREATE TABLE active_queries AS SELECT *,
               row_number() OVER (ORDER BY q)::INTEGER AS seq FROM queries {keep}
    """)
    total = db.execute("SELECT count(*) FROM queries").fetchone()[0]
    active = db.execute("SELECT count(*) FROM active_queries").fetchone()[0]
    print(f"{fold.name}: {total} запросов, отбор для {active}; снимок за {perf_counter()-t:.1f} с", flush=True)
    popular_lists(db, "regional", "microcat_id, region_id", 120)
    popular_lists(db, "locality", "microcat_id, region_id, location_id", 70)
    db.execute(f"""
        CREATE TABLE personal AS
        SELECT h.user_id, h.item_id, i.microcat_id, i.region_id,
               row_number() OVER (PARTITION BY user_id, microcat_id, region_id
                   ORDER BY ln(1+user_views) + 1.6*ln(1+user_favs)
                       - 0.9*ln(1+({cutoff}-last_touch)/{6*HOUR}) DESC, h.item_id)::INTEGER AS pos
        FROM user_items h JOIN items i USING (item_id)
        SEMI JOIN active_queries a USING (user_id, microcat_id, region_id)
        WHERE NOT contacted QUALIFY pos <= 80
    """)
    db.execute(read_sql("neighbors.sql").format(cut=cutoff, week=7*DAY, half_hour=HOUR//2))
    db.execute(read_sql("transitions.sql").format(cut=cutoff, day=DAY))
    print(f"{fold.name}: списки кандидатов за {perf_counter()-t:.1f} с", flush=True)
    return active
