"""Audit the final CSV against the original Parquet files, independently of features."""

import csv
import hashlib
from collections import Counter

from data import sql_path


def verify_answer(db, data, answer):
    lengths = Counter()
    submitted = set()
    with answer.open(encoding="utf-8", newline="") as file:
        reader = csv.reader(file)
        if next(reader, None) != ["request_id", "item_ids"]:
            raise ValueError("Invalid CSV header")
        for request, field in reader:
            ids = [int(x) for x in field.split()] if field else []
            if request in submitted or len(ids) > 10 or len(ids) != len(set(ids)):
                raise ValueError(f"Duplicate request, excessive length or duplicate item in {request}")
            if field != " ".join(map(str, ids)):
                raise ValueError(f"Invalid item_ids format in {request}")
            submitted.add(request)
            lengths[len(ids)] += 1

    req = sql_path(data / "requests.parquet")
    cat = sql_path(data / "catalog.parquet")
    hist = sql_path(data / "history.parquet")
    expected = db.execute(f"SELECT request_id FROM read_parquet({req})").fetchall()
    if submitted != {q for (q,) in expected} or len(submitted) != len(expected):
        raise ValueError("Request IDs differ from requests.parquet")

    db.execute(f"""
        CREATE TEMP TABLE submission AS
        SELECT r.*, a.microcat_id, a.region_id,
               regexp_extract_all(coalesce(s.item_ids, ''), '-?[0-9]+')::INTEGER[] AS ids
        FROM read_csv({sql_path(answer)}, all_varchar=true, header=true) s
        JOIN read_parquet({req}) r USING (request_id)
        LEFT JOIN read_parquet({cat}) a ON r.anchor_item_id=a.item_id
    """)
    db.execute("CREATE TEMP TABLE recommended AS SELECT *, unnest(ids) AS item_id FROM submission")
    invalid = db.execute(f"""
        SELECT count(*) FROM recommended r LEFT JOIN read_parquet({cat}) i USING (item_id)
        WHERE i.item_id IS NULL OR r.anchor_item_id=r.item_id
           OR r.microcat_id IS NULL OR r.region_id IS NULL
           OR i.microcat_id IS DISTINCT FROM r.microcat_id OR i.region_id IS DISTINCT FROM r.region_id
    """).fetchone()[0]
    db.execute(f"""
        CREATE TEMP TABLE blocked AS SELECT DISTINCT user_id, item_id
        FROM read_parquet({hist}) SEMI JOIN submission USING (user_id)
        WHERE event_type='first_text_message' AND event_time_offset_us < 0
    """)
    contacted = db.execute("SELECT count(*) FROM recommended SEMI JOIN blocked USING (user_id, item_id)").fetchone()[0]
    if invalid or contacted:
        raise ValueError(f"Found {invalid} catalog/anchor violations and {contacted} previously contacted items")

    # A short row is valid only if it exhausts the full eligible catalog for this request.
    bad_short = db.execute(f"""
        WITH short AS (SELECT * FROM submission WHERE len(ids) < 10),
        possible AS (
            SELECT s.request_id, count(*) AS n FROM short s
            JOIN read_parquet({cat}) i USING (microcat_id, region_id)
            ANTI JOIN blocked b ON s.user_id=b.user_id AND i.item_id=b.item_id
            WHERE i.item_id <> s.anchor_item_id GROUP BY s.request_id
        )
        SELECT count(*) FROM short LEFT JOIN possible USING (request_id)
        WHERE len(ids) <> least(10, coalesce(n, 0))
    """).fetchone()[0]
    if bad_short:
        raise ValueError(f"{bad_short} short lists could have been filled")
    return {
        "requests": len(submitted), "length_counts": dict(sorted(lengths.items())),
        "invalid_catalog_or_anchor": invalid, "previously_contacted": contacted,
        "avoidable_short_rows": bad_short, "bytes": answer.stat().st_size,
        "sha256": hashlib.sha256(answer.read_bytes()).hexdigest(),
    }
