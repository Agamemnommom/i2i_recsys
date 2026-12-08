"""Read the three inputs and prepare a compact, disk-backed event log."""

from pathlib import Path
from time import perf_counter
from zipfile import ZipFile

import duckdb


DAY = 86_400_000_000
HOUR = DAY // 24
SHARDS = 16
INPUTS = ("history.parquet", "catalog.parquet", "requests.parquet")


def sql_path(path):
    return "'" + Path(path).as_posix().replace("'", "''") + "'"


def connect(scratch, database=":memory:"):
    return duckdb.connect(str(database), config={
        "threads": 3,
        "memory_limit": "640MB",
        "temp_directory": str(Path(scratch) / "spill"),
        "preserve_insertion_order": False,
    })


def data_directory(source, scratch):
    source = Path(source)
    if source.is_dir():
        for name in INPUTS:
            if not (source / name).is_file():
                raise FileNotFoundError(source / name)
        return source
    target = Path(scratch) / "data"
    with ZipFile(source) as archive:
        for name in INPUTS:
            archive.extract(name, target)
    return target


def prepare_history(data, scratch):
    start = perf_counter()
    dest = Path(scratch) / "history"
    with connect(scratch) as db:
        db.execute(f"""
            COPY (
                SELECT user_id, item_id, microcat_id, region_id, location_id,
                       event_time_offset_us AS ts,
                       CASE event_type WHEN 'view' THEN 0 WHEN 'favorite' THEN 1
                            WHEN 'first_text_message' THEN 2
                            ELSE error('Unknown event type') END::UTINYINT AS action,
                       (hash(item_id) % {SHARDS})::INTEGER AS shard
                FROM read_parquet({sql_path(data / 'history.parquet')})
            ) TO {sql_path(dest)} (FORMAT PARQUET, PARTITION_BY (shard),
                                   COMPRESSION SNAPPY, ROW_GROUP_SIZE 32768)
        """)
    print(f"Prepared event log in {perf_counter() - start:.1f}s", flush=True)
    return dest
