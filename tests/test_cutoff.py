"""Проверка границ целевого окна и фильтра предыдущих контактов."""

import sys
import unittest
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from data import DAY
from snapshot import make_labels, personal_history


class CutoffTest(unittest.TestCase):
    def test_features_and_labels_use_opposite_sides_of_cutoff(self):
        with duckdb.connect() as db:
            db.execute("""
                CREATE TABLE queries AS SELECT 1 AS q, 7 AS user_id, 10 AS anchor_item_id,
                                               1 AS microcat_id, 1 AS region_id;
                CREATE TABLE items(item_id INTEGER, microcat_id INTEGER, region_id INTEGER);
                INSERT INTO items VALUES (10,1,1), (11,1,1), (12,1,1), (13,1,1), (14,1,2), (15,1,1);
                CREATE TABLE events(user_id INTEGER, item_id INTEGER, action INTEGER, ts BIGINT);
            """)
            db.executemany("INSERT INTO events VALUES (?, ?, ?, ?)", [
                (7, 10, 0, -100), (7, 10, 2, 1),       # Опорное объявление исключается.
                (7, 11, 1, -10), (7, 11, 2, 0),         # Избранное до T, первое сообщение ровно в T.
                (7, 12, 2, -1), (7, 12, 2, 1),          # Покупатель уже писал по объявлению.
                (7, 13, 0, -5), (7, 13, 2, DAY),        # Правая граница лежит вне окна.
                (7, 14, 2, 1),                         # Другой регион.
                (8, 15, 2, -1), (7, 15, 2, DAY - 1),    # Контакт другого покупателя не блокирует объявление.
            ])
            personal_history(db, cutoff=0)
            make_labels(db, cutoff=0)
            self.assertEqual(db.sql("SELECT item_id FROM labels ORDER BY item_id").fetchall(), [(11,), (15,)])
            self.assertEqual(db.sql("""
                SELECT user_favs, contacted, last_touch FROM user_items WHERE item_id=11
            """).fetchone(), (1, False, -10))


if __name__ == "__main__":
    unittest.main()
