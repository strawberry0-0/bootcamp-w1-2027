import argparse
import csv
import re
from collections import Counter
from pathlib import Path

import duckdb

from recommend import sql_path


def check_csv(path):
    sizes = Counter()
    with path.open(encoding="utf-8", newline="") as file:
        reader = csv.reader(file, strict=True)
        if next(reader) != ["request_id", "item_ids"]:
            raise ValueError(f"{path.name}: неверный заголовок")
        for line, row in enumerate(reader, 2):
            if len(row) != 2 or not row[0]:
                raise ValueError(f"{path.name}:{line}: неверный формат строки")
            if row[1] and not re.fullmatch(r"-?\d+( -?\d+){0,9}", row[1]):
                raise ValueError(f"{path.name}:{line}: неверный список item_ids")
            items = list(map(int, row[1].split()))
            if len(set(items)) != len(items):
                raise ValueError(f"{path.name}:{line}: повтор item_id")
            sizes[len(items)] += 1
    print(f"{path.name}: {sum(sizes.values())} строк, {path.stat().st_size} байт, длины {dict(sorted(sizes.items()))}")


def require_zero(db, query, message):
    violations = db.execute(query).fetchone()[0]
    if violations:
        raise ValueError(f"{message}: {violations}")


def check_predictions(data, answers, temp):
    with duckdb.connect(config={"threads": 4, "memory_limit": "4GB", "temp_directory": str(temp.resolve())}) as db:
        main_file = answers / "answer.csv"
        if main_file.stat().st_size > 5_000_000:
            raise ValueError("answer.csv превышает 5 МБ")
        for suffix in ("", "_extra"):
            path = answers / f"answer{suffix}.csv"
            check_csv(path)
            db.execute(f"""
                CREATE VIEW requests{suffix} AS FROM read_parquet({sql_path(data / f'requests{suffix}.parquet')});
                CREATE TABLE answer{suffix} AS
                SELECT request_id, coalesce(item_ids, '') AS item_ids
                FROM read_csv({sql_path(path)}, header=true, delim=',', quote='"', escape='"',
                              columns={{'request_id': 'VARCHAR', 'item_ids': 'VARCHAR'}});
            """)
            require_zero(db, f"""
                SELECT count(*) FROM (
                    (SELECT request_id FROM requests{suffix} EXCEPT ALL SELECT request_id FROM answer{suffix})
                    UNION ALL
                    (SELECT request_id FROM answer{suffix} EXCEPT ALL SELECT request_id FROM requests{suffix})
                )
            """, f"{path.name}: несовпадение запросов")
            require_zero(db, f"""
                SELECT count(*) FROM (
                    SELECT request_id FROM answer{suffix} GROUP BY 1 HAVING count(*) <> 1
                )
            """, f"{path.name}: повтор запроса")

        require_zero(db, """
            SELECT count(*) FROM answer a LEFT JOIN answer_extra e USING (request_id)
            WHERE a.item_ids IS DISTINCT FROM e.item_ids
        """, "В двух файлах различаются ответы на общие запросы")

        db.execute(f"""
            CREATE VIEW catalog AS FROM read_parquet({sql_path(data / 'catalog.parquet')});
            CREATE VIEW history AS FROM read_parquet({sql_path(data / 'history.parquet')});
            CREATE TABLE anchor_from_catalog AS
            SELECT q.*, c.microcat_id, c.region_id
            FROM requests_extra q LEFT JOIN catalog c ON c.item_id = q.anchor_item_id;

            CREATE TABLE missing_metadata AS
            SELECT q.request_id, h.microcat_id, h.region_id
            FROM (SELECT * FROM anchor_from_catalog WHERE microcat_id IS NULL) q
            JOIN history h ON h.user_id = q.user_id AND h.item_id = q.anchor_item_id
             AND h.event_time_offset_us = q.anchor_view_offset_us AND h.event_type = 'view'
            QUALIFY row_number() OVER (
                PARTITION BY q.request_id ORDER BY h.microcat_id, h.region_id, h.location_id
            ) = 1;

            CREATE TABLE anchors AS
            SELECT q.request_id, q.user_id, q.anchor_item_id,
                   coalesce(q.microcat_id, m.microcat_id) AS microcat_id,
                   coalesce(q.region_id, m.region_id) AS region_id
            FROM anchor_from_catalog q LEFT JOIN missing_metadata m USING (request_id);

            CREATE TABLE submitted AS
            SELECT request_id, unnest(string_split(item_ids, ' '))::INTEGER AS item_id
            FROM answer_extra WHERE item_ids <> '';

            CREATE TABLE contacts AS
            SELECT DISTINCT h.user_id, h.item_id
            FROM history h SEMI JOIN (SELECT DISTINCT user_id FROM anchors) a USING (user_id)
            WHERE event_type = 'first_text_message' AND event_time_offset_us < 0;
        """)
        require_zero(db, """
            SELECT count(*) FROM submitted s JOIN anchors a USING (request_id)
            LEFT JOIN catalog c USING (item_id)
            LEFT JOIN contacts t ON t.user_id = a.user_id AND t.item_id = s.item_id
            WHERE c.item_id IS NULL OR s.item_id = a.anchor_item_id OR t.item_id IS NOT NULL
              OR c.microcat_id IS DISTINCT FROM a.microcat_id OR c.region_id IS DISTINCT FROM a.region_id
        """, "Нарушение ограничений выдачи")
        require_zero(db, """
            WITH short_lists AS (
                SELECT a.*, CASE WHEN p.item_ids = '' THEN 0
                                 ELSE len(string_split(p.item_ids, ' ')) END AS actual
                FROM anchors a JOIN answer_extra p USING (request_id)
                WHERE p.item_ids = '' OR len(string_split(p.item_ids, ' ')) < 10
            ), allowed AS (
                SELECT q.request_id, count(*) AS eligible
                FROM short_lists q JOIN catalog c USING (microcat_id, region_id)
                ANTI JOIN contacts t ON t.user_id = q.user_id AND t.item_id = c.item_id
                WHERE c.item_id <> q.anchor_item_id GROUP BY q.request_id
            )
            SELECT count(*) FROM short_lists q LEFT JOIN allowed a USING (request_id)
            WHERE q.actual <> least(10, coalesce(a.eligible, 0))
        """, "Список короче, чем позволяет каталог")
        missing = db.execute("SELECT count(*) FROM anchors WHERE microcat_id IS NULL OR region_id IS NULL").fetchone()[0]
        print(f"Запросы без метаданных опорного объявления: {missing}")
        print("Проверка обоих файлов пройдена.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--answers", type=Path, default=Path("."))
    parser.add_argument("--temp", type=Path, default=Path("duckdb_tmp"))
    args = parser.parse_args()
    args.temp.mkdir(parents=True, exist_ok=True)
    check_predictions(args.data, args.answers, args.temp)
