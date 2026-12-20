import argparse
import time
from pathlib import Path

import duckdb

DAY = 86_400_000_000
HOUR = DAY // 24


def sql_path(path):
    return "'" + Path(path).resolve().as_posix().replace("'", "''") + "'"


def prepare(db, data, cutoff, validate):
    for table in ("history", "catalog", "requests", "requests_extra"):
        db.execute(f"CREATE OR REPLACE VIEW {table} AS FROM read_parquet({sql_path(data / (table + '.parquet'))})")

    db.execute(f"""
        CREATE TABLE recent AS
        SELECT user_id, item_id, microcat_id, region_id, location_id,
               event_time_offset_us AS ts,
               CASE event_type WHEN 'first_text_message' THEN 3 WHEN 'favorite' THEN 2 ELSE 1 END AS kind
        FROM history
        WHERE event_time_offset_us >= {cutoff - 14 * DAY} AND event_time_offset_us < {cutoff}
    """)
    if validate:
        db.execute(f"""
            CREATE TABLE queries AS
            SELECT concat('r_', user_id, '_', item_id) AS request_id,
                   user_id, item_id AS anchor_item_id, max(ts) AS anchor_view_offset_us
            FROM recent
            WHERE kind = 1 AND ts >= {cutoff - 6 * HOUR}
              AND hash(user_id) % 4 = 0
            GROUP BY user_id, item_id
        """)
    else:
        db.execute("CREATE TABLE queries AS FROM requests_extra")

    db.execute("""
        CREATE TABLE anchor_events AS
        SELECT q.request_id, e.microcat_id, e.region_id, e.location_id
        FROM queries q JOIN recent e
          ON e.user_id = q.user_id AND e.item_id = q.anchor_item_id
         AND e.ts = q.anchor_view_offset_us AND e.kind = 1
        QUALIFY row_number() OVER (
            PARTITION BY q.request_id ORDER BY e.microcat_id, e.region_id, e.location_id
        ) = 1;

        CREATE TABLE anchors AS
        SELECT q.*, coalesce(c.microcat_id, e.microcat_id) AS microcat_id,
               coalesce(c.region_id, e.region_id) AS region_id,
               coalesce(c.location_id, e.location_id) AS location_id
        FROM queries q LEFT JOIN catalog c ON c.item_id = q.anchor_item_id
        LEFT JOIN anchor_events e USING (request_id);

        CREATE TABLE wanted_groups AS
        SELECT DISTINCT microcat_id, region_id FROM anchors WHERE microcat_id IS NOT NULL;

        CREATE TABLE wanted_items AS SELECT DISTINCT anchor_item_id AS item_id FROM anchors;

        CREATE TABLE wanted_users AS SELECT DISTINCT user_id FROM anchors;
    """)
    # В учебном архиве есть только финальный снимок каталога.
    # Для валидации оставляем объявления, наблюдавшиеся до её отсечения.
    db.execute(f"""
        CREATE TABLE contacts AS
        SELECT DISTINCT h.user_id, h.item_id
        FROM history h SEMI JOIN wanted_users u USING (user_id)
        WHERE h.event_type = 'first_text_message' AND h.event_time_offset_us < {cutoff};

        CREATE TABLE activity AS
        SELECT item_id, count(*) AS events,
               count(*) FILTER (WHERE kind = 2) AS favorites,
               count(*) FILTER (WHERE kind = 3) AS messages,
               count(*) FILTER (WHERE kind = 1 AND ts >= {cutoff - DAY}) AS views_24h,
               count(*) FILTER (WHERE kind = 2 AND ts >= {cutoff - DAY}) AS favorites_24h,
               count(*) FILTER (WHERE kind = 3 AND ts >= {cutoff - DAY}) AS messages_24h
        FROM recent SEMI JOIN wanted_groups USING (microcat_id, region_id)
        GROUP BY item_id;

        CREATE TABLE inventory AS
        SELECT c.*,
               coalesce(a.events + 2 * a.favorites + 3 * a.messages
                        + 4 * a.views_24h + 8 * a.favorites_24h + 12 * a.messages_24h, 0) AS popularity,
               coalesce(a.events, 0) AS events
        FROM catalog c SEMI JOIN wanted_groups USING (microcat_id, region_id)
        {'INNER' if validate else 'LEFT'} JOIN activity a USING (item_id);

        DROP TABLE activity;
    """)


def item_neighbors(db):
    db.execute(f"""
        CREATE TABLE trails AS
        SELECT e.user_id, e.item_id, e.microcat_id, e.region_id, max(e.ts) AS ts, max(e.kind) AS kind
        FROM recent e SEMI JOIN wanted_groups USING (microcat_id, region_id)
        GROUP BY e.user_id, e.item_id, e.microcat_id, e.region_id;

        CREATE TABLE pairs AS
        WITH ordered AS (
            SELECT *,
                   list(struct_pack(item := item_id, t := ts, k := kind)) OVER trail AS nearby
            FROM trails
            WINDOW trail AS (
                PARTITION BY user_id, microcat_id, region_id ORDER BY ts, item_id
                ROWS BETWEEN 4 PRECEDING AND 4 FOLLOWING
            )
        )
        SELECT o.item_id AS anchor_item_id, n.item AS item_id, o.microcat_id, o.region_id,
               sum(CASE WHEN abs(o.ts - n.t) <= {HOUR} THEN 4 ELSE 1 END * n.k) AS pair_weight
        FROM ordered o SEMI JOIN wanted_items w ON w.item_id = o.item_id, unnest(o.nearby) AS u(n)
        WHERE n.item <> o.item_id AND abs(o.ts - n.t) <= {DAY}
        GROUP BY ALL;

        CREATE TABLE neighbors AS
        SELECT p.anchor_item_id, p.item_id, p.microcat_id, p.region_id,
               row_number() OVER (
                   PARTITION BY p.anchor_item_id, p.microcat_id, p.region_id
                   ORDER BY p.pair_weight / pow(4 + i.events, 0.35) DESC, p.pair_weight DESC, p.item_id
               ) AS co_rank
        FROM pairs p JOIN inventory i USING (item_id, microcat_id, region_id)
        QUALIFY co_rank <= 65;

        DROP TABLE pairs;
        DROP TABLE trails;
    """)


def prepare_candidate_sources(db):
    db.execute(f"""
        CREATE TABLE regional AS
        SELECT *, row_number() OVER (
            PARTITION BY microcat_id, region_id ORDER BY popularity DESC, item_id
        ) AS region_rank
        FROM inventory QUALIFY region_rank <= 40;

        CREATE TABLE local AS
        SELECT *, row_number() OVER (
            PARTITION BY microcat_id, region_id, location_id ORDER BY popularity DESC, item_id
        ) AS location_rank
        FROM inventory
        SEMI JOIN (SELECT DISTINCT microcat_id, region_id, location_id FROM anchors) a
            USING (microcat_id, region_id, location_id)
        QUALIFY location_rank <= 25;

        CREATE TABLE personal AS
        SELECT h.user_id, h.item_id, i.microcat_id, i.region_id,
               max(h.ts) AS last_seen, count(*) FILTER (WHERE h.kind = 1) AS views,
               max(h.ts) FILTER (WHERE h.kind = 2) AS last_favorite
        FROM recent h SEMI JOIN wanted_users USING (user_id)
        JOIN inventory i USING (item_id)
        WHERE h.kind IN (1, 2)
        GROUP BY h.user_id, h.item_id, i.microcat_id, i.region_id;

        DROP TABLE recent;
        CREATE TABLE ranked (request_id VARCHAR, item_id INTEGER, rank BIGINT);
    """)


def rank_batch(db, cutoff, batch, batches):
    db.execute(f"""
        CREATE OR REPLACE TEMP TABLE batch_anchors AS
        SELECT * FROM anchors WHERE hash(user_id) % {batches} = {batch};

        CREATE OR REPLACE TEMP TABLE candidates AS
        WITH sources AS (
            SELECT a.request_id, a.user_id, a.anchor_item_id, p.item_id,
                   5.0 + 2.4 * exp((p.last_seen - {cutoff}) / {18 * HOUR}.0)
                       + 0.55 * ln(1 + p.views)
                       + if(p.last_favorite IS NULL, 0, 1.8 + exp((p.last_favorite - {cutoff}) / {3 * DAY}.0))
                       AS personal_score,
                   0.0 AS co_score, 0.0 AS pop_score, 0.0 AS local_score
            FROM batch_anchors a JOIN personal p USING (user_id, microcat_id, region_id)
            QUALIFY row_number() OVER (PARTITION BY a.request_id ORDER BY personal_score DESC, p.item_id) <= 100
            UNION ALL
            SELECT a.request_id, a.user_id, a.anchor_item_id, n.item_id,
                   0, 3.2 / sqrt(n.co_rank), 0, 0
            FROM batch_anchors a JOIN neighbors n USING (anchor_item_id, microcat_id, region_id)
            UNION ALL
            SELECT a.request_id, a.user_id, a.anchor_item_id, r.item_id,
                   0, 0, 1.7 / sqrt(r.region_rank), 0
            FROM batch_anchors a JOIN regional r USING (microcat_id, region_id)
            UNION ALL
            SELECT a.request_id, a.user_id, a.anchor_item_id, l.item_id,
                   0, 0, 0, 1.1 / sqrt(l.location_rank)
            FROM batch_anchors a JOIN local l USING (microcat_id, region_id, location_id)
        )
        SELECT s.request_id, s.item_id, max(personal_score) AS personal_score,
               max(co_score) AS co_score, max(pop_score) AS pop_score, max(local_score) AS local_score
        FROM sources s ANTI JOIN contacts USING (user_id, item_id)
        WHERE s.item_id <> s.anchor_item_id
        GROUP BY s.request_id, s.item_id;

        CREATE OR REPLACE TEMP TABLE batch_ranked AS
        SELECT request_id, item_id, row_number() OVER (
            PARTITION BY request_id
            ORDER BY personal_score + co_score + pop_score + local_score DESC, item_id
        ) AS rank
        FROM candidates QUALIFY rank <= 100;

        CREATE OR REPLACE TEMP TABLE short_queries AS
        SELECT a.*, coalesce(n.found, 0) AS found
        FROM batch_anchors a LEFT JOIN (SELECT request_id, count(*) AS found FROM batch_ranked GROUP BY 1) n
        USING (request_id)
        WHERE coalesce(n.found, 0) < 10 AND a.microcat_id IS NOT NULL;

        INSERT INTO batch_ranked
        SELECT a.request_id, i.item_id, a.found + row_number() OVER (
            PARTITION BY a.request_id ORDER BY i.popularity DESC, i.item_id
        ) AS new_rank
        FROM short_queries a JOIN inventory i USING (microcat_id, region_id)
        ANTI JOIN contacts c ON c.user_id = a.user_id AND c.item_id = i.item_id
        ANTI JOIN batch_ranked r ON r.request_id = a.request_id AND r.item_id = i.item_id
        WHERE i.item_id <> a.anchor_item_id
        QUALIFY new_rank <= 10;

        INSERT INTO ranked SELECT * FROM batch_ranked;
        DROP TABLE candidates;
    """)


def validate(db, cutoff):
    db.execute(f"""
        CREATE TABLE labels AS
        SELECT DISTINCT a.request_id, h.item_id
        FROM history h JOIN inventory i USING (item_id)
        JOIN anchors a ON a.user_id = h.user_id AND a.microcat_id = i.microcat_id AND a.region_id = i.region_id
        ANTI JOIN contacts c ON c.user_id = a.user_id AND c.item_id = h.item_id
        WHERE h.event_type = 'first_text_message'
          AND h.event_time_offset_us >= {cutoff} AND h.event_time_offset_us < {cutoff + DAY}
          AND h.item_id <> a.anchor_item_id;
    """)
    return db.execute("""
        WITH ideal AS (
            SELECT request_id, count(*) AS positives FROM labels GROUP BY request_id
        ), ideal_at_10 AS (
            SELECT n, sum(1 / log2(j + 1) ORDER BY j) AS idcg
            FROM range(1, 11) AS counts(n), range(1, n + 1) AS positions(j)
            GROUP BY n
        ), scores AS (
            SELECT l.request_id, count(r.rank) AS hits,
                   sum(1 / log2(r.rank + 1) ORDER BY r.rank) FILTER (WHERE r.rank <= 10) AS dcg
            FROM labels l LEFT JOIN ranked r USING (request_id, item_id)
            GROUP BY l.request_id
        ), baseline AS (
            SELECT a.request_id, r.item_id, row_number() OVER (
                PARTITION BY a.request_id ORDER BY r.region_rank
            ) AS position
            FROM ideal i JOIN anchors a USING (request_id)
            JOIN regional r USING (microcat_id, region_id)
            ANTI JOIN contacts c ON c.user_id = a.user_id AND c.item_id = r.item_id
            WHERE a.anchor_item_id <> r.item_id
            QUALIFY position <= 10
        ), baseline_scores AS (
            SELECT l.request_id, sum(1 / log2(b.position + 1) ORDER BY b.position) AS dcg
            FROM labels l JOIN baseline b USING (request_id, item_id)
            GROUP BY l.request_id
        )
        SELECT count(*), avg(coalesce(s.dcg, 0) / d.idcg), avg(s.hits::DOUBLE / i.positives),
               avg(coalesce(b.dcg, 0) / d.idcg)
        FROM ideal i JOIN scores s USING (request_id) JOIN ideal_at_10 d ON d.n = least(i.positives, 10)
        LEFT JOIN baseline_scores b USING (request_id)
    """).fetchone()


def write_answers(db, output):
    db.execute("""
        CREATE TABLE predictions AS
        SELECT request_id, string_agg(item_id::VARCHAR, ' ' ORDER BY rank) AS item_ids
        FROM ranked WHERE rank <= 10 GROUP BY request_id
    """)
    for source, filename in (("requests", "answer.csv"), ("requests_extra", "answer_extra.csv")):
        db.execute(f"""
            COPY (
                SELECT q.request_id, coalesce(p.item_ids, '') AS item_ids
                FROM {source} q LEFT JOIN predictions p USING (request_id)
                ORDER BY q.request_id
            ) TO {sql_path(output / filename)} (FORMAT CSV, HEADER true)
        """)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", required=True, type=Path)
    parser.add_argument("--output", type=Path, default=Path("."))
    parser.add_argument("--temp", type=Path, default=Path("duckdb_tmp"))
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory", default="8GB")
    parser.add_argument("--validate-days", type=int, choices=range(1, 14))
    args = parser.parse_args()
    args.temp.mkdir(parents=True, exist_ok=True)
    args.output.mkdir(parents=True, exist_ok=True)
    validation = args.validate_days is not None
    cutoff = -(args.validate_days or 0) * DAY
    start = time.monotonic()
    with duckdb.connect(config={
        "threads": args.threads,
        "memory_limit": args.memory,
        "temp_directory": str(args.temp.resolve()),
        "preserve_insertion_order": False,
    }) as db:
        prepare(db, args.data, cutoff, validation)
        print(f"Данные и срез: {time.monotonic() - start:.1f} с", flush=True)
        item_neighbors(db)
        print(f"Соседи: {time.monotonic() - start:.1f} с", flush=True)
        prepare_candidate_sources(db)
        print(f"Источники кандидатов: {time.monotonic() - start:.1f} с", flush=True)
        # Обрабатываем группы запросов отдельно, чтобы не держать все списки кандидатов в памяти.
        for batch in range(12):
            rank_batch(db, cutoff, batch, 12)
        print(f"Ранжирование: {time.monotonic() - start:.1f} с", flush=True)
        if validation:
            total = db.execute("SELECT count(*) FROM queries").fetchone()[0]
            count, ndcg, recall, baseline = validate(db, cutoff)
            print(f"Запросы с целями: {count}/{total}")
            if count:
                print(f"NDCG@10={ndcg:.6f}; Recall@100={recall:.6f}")
                print(f"NDCG@10 популярности по микрокатегории и региону: {baseline:.6f}")
        else:
            write_answers(db, args.output)
        print(f"Всего: {time.monotonic() - start:.1f} с")


if __name__ == "__main__":
    main()
