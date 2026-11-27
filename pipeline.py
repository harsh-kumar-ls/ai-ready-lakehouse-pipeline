"""Medallion lakehouse pipeline (bronze -> silver -> gold) on DuckDB + Parquet, plus a RAG ingestion step.

Features: metadata-driven ingestion, schema-drift detection, incremental (watermark/CDC) upserts,
data-quality checks with a quarantine table, PII masking, star schema with SCD Type 2,
window-function aggregates, incremental document chunking for RAG, run metrics + logging.
"""
import hashlib
import json
import logging
import sys
import time
from pathlib import Path

import duckdb

ROOT = Path(__file__).parent
RAW, LAKE = ROOT / "data" / "raw", ROOT / "data" / "lake"
STATE = LAKE / "_state.json"
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("lakehouse")

# metadata-driven source config: one entry per source, no per-source code
SOURCES = {
    "orders": {"file": "orders.json", "format": "json", "key": "order_id",
               "schema": ["order_id", "customer_id", "product_id", "quantity", "amount", "status", "updated_at"]},
    "customers": {"file": "customers.csv", "format": "csv", "key": "customer_id",
                  "schema": ["customer_id", "name", "email", "phone", "city", "updated_at"]},
    "products": {"file": "products.csv", "format": "csv", "key": "product_id",
                 "schema": ["product_id", "product_name", "category", "unit_price"]},
}


def load_state():
    return json.loads(STATE.read_text()) if STATE.exists() else {"processed_batches": [], "orders_watermark": None, "doc_hashes": {}}


def connect():
    LAKE.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(LAKE / "lakehouse.duckdb"))


def bronze(con, batch, metrics):
    """Land raw files as Parquet with ingestion metadata; detect schema drift."""
    for name, cfg in SOURCES.items():
        src = RAW / batch / cfg["file"]
        if not src.exists():
            continue
        reader = f"read_json_auto('{src}')" if cfg["format"] == "json" else f"read_csv_auto('{src}', header=true)"
        out = LAKE / "bronze" / name / f"{batch}.parquet"
        out.parent.mkdir(parents=True, exist_ok=True)
        con.execute(f"""COPY (SELECT *, '{batch}' AS _batch_id, now() AS _ingested_at, '{src.name}' AS _source_file
                         FROM {reader}) TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)""")
        cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {reader}").fetchall()]
        drift = sorted(set(cols) - set(cfg["schema"]))
        if drift:
            log.warning("schema drift in %s/%s: new columns %s (kept in bronze, ignored downstream)", batch, name, drift)
            metrics["schema_drift"].append({"batch": batch, "source": name, "new_columns": drift})
        n = con.execute(f"SELECT count(*) FROM '{out}'").fetchone()[0]
        metrics["bronze_rows"][f"{batch}/{name}"] = n


def silver(con, batch, state, metrics):
    """Clean, dedupe, validate, mask PII, and incrementally upsert into silver tables."""
    con.execute("""CREATE TABLE IF NOT EXISTS silver_orders (order_id BIGINT PRIMARY KEY, customer_id BIGINT,
                   product_id BIGINT, quantity INT, amount DOUBLE, status VARCHAR, updated_at TIMESTAMP)""")
    con.execute("""CREATE TABLE IF NOT EXISTS quarantine_orders (order_id BIGINT, reason VARCHAR, _batch_id VARCHAR)""")
    path = LAKE / "bronze" / "orders" / f"{batch}.parquet"
    wm = state["orders_watermark"]
    wm_filter = f"AND CAST(updated_at AS TIMESTAMP) > TIMESTAMP '{wm}'" if wm else ""
    # dedupe: keep latest version per key (window function), only rows newer than the watermark
    con.execute(f"""CREATE OR REPLACE TEMP TABLE staged AS
        SELECT order_id, customer_id, product_id, quantity, amount, status, CAST(updated_at AS TIMESTAMP) AS updated_at
        FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) AS rn
              FROM '{path}' WHERE 1=1 {wm_filter}) WHERE rn = 1""")
    staged = con.execute("SELECT count(*) FROM staged").fetchone()[0]
    raw = con.execute(f"SELECT count(*) FROM '{path}'").fetchone()[0]
    # data-quality rules -> quarantine
    rules = {"null_customer_id": "customer_id IS NULL", "non_positive_amount": "amount <= 0",
             "bad_quantity": "quantity IS NULL OR quantity <= 0"}
    for reason, cond in rules.items():
        con.execute(f"INSERT INTO quarantine_orders SELECT order_id, '{reason}', '{batch}' FROM staged WHERE {cond}")
    bad = " OR ".join(f"({c})" for c in rules.values())
    quarantined = con.execute(f"SELECT count(*) FROM staged WHERE {bad}").fetchone()[0]
    con.execute(f"DELETE FROM staged WHERE {bad}")
    before = con.execute("SELECT count(*) FROM silver_orders").fetchone()[0]
    updated = con.execute("SELECT count(*) FROM staged s JOIN silver_orders o USING (order_id)").fetchone()[0]
    con.execute("INSERT OR REPLACE INTO silver_orders SELECT * FROM staged")  # upsert (CDC)
    after = con.execute("SELECT count(*) FROM silver_orders").fetchone()[0]
    state["orders_watermark"] = str(con.execute("SELECT max(updated_at) FROM silver_orders").fetchone()[0])
    metrics["silver"][batch] = {"raw_rows": raw, "deduped_new_rows": staged, "duplicates_dropped": raw - staged if not wm else None,
                                "quarantined": quarantined, "inserted": after - before, "updated_cdc": updated}

    # customers with PII masked (sha256 email, last-4 phone)
    cpath = LAKE / "bronze" / "customers" / f"{batch}.parquet"
    if cpath.exists():
        con.execute(f"""CREATE OR REPLACE TEMP TABLE stg_customers AS SELECT customer_id, name,
            sha256(lower(email)) AS email_hash, 'XXXXXX' || right(CAST(phone AS VARCHAR), 4) AS phone_masked,
            city, CAST(updated_at AS TIMESTAMP) AS updated_at FROM '{cpath}'""")
    ppath = LAKE / "bronze" / "products" / f"{batch}.parquet"
    if ppath.exists():
        con.execute(f"CREATE OR REPLACE TABLE silver_products AS SELECT product_id, product_name, category, unit_price FROM '{ppath}'")


def gold(con, batch, metrics):
    """Star schema: SCD Type 2 customer dimension, product dimension, order fact, daily revenue mart."""
    con.execute("""CREATE TABLE IF NOT EXISTS dim_customer (customer_sk BIGINT, customer_id BIGINT, name VARCHAR,
                   email_hash VARCHAR, phone_masked VARCHAR, city VARCHAR, valid_from TIMESTAMP, valid_to TIMESTAMP,
                   is_current BOOLEAN)""")
    if con.execute("SELECT count(*) FROM duckdb_tables() WHERE table_name='stg_customers'").fetchone()[0]:
        # close current rows whose tracked attribute (city) changed
        changed = con.execute("""SELECT count(*) FROM stg_customers s JOIN dim_customer d
                                 ON s.customer_id = d.customer_id AND d.is_current AND s.city <> d.city""").fetchone()[0]
        con.execute("""UPDATE dim_customer d SET valid_to = s.updated_at, is_current = false FROM stg_customers s
                       WHERE s.customer_id = d.customer_id AND d.is_current AND s.city <> d.city""")
        con.execute("""INSERT INTO dim_customer
            SELECT (SELECT coalesce(max(customer_sk), 0) FROM dim_customer) + row_number() OVER (ORDER BY s.customer_id),
                   s.customer_id, s.name, s.email_hash, s.phone_masked, s.city, s.updated_at, NULL, true
            FROM stg_customers s LEFT JOIN dim_customer d ON s.customer_id = d.customer_id AND d.is_current
            WHERE d.customer_id IS NULL""")
        metrics["scd2_changes"][batch] = changed
    con.execute("CREATE OR REPLACE TABLE dim_product AS SELECT * FROM silver_products")
    con.execute("""CREATE OR REPLACE TABLE fact_orders AS
        SELECT o.order_id, d.customer_sk, o.product_id, o.quantity, o.amount, o.status, o.updated_at,
               CAST(o.updated_at AS DATE) AS order_date
        FROM silver_orders o LEFT JOIN dim_customer d
          ON o.customer_id = d.customer_id AND o.updated_at >= d.valid_from
         AND (d.valid_to IS NULL OR o.updated_at < d.valid_to)""")
    con.execute("""CREATE OR REPLACE TABLE mart_daily_revenue AS
        WITH daily AS (SELECT order_date, p.category, sum(amount) AS revenue, count(*) AS orders
                       FROM fact_orders f JOIN dim_product p USING (product_id) GROUP BY ALL)
        SELECT *, sum(revenue) OVER (PARTITION BY category ORDER BY order_date) AS running_revenue,
               rank() OVER (PARTITION BY order_date ORDER BY revenue DESC) AS category_rank FROM daily""")
    for t in ["dim_customer", "dim_product", "fact_orders", "mart_daily_revenue"]:
        out = LAKE / "gold" / f"{t}.parquet"
        out.parent.mkdir(parents=True, exist_ok=True)
        con.execute(f"COPY {t} TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)")
        metrics["gold_rows"][t] = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
    orphans = con.execute("SELECT count(*) FROM fact_orders WHERE customer_sk IS NULL").fetchone()[0]
    metrics["reconciliation"][batch] = {"silver_orders": con.execute("SELECT count(*) FROM silver_orders").fetchone()[0],
                                        "fact_orders": metrics["gold_rows"]["fact_orders"], "orphan_facts": orphans}


def rag_ingest(state, metrics, chunk_words=120, overlap=20):
    """Chunk runbooks with overlap + metadata; re-chunk only documents whose content hash changed."""
    out = LAKE / "rag" / "chunks.jsonl"
    out.parent.mkdir(parents=True, exist_ok=True)
    existing = [json.loads(l) for l in out.read_text().splitlines()] if out.exists() else []
    changed_docs, kept = [], []
    for doc in sorted((RAW / "docs").glob("*.md")):
        h = hashlib.sha256(doc.read_bytes()).hexdigest()
        if state["doc_hashes"].get(doc.name) == h:
            continue
        changed_docs.append(doc)
        state["doc_hashes"][doc.name] = h
    names = {d.name for d in changed_docs}
    kept = [c for c in existing if c["doc"] not in names]
    new = []
    for doc in changed_docs:
        words = doc.read_text().split()
        step = chunk_words - overlap
        for i, start in enumerate(range(0, max(len(words) - overlap, 1), step)):
            text = " ".join(words[start:start + chunk_words])
            new.append({"chunk_id": f"{doc.stem}-{i}", "doc": doc.name, "position": i, "n_words": len(text.split()),
                        "sha256": hashlib.sha256(text.encode()).hexdigest()[:16], "text": text})
    out.write_text("\n".join(json.dumps(c) for c in kept + new))
    metrics["rag"] = {"docs_rechunked": len(changed_docs), "chunks_written": len(new), "total_chunks": len(kept) + len(new)}


def run(batches):
    state = load_state()
    con = connect()
    for batch in batches:
        if batch in state["processed_batches"]:
            log.info("batch %s already processed, skipping (idempotent)", batch)
            continue
        t0 = time.perf_counter()
        metrics = {"batch": batch, "bronze_rows": {}, "schema_drift": [], "silver": {}, "scd2_changes": {},
                   "gold_rows": {}, "reconciliation": {}}
        bronze(con, batch, metrics)
        silver(con, batch, state, metrics)
        gold(con, batch, metrics)
        rag_ingest(state, metrics)
        metrics["seconds"] = round(time.perf_counter() - t0, 2)
        state["processed_batches"].append(batch)
        STATE.write_text(json.dumps(state, indent=1))
        (LAKE / "_runs").mkdir(exist_ok=True)
        (LAKE / "_runs" / f"{batch}.json").write_text(json.dumps(metrics, indent=1, default=str))
        log.info("batch %s done in %ss: %s", batch, metrics["seconds"], json.dumps(metrics["silver"][batch]))
    con.close()


if __name__ == "__main__":
    run(sys.argv[1:] or ["batch_1", "batch_2"])
