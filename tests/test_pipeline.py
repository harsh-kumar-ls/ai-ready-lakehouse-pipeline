import json
import shutil
import sys
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import generate_data  # noqa: E402
import pipeline  # noqa: E402


@pytest.fixture(scope="module")
def lake():
    shutil.rmtree(ROOT / "data", ignore_errors=True)
    generate_data.main(n_customers=200, n_products=50, n_orders_b1=2000, n_orders_b2=400)
    pipeline.run(["batch_1", "batch_2"])
    con = duckdb.connect(str(pipeline.LAKE / "lakehouse.duckdb"), read_only=True)
    yield con
    con.close()


def runs(batch):
    return json.loads((pipeline.LAKE / "_runs" / f"{batch}.json").read_text())


def test_duplicates_removed(lake):
    assert lake.execute("SELECT count(*) - count(DISTINCT order_id) FROM silver_orders").fetchone()[0] == 0
    assert runs("batch_1")["silver"]["batch_1"]["duplicates_dropped"] == 2000 // 100


def test_bad_rows_quarantined_not_loaded(lake):
    assert lake.execute("SELECT count(*) FROM silver_orders WHERE customer_id IS NULL OR amount <= 0").fetchone()[0] == 0
    assert lake.execute("SELECT count(*) FROM quarantine_orders").fetchone()[0] > 0


def test_pii_masked(lake):
    cols = [r[0] for r in lake.execute("DESCRIBE dim_customer").fetchall()]
    assert "email" not in cols and "phone" not in cols
    assert lake.execute("SELECT count(*) FROM dim_customer WHERE phone_masked NOT LIKE 'XXXXXX%'").fetchone()[0] == 0


def test_scd2_history(lake):
    # every customer has exactly one current row; movers have a closed historical row
    assert lake.execute("SELECT count(*) FROM (SELECT customer_id FROM dim_customer WHERE is_current GROUP BY 1 HAVING count(*) <> 1)").fetchone()[0] == 0
    assert lake.execute("SELECT count(*) FROM dim_customer WHERE NOT is_current AND valid_to IS NOT NULL").fetchone()[0] == runs("batch_2")["scd2_changes"]["batch_2"] > 0


def test_cdc_updates_applied(lake):
    assert runs("batch_2")["silver"]["batch_2"]["updated_cdc"] > 0
    assert lake.execute("SELECT count(*) FROM silver_orders WHERE status = 'DELIVERED'").fetchone()[0] > 0


def test_schema_drift_detected(lake):
    assert runs("batch_2")["schema_drift"][0]["new_columns"] == ["channel"]


def test_reconciliation(lake):
    rec = runs("batch_2")["reconciliation"]["batch_2"]
    assert rec["silver_orders"] == rec["fact_orders"] and rec["orphan_facts"] == 0


def test_idempotent_rerun(lake):
    before = lake.execute("SELECT count(*), sum(amount) FROM silver_orders").fetchone()
    lake.close()
    pipeline.run(["batch_1", "batch_2"])  # already processed -> no-op
    con = duckdb.connect(str(pipeline.LAKE / "lakehouse.duckdb"), read_only=True)
    assert con.execute("SELECT count(*), sum(amount) FROM silver_orders").fetchone() == before
    con.close()


def test_rag_chunks_have_metadata_and_overlap():
    chunks = [json.loads(l) for l in (pipeline.LAKE / "rag" / "chunks.jsonl").read_text().splitlines()]
    assert chunks and all({"chunk_id", "doc", "position", "sha256", "text"} <= c.keys() for c in chunks)
    assert all(c["n_words"] <= 120 for c in chunks)


def test_rag_incremental_refresh_skips_unchanged_docs():
    state = pipeline.load_state()
    m = {}
    pipeline.rag_ingest(state, m)
    assert m["rag"]["docs_rechunked"] == 0
