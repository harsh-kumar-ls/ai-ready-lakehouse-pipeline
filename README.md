# AI-Ready Lakehouse Pipeline

Medallion (bronze → silver → gold) lakehouse on **Python + SQL (DuckDB) + Parquet**, with an AI/RAG ingestion step.

| Layer | What happens |
|---|---|
| Bronze | Metadata-driven ingestion of CSV/JSON into ZSTD Parquet with batch/source/ingest-time metadata; **schema-drift detection** |
| Silver | `ROW_NUMBER()` dedup, type casting, **data-quality rules → quarantine table**, **PII masking** (SHA-256 email, masked phone), **watermark-based incremental loads + CDC upserts** |
| Gold | **Star schema**: `dim_customer` (**SCD Type 2**), `dim_product`, `fact_orders` (point-in-time join), `mart_daily_revenue` (CTE + window functions); **reconciliation** checks |
| RAG | Runbooks chunked (120 words, 20 overlap) with metadata + content hashes; **only changed documents are re-chunked** (vector-index refresh ready) |

Run metrics are written per batch to `data/lake/_runs/<batch>.json`; reruns are idempotent.

## Results (synthetic e-commerce data, 2 daily batches)
- 63,500 raw order rows, 2,000 customers, 300 products
- 500 duplicates removed; 240 bad rows quarantined by 3 DQ rules
- Incremental batch: 9,979 inserts + 2,981 CDC updates; schema drift (`channel`) detected
- 150 SCD Type 2 history rows; reconciliation 59,779 silver = 59,779 fact rows, 0 orphans
- 10 runbooks → 81 overlapping chunks; unchanged docs skipped on refresh
- Both batches in ~0.4 s; 10 pytest tests in GitHub Actions CI

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python generate_data.py && .venv/bin/python pipeline.py
.venv/bin/python -m pytest -q
```
