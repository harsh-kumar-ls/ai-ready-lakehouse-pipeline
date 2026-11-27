"""Generate synthetic e-commerce source data (2 daily batches) with deliberate data-quality issues.

Batch 1: initial full extract. Batch 2: incremental extract with updated orders (CDC),
a customer address change (to exercise SCD Type 2), schema drift (new column) and bad rows.
"""
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)
RAW = Path(__file__).parent / "data" / "raw"
CITIES = ["Delhi", "Gurugram", "Bengaluru", "Mumbai", "Pune", "Hyderabad", "Jaipur", "Noida"]
CATEGORIES = ["Electronics", "Fashion", "Home", "Grocery", "Beauty"]


def write_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def main(n_customers=2000, n_products=300, n_orders_b1=50000, n_orders_b2=10000):
    customers = [
        {
            "customer_id": i,
            "name": f"Customer {i}",
            "email": f"user{i}@example.com",
            "phone": f"9{random.randint(100000000, 999999999)}",
            "city": random.choice(CITIES),
            "updated_at": "2026-11-01T00:00:00",
        }
        for i in range(1, n_customers + 1)
    ]
    products = [
        {"product_id": i, "product_name": f"Product {i}", "category": random.choice(CATEGORIES),
         "unit_price": round(random.uniform(99, 4999), 2)}
        for i in range(1, n_products + 1)
    ]
    write_csv(RAW / "batch_1" / "customers.csv", customers)
    write_csv(RAW / "batch_1" / "products.csv", products)

    base = datetime(2026, 11, 1)

    def order(oid, ts):
        p = random.choice(products)
        qty = random.randint(1, 5)
        return {"order_id": oid, "customer_id": random.randint(1, n_customers), "product_id": p["product_id"],
                "quantity": qty, "amount": round(qty * p["unit_price"], 2), "status": random.choice(["PLACED", "SHIPPED"]),
                "updated_at": ts.isoformat()}

    b1 = [order(i, base + timedelta(minutes=random.randint(0, 1439))) for i in range(1, n_orders_b1 + 1)]
    # data-quality issues in batch 1: duplicates, null keys, negative amounts
    b1 += random.sample(b1, n_orders_b1 // 100)                                  # exact duplicates
    for r in random.sample(b1, n_orders_b1 * 12 // 5000):
        r["customer_id"] = None                                    # null foreign key
    for r in random.sample(b1, n_orders_b1 * 8 // 5000):
        r["amount"] = -abs(r["amount"])                            # invalid amount
    (RAW / "batch_1").mkdir(parents=True, exist_ok=True)
    (RAW / "batch_1" / "orders.json").write_text("\n".join(json.dumps(r) for r in b1))

    day2 = base + timedelta(days=1)
    b2 = [order(n_orders_b1 + i, day2 + timedelta(minutes=random.randint(0, 1439))) for i in range(1, n_orders_b2 + 1)]
    # CDC: 6% of existing orders change status (late-arriving updates)
    for oid in random.sample(range(1, n_orders_b1 + 1), n_orders_b1 * 3 // 50):
        r = order(oid, day2 + timedelta(minutes=random.randint(0, 1439)))
        r["status"] = "DELIVERED"
        b2.append(r)
    for r in b2:
        r["channel"] = random.choice(["web", "app"])               # schema drift: new column
    for r in random.sample(b2, n_orders_b2 // 250):
        r["amount"] = -abs(r["amount"])
    (RAW / "batch_2").mkdir(parents=True, exist_ok=True)
    (RAW / "batch_2" / "orders.json").write_text("\n".join(json.dumps(r) for r in b2))

    # SCD2: 150 customers move city in batch 2
    moved = random.sample(customers, n_customers * 3 // 40)
    changed = []
    for c in moved:
        c2 = dict(c)
        c2["city"] = random.choice([x for x in CITIES if x != c["city"]])
        c2["updated_at"] = "2026-11-02T00:00:00"
        changed.append(c2)
    write_csv(RAW / "batch_2" / "customers.csv", changed)

    # documents for RAG ingestion (runbooks)
    docs = RAW / "docs"
    docs.mkdir(parents=True, exist_ok=True)
    topics = ["order-pipeline", "refund-flow", "inventory-sync", "payment-retries", "catalog-ingestion",
              "schema-drift", "late-arriving-data", "pii-handling", "cost-controls", "incident-response"]
    for t in topics:
        sections = [f"## {t} - section {s}\n" + " ".join(
            f"Step {k}: check the {t} job logs, validate row counts, re-run the failed task and record the root cause."
            for k in range(1, random.randint(6, 12))) for s in range(1, 6)]
        (docs / f"{t}.md").write_text(f"# Runbook: {t}\n\n" + "\n\n".join(sections))
    print(f"batch_1 orders={len(b1)} batch_2 orders={len(b2)} customers={len(customers)} changed={len(changed)} docs={len(topics)}")


if __name__ == "__main__":
    main()
