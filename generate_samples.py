"""
run this once to generate sample source files so you can test the pipeline
without needing real data
"""

import os
import csv
import json
import sqlite3
import random

os.makedirs("sources", exist_ok=True)

# --- users.csv ---
print("generating users.csv")
with open("sources/users.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["id", "name", "email"])
    names = ["alice", "bob", "carol", "dave", "eve", "frank", "grace", "hank"]
    for i in range(1, 21):
        name = names[i % len(names)]
        w.writerow([i, name, f"{name}{i}@example.com"])

# --- orders.json ---
print("generating orders.json")
statuses = ["pending", "shipped", "delivered", "cancelled"]
orders = []
for i in range(1, 31):
    orders.append({
        "order_id": i,
        "user_id":  random.randint(1, 20),
        "total":    round(random.uniform(5.0, 500.0), 2),
        "status":   random.choice(statuses),
    })
with open("sources/orders.json", "w") as f:
    json.dump(orders, f, indent=2)

# --- warehouse.db with inventory table (the sql source) ---
print("generating warehouse.db")
conn = sqlite3.connect("sources/warehouse.db")
conn.execute("DROP TABLE IF EXISTS inventory")
conn.execute("CREATE TABLE inventory (product_id INTEGER, qty INTEGER)")
for pid in range(1, 11):
    conn.execute("INSERT INTO inventory VALUES (?, ?)", (pid, random.randint(0, 200)))
conn.commit()
conn.close()

# --- products.parquet (only if pandas + pyarrow are around) ---
try:
    import pandas as pd
    print("generating products.parquet")
    skus = [f"SKU-{1000+i}" for i in range(10)]
    df = pd.DataFrame({
        "product_id": list(range(1, 11)),
        "sku":        skus,
        "price":      [round(random.uniform(1.0, 100.0), 2) for _ in range(10)],
    })
    df.to_parquet("sources/products.parquet", index=False)
except ImportError:
    print("skipping products.parquet - pandas/pyarrow not installed")
    print("install with: pip install pandas pyarrow")

print("done - run python pipeline.py to test")
