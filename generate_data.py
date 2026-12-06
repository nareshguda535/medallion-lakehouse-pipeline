"""Generate synthetic sales data (including a few deliberately dirty records).

The dirty records exist on purpose: the silver layer and the data-quality
checks in this project are supposed to catch and clean them.

Usage:
    python generate_data.py --batch 1   # writes data/raw/batch1.json
    python generate_data.py --batch 2   # incremental batch (new + updated rows)
"""
from __future__ import annotations

import argparse
import json
import random
from datetime import date, timedelta
from pathlib import Path

PRODUCTS = [
    ("Laptop Stand", "Accessories", 49.99),
    ("Wireless Mouse", "Accessories", 29.99),
    ("Mechanical Keyboard", "Accessories", 89.99),
    ("USB-C Hub", "Accessories", 59.99),
    ("Noise-Cancelling Headphones", "Audio", 199.99),
    ("Bluetooth Speaker", "Audio", 79.99),
    ("4K Monitor", "Displays", 349.99),
    ("Portable Monitor", "Displays", 179.99),
]
REGIONS = ["East", "West", "Central", "South"]


def make_orders(batch: int, n: int = 200, seed: int = 42) -> list[dict]:
    """Create a list of synthetic order dicts for the given batch."""
    rng = random.Random(seed + batch)
    start = date(2026, 1, 1) + timedelta(days=(batch - 1) * 30)
    orders: list[dict] = []
    for i in range(n):
        product, category, price = rng.choice(PRODUCTS)
        qty = rng.randint(1, 5)
        orders.append(
            {
                "order_id": f"B{batch}-{i:04d}",
                "order_date": (start + timedelta(days=rng.randint(0, 29))).isoformat(),
                "customer_id": f"CUST-{rng.randint(1, 60):03d}",
                "product": product,
                "category": category,
                "quantity": qty,
                "unit_price": price,
                "region": rng.choice(REGIONS),
            }
        )
    if batch == 1:
        # Deliberate defects for the DQ checks / silver cleaning to handle:
        orders[3]["quantity"] = -2                      # negative quantity
        orders[5]["unit_price"] = None                  # null price
        orders[7]["region"] = "Unknown"                 # unexpected region value
        orders.append(dict(orders[10]))                 # exact duplicate row
        orders[12]["order_id"] = orders[11]["order_id"]  # duplicate key, diff values
        orders[12]["quantity"] = 99
    if batch == 2:
        # One update to an existing batch-1 order (tests incremental merge):
        orders.append(
            {
                "order_id": "B1-0001",
                "order_date": "2026-01-03",
                "customer_id": "CUST-007",
                "product": "Wireless Mouse",
                "category": "Accessories",
                "quantity": 10,
                "unit_price": 29.99,
                "region": "East",
            }
        )
    return orders


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=int, default=1)
    parser.add_argument("--out-dir", default="data/raw")
    args = parser.parse_args()
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    orders = make_orders(args.batch)
    path = out / f"batch{args.batch}.json"
    with path.open("w") as fh:
        for row in orders:
            fh.write(json.dumps(row) + "\n")
    print(f"Wrote {len(orders)} orders to {path}")


if __name__ == "__main__":
    main()
