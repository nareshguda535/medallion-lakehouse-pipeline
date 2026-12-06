"""Medallion pipeline — local engine (pandas + delta-rs).

Implements the exact same bronze/silver/gold logic as the Spark engine, but
stores Delta tables with the ``deltalake`` (delta-rs) package, which needs no
JVM. This is a real Delta Lake implementation — tables have a transaction log,
support time travel and MERGE-based upserts — not a parquet stand-in.
"""
from __future__ import annotations

from pathlib import Path

import pandas as pd
from deltalake import DeltaTable, write_deltalake

import quality_checks as qc

ALLOWED_REGIONS = {"East", "West", "Central", "South"}


def bronze_ingest(raw_path: str, bronze_path: str, append: bool = False) -> pd.DataFrame:
    """Land raw JSON orders into the bronze Delta table, untouched."""
    df = pd.read_json(raw_path, lines=True)
    df["_ingest_file"] = Path(raw_path).name
    write_deltalake(bronze_path, df, mode="append" if append else "overwrite")
    print(f"bronze: wrote {len(df)} raw rows -> {bronze_path}")
    return df


def _clean(df: pd.DataFrame) -> pd.DataFrame:
    """Silver cleaning rules: dedupe, drop invalid rows, derive amounts."""
    df = df.drop(columns=[c for c in ["_ingest_file"] if c in df.columns])
    df = df.drop_duplicates()                                   # exact duplicates
    # Duplicate keys: deterministic rule — keep highest quantity, then price
    # (the Spark engine applies the identical rule via a window function).
    df = df.sort_values(["order_id", "quantity", "unit_price"]).drop_duplicates(
        "order_id", keep="last"
    )
    df = df[df["unit_price"].notna()]                           # null price
    df = df[df["quantity"] > 0]                                # negative quantity
    df = df[df["region"].isin(ALLOWED_REGIONS)]                # unexpected region
    df = df.copy()
    df["total_amount"] = (df["quantity"] * df["unit_price"]).round(2)
    return df.reset_index(drop=True)


def build_silver(bronze_path: str, silver_path: str, incremental: bool = False) -> pd.DataFrame:
    """Build (or MERGE into) the silver Delta table from bronze."""
    bronze = DeltaTable(bronze_path).to_pandas()
    if incremental and Path(silver_path).exists():
        # Only clean the newest batch's rows and upsert them by order_id.
        latest_file = bronze["_ingest_file"].max()
        new_rows = _clean(bronze[bronze["_ingest_file"] == latest_file])
        table = DeltaTable(silver_path)
        (
            table.merge(
                source=new_rows,
                predicate="target.order_id = source.order_id",
                source_alias="source",
                target_alias="target",
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )
        print(f"silver: MERGE upserted {len(new_rows)} rows -> {silver_path}")
    else:
        silver = _clean(bronze)
        write_deltalake(silver_path, silver, mode="overwrite")
        print(f"silver: wrote {len(silver)} cleaned rows -> {silver_path}")
    silver = DeltaTable(silver_path).to_pandas()
    qc.run_checks(silver, qc.silver_checks(silver), "silver (local engine)")
    return silver


def build_gold(silver: pd.DataFrame, gold_dir: str) -> dict[str, pd.DataFrame]:
    """Gold aggregates: revenue by category/region and daily revenue."""
    by_category_region = (
        silver.groupby(["category", "region"], as_index=False)
        .agg(orders=("order_id", "count"), revenue=("total_amount", "sum"))
        .sort_values("revenue", ascending=False)
    )
    daily = (
        silver.groupby("order_date", as_index=False)
        .agg(orders=("order_id", "count"), revenue=("total_amount", "sum"))
        .sort_values("order_date")
    )
    write_deltalake(f"{gold_dir}/revenue_by_category_region", by_category_region, mode="overwrite")
    write_deltalake(f"{gold_dir}/daily_revenue", daily, mode="overwrite")
    print(f"gold: wrote {len(by_category_region)} category/region rows, {len(daily)} daily rows")
    return {"by_category_region": by_category_region, "daily": daily}


def run(raw_files: list[str], warehouse: str) -> dict[str, pd.DataFrame]:
    """Run the full local pipeline for the given raw batch files."""
    bronze_path = f"{warehouse}/bronze/orders"
    silver_path = f"{warehouse}/silver/orders"
    for i, raw in enumerate(raw_files):
        bronze_ingest(raw, bronze_path, append=i > 0)
        silver = build_silver(bronze_path, silver_path, incremental=i > 0)
    return build_gold(silver, f"{warehouse}/gold")
