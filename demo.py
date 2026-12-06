"""End-to-end demo: generate data -> bronze -> silver -> gold -> incremental load.

Engine selection:
  --engine spark   PySpark + Delta Lake (needs a JVM and pyspark/delta-spark)
  --engine local   pandas + delta-rs (no JVM needed, same Delta tables/logic)
  --engine auto    Spark when available, otherwise local (default)

Run:
    python demo.py
"""
from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).parent
WAREHOUSE = str(ROOT / "data" / "warehouse")


def spark_available() -> bool:
    if shutil.which("java") is None:
        return False
    try:
        import delta  # noqa: F401
        import pyspark  # noqa: F401
        return True
    except ImportError:
        return False


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", choices=["auto", "spark", "local"], default="auto")
    args = parser.parse_args()

    engine = args.engine
    if engine == "auto":
        engine = "spark" if spark_available() else "local"
    print(f"=== Medallion lakehouse demo (engine: {engine}) ===")

    # Clean slate so the demo is repeatable.
    warehouse = Path(WAREHOUSE)
    if warehouse.exists():
        shutil.rmtree(warehouse)

    # Batch 1: initial load.
    subprocess.run([sys.executable, "generate_data.py", "--batch", "1"], check=True, cwd=ROOT)
    if engine == "spark":
        import pipeline_spark as pipeline
    else:
        import pipeline_local as pipeline
    gold = pipeline.run([str(ROOT / "data/raw/batch1.json")], WAREHOUSE)
    print("\nGold — revenue by category/region (top 5):")
    print(gold["by_category_region"].head(5).to_string(index=False))

    # Batch 2: incremental load with a MERGE (includes an update to B1-0001).
    subprocess.run([sys.executable, "generate_data.py", "--batch", "2"], check=True, cwd=ROOT)
    gold = pipeline.run(
        [str(ROOT / "data/raw/batch1.json"), str(ROOT / "data/raw/batch2.json")], WAREHOUSE
    ) if engine == "local" else _spark_incremental()
    print("\nGold after incremental batch (top 5):")
    print(gold["by_category_region"].head(5).to_string(index=False))
    print(f"\nTotal gold revenue: ${gold['by_category_region']['revenue'].sum():,.2f}")
    print("Demo complete: bronze/silver/gold Delta tables are under data/warehouse/")


def _spark_incremental():
    """Spark path: ingest batch 2 and MERGE it (batch 1 already loaded)."""
    import pipeline_spark as pipeline

    spark = pipeline.get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        bronze_path = f"{WAREHOUSE}/bronze/orders"
        silver_path = f"{WAREHOUSE}/silver/orders"
        pipeline.bronze_ingest(spark, str(ROOT / "data/raw/batch2.json"), bronze_path, append=True)
        silver = pipeline.build_silver(spark, bronze_path, silver_path, incremental=True)
        return pipeline.build_gold(silver, f"{WAREHOUSE}/gold")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
