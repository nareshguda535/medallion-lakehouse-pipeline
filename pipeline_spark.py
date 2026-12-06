"""Medallion pipeline — Spark engine (PySpark + Delta Lake).

The production-shaped implementation: a local Spark session configured with
the Delta Lake extensions. Bronze lands raw data as-is, silver applies the
cleaning rules and the shared data-quality contract, gold holds business
aggregates. Incremental batches are applied to silver with a Delta MERGE.
"""
from __future__ import annotations

import pandas as pd
from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession, Window, functions as F

import quality_checks as qc

ALLOWED_REGIONS = ("East", "West", "Central", "South")


def get_spark() -> SparkSession:
    builder = (
        SparkSession.builder.appName("medallion-lakehouse")
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def bronze_ingest(spark: SparkSession, raw_path: str, bronze_path: str, append: bool = False) -> None:
    df = spark.read.json(raw_path).withColumn("_ingest_file", F.lit(raw_path.split("/")[-1]))
    df.write.format("delta").mode("append" if append else "overwrite").save(bronze_path)
    print(f"bronze: wrote {df.count()} raw rows -> {bronze_path}")


def _clean(df):
    # Duplicate keys: deterministic rule — keep highest quantity, then price
    # (dropDuplicates(["order_id"]) would keep an arbitrary row instead; the
    # local engine applies this identical rule).
    window = Window.partitionBy("order_id").orderBy(
        F.desc("quantity"), F.desc("unit_price")
    )
    return (
        df.drop("_ingest_file")
        .dropDuplicates()
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .filter(F.col("unit_price").isNotNull())
        .filter(F.col("quantity") > 0)
        .filter(F.col("region").isin(*ALLOWED_REGIONS))
        .withColumn("total_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    )


def build_silver(spark: SparkSession, bronze_path: str, silver_path: str, incremental: bool = False):
    bronze = spark.read.format("delta").load(bronze_path)
    if incremental:
        latest = bronze.agg(F.max("_ingest_file")).collect()[0][0]
        new_rows = _clean(bronze.filter(F.col("_ingest_file") == latest))
        target = DeltaTable.forPath(spark, silver_path)
        (
            target.alias("target")
            .merge(new_rows.alias("source"), "target.order_id = source.order_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        print(f"silver: MERGE upserted {new_rows.count()} rows -> {silver_path}")
    else:
        silver = _clean(bronze)
        silver.write.format("delta").mode("overwrite").save(silver_path)
        print(f"silver: wrote {silver.count()} cleaned rows -> {silver_path}")
    silver = spark.read.format("delta").load(silver_path)
    pdf: pd.DataFrame = silver.toPandas()
    qc.run_checks(pdf, qc.silver_checks(pdf), "silver (Spark engine)")
    return silver


def build_gold(silver, gold_dir: str) -> dict[str, pd.DataFrame]:
    by_category_region = (
        silver.groupBy("category", "region")
        .agg(F.count("order_id").alias("orders"), F.sum("total_amount").alias("revenue"))
        .orderBy(F.desc("revenue"))
    )
    daily = silver.groupBy("order_date").agg(
        F.count("order_id").alias("orders"), F.sum("total_amount").alias("revenue")
    )
    by_category_region.write.format("delta").mode("overwrite").save(f"{gold_dir}/revenue_by_category_region")
    daily.write.format("delta").mode("overwrite").save(f"{gold_dir}/daily_revenue")
    print("gold: aggregates written")
    return {"by_category_region": by_category_region.toPandas(), "daily": daily.toPandas()}


def run(raw_files: list[str], warehouse: str) -> dict[str, pd.DataFrame]:
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        bronze_path = f"{warehouse}/bronze/orders"
        silver_path = f"{warehouse}/silver/orders"
        for i, raw in enumerate(raw_files):
            bronze_ingest(spark, raw, bronze_path, append=i > 0)
            silver = build_silver(spark, bronze_path, silver_path, incremental=i > 0)
        return build_gold(silver, f"{warehouse}/gold")
    finally:
        spark.stop()
