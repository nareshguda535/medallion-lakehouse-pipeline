# Medallion Lakehouse Pipeline — PySpark + Delta Lake

A complete bronze → silver → gold lakehouse pipeline over synthetic sales
data, with expectations-style data-quality checks and MERGE-based incremental
loads. All data is generated in-code; nothing comes from any real system.

## What it demonstrates

- Medallion architecture with Delta Lake tables (transaction log, upserts)
- Data-quality contracts enforced at the silver layer (not-null, positivity,
  uniqueness, allowed-values, row-count checks) — the generator deliberately
  plants dirty records (negative quantity, null price, bad region, duplicate
  keys) and the pipeline cleans/fails on them
- Incremental processing: batch 2 is applied with a Delta `MERGE` upsert,
  including an update to an existing order
- Two interchangeable engines running the *same* logic and quality contract:
  - **Spark engine** (`pipeline_spark.py`) — PySpark + delta-spark, local Spark session
  - **Local engine** (`pipeline_local.py`) — pandas + delta-rs (`deltalake`), real
    Delta tables with no JVM required

## Tech stack

Python · PySpark · Delta Lake (delta-spark / delta-rs) · pandas · pyarrow

## Architecture

```mermaid
flowchart LR
    GEN[generate_data.py<br/>synthetic orders JSON] --> BRONZE[(Bronze Delta<br/>raw, as-is)]
    BRONZE --> SILVER[(Silver Delta<br/>cleaned, deduped,<br/>total_amount)]
    SILVER --> GOLD1[(Gold: revenue by<br/>category / region)]
    SILVER --> GOLD2[(Gold: daily revenue)]
    DQ[quality_checks.py<br/>expectations-style] -. enforced at .-> SILVER
    B2[Batch 2 JSON] -->|append + MERGE upsert| BRONZE
```

## Setup

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
# Spark engine only: a Java 11/17 runtime must also be installed.
```

## Run the demo

```bash
python demo.py              # auto: Spark if JVM+pyspark present, else local engine
python demo.py --engine local
python demo.py --engine spark
```

The demo generates batch 1, builds all three layers, runs the DQ report, then
generates batch 2 and applies it incrementally. Gold aggregates are printed at
each stage; tables land under `data/warehouse/`.

Both engines are verified end-to-end and produce identical results (same
silver row counts, all DQ checks green, identical gold totals), including the
deterministic duplicate-key rule: when an `order_id` appears twice, the row
with the highest quantity (then price) wins in both engines.

## Project structure

```
generate_data.py    synthetic order generator (plants deliberate defects)
quality_checks.py   shared expectations-style DQ checks + report
pipeline_spark.py   PySpark + Delta implementation
pipeline_local.py   pandas + delta-rs implementation (same logic)
demo.py             end-to-end runner with engine selection
```

## Skills demonstrated

Lakehouse/medallion design · Delta Lake (MERGE, transaction log) · PySpark
transformations · data-quality engineering · incremental load patterns ·
engine portability (Spark ↔ delta-rs) · Python packaging and CLI tooling
