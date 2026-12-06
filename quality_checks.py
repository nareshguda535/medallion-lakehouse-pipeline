"""Expectations-style data-quality checks for pandas DataFrames.

Each check returns a result dict; ``run_checks`` aggregates them and raises
``DataQualityError`` if any check marked as critical fails. The same module is
used by both the Spark engine and the local (delta-rs) engine so the quality
contract is identical in both paths.
"""
from __future__ import annotations

import pandas as pd


class DataQualityError(RuntimeError):
    """Raised when a critical data-quality check fails."""


def check_not_null(df: pd.DataFrame, column: str) -> dict:
    failures = int(df[column].isna().sum())
    return {"check": f"not_null({column})", "passed": failures == 0, "failures": failures}


def check_positive(df: pd.DataFrame, column: str) -> dict:
    failures = int((df[column] <= 0).sum())
    return {"check": f"positive({column})", "passed": failures == 0, "failures": failures}


def check_unique(df: pd.DataFrame, column: str) -> dict:
    failures = int(df.duplicated(subset=[column]).sum())
    return {"check": f"unique({column})", "passed": failures == 0, "failures": failures}


def check_allowed_values(df: pd.DataFrame, column: str, allowed: set[str]) -> dict:
    failures = int((~df[column].isin(allowed)).sum())
    return {"check": f"allowed_values({column})", "passed": failures == 0, "failures": failures}


def check_row_count(df: pd.DataFrame, minimum: int) -> dict:
    return {"check": f"row_count>={minimum}", "passed": len(df) >= minimum, "failures": 0}


def silver_checks(df: pd.DataFrame) -> list[dict]:
    """The quality contract every silver table must satisfy."""
    return [
        check_not_null(df, "order_id"),
        check_not_null(df, "unit_price"),
        check_positive(df, "quantity"),
        check_positive(df, "unit_price"),
        check_unique(df, "order_id"),
        check_allowed_values(df, "region", {"East", "West", "Central", "South"}),
        check_row_count(df, 100),
    ]


def run_checks(df: pd.DataFrame, checks: list[dict], layer: str) -> list[dict]:
    """Print a small report and raise on any failure."""
    print(f"\nData-quality report ({layer}) — {len(df)} rows")
    for result in checks:
        status = "PASS" if result["passed"] else "FAIL"
        print(f"  [{status}] {result['check']} (failures: {result['failures']})")
    failed = [c for c in checks if not c["passed"]]
    if failed:
        raise DataQualityError(f"{len(failed)} critical check(s) failed at {layer}: {failed}")
    return checks
