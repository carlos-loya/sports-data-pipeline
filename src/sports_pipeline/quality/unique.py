"""Fail loudly when a table that must have one row per key does not."""

from __future__ import annotations

import pandas as pd


class DuplicateRowsError(ValueError):
    pass


def require_unique(df: pd.DataFrame, keys: list[str], table: str) -> pd.DataFrame:
    """Return ``df`` unchanged, or raise naming the table and some repeated keys."""
    repeated = df[df.duplicated(keys, keep=False)]
    if not repeated.empty:
        sample = repeated[keys].drop_duplicates().head(3).to_dict("records")
        raise DuplicateRowsError(f"{table}: {len(repeated)} rows share a key {keys}, e.g. {sample}")
    return df
