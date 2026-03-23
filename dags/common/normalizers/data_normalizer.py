"""
Base Data Normalizer with pluggable column mapping and type coercion.

Demonstrates:
- Abstract normalizer pattern for format-agnostic data cleaning
- Column rename mapping (source → target schema)
- Type coercion with configurable defaults
- Null value handling and standardization
- Custom preprocessor hooks for domain-specific logic
"""
import logging
from typing import Any, Callable, Dict, List, Optional

import pandas as pd

log = logging.getLogger(__name__)


class DataNormalizer:
    """
    Base normalizer that applies a sequence of transformations:
    1. Column selection/rename
    2. Type coercion
    3. Null value standardization
    4. Custom preprocessor functions

    Subclasses override or extend for format-specific behavior.
    """

    def __init__(
        self,
        column_mapping: Optional[Dict[str, str]] = None,
        type_mapping: Optional[Dict[str, str]] = None,
        null_values: Optional[List[str]] = None,
        preprocessors: Optional[List[Callable]] = None,
        drop_unmapped_columns: bool = False,
    ):
        self.column_mapping = column_mapping or {}
        self.type_mapping = type_mapping or {}
        self.null_values = null_values or ["", "N/A", "null", "NULL", "None", "NA", "-"]
        self.preprocessors = preprocessors or []
        self.drop_unmapped_columns = drop_unmapped_columns

    def normalize(self, df: pd.DataFrame) -> pd.DataFrame:
        """Apply full normalization pipeline to a DataFrame."""
        log.info(f"Normalizing {len(df)} rows, {len(df.columns)} columns")

        # Step 1: Run custom preprocessors
        for preprocessor in self.preprocessors:
            df = preprocessor(df)

        # Step 2: Column rename/selection
        if self.column_mapping:
            df = self._apply_column_mapping(df)

        # Step 3: Null standardization
        df = self._standardize_nulls(df)

        # Step 4: Type coercion
        if self.type_mapping:
            df = self._apply_type_mapping(df)

        log.info(f"Normalized result: {len(df)} rows, {len(df.columns)} columns")
        return df

    def _apply_column_mapping(self, df: pd.DataFrame) -> pd.DataFrame:
        """Rename columns per mapping; optionally drop unmapped ones."""
        # Only rename columns that exist in the DataFrame
        rename_map = {k: v for k, v in self.column_mapping.items() if k in df.columns}
        df = df.rename(columns=rename_map)

        if self.drop_unmapped_columns:
            target_columns = list(self.column_mapping.values())
            existing = [c for c in target_columns if c in df.columns]
            df = df[existing]

        return df

    def _standardize_nulls(self, df: pd.DataFrame) -> pd.DataFrame:
        """Replace common null-like string values with actual NaN."""
        return df.replace(self.null_values, pd.NA)

    def _apply_type_mapping(self, df: pd.DataFrame) -> pd.DataFrame:
        """Coerce column types with graceful error handling."""
        for column, dtype in self.type_mapping.items():
            if column not in df.columns:
                continue
            try:
                if dtype == "datetime":
                    df[column] = pd.to_datetime(df[column], errors="coerce")
                elif dtype == "numeric":
                    df[column] = pd.to_numeric(df[column], errors="coerce")
                else:
                    df[column] = df[column].astype(dtype)
            except Exception as e:
                log.warning(f"Type coercion failed for {column} → {dtype}: {e}")
        return df
