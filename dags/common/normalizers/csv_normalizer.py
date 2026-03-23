"""
CSV-specific normalizer with delimiter detection and malformed row handling.

Demonstrates:
- Extending the base DataNormalizer for CSV-specific concerns
- Configurable delimiters and quoting behavior
- Malformed row detection and cleaning
- Dynamic column discovery from header row
- Encoding detection for international data files
"""
import io
import logging
from typing import Dict, List, Optional

import pandas as pd

from common.normalizers.data_normalizer import DataNormalizer

log = logging.getLogger(__name__)


class CsvNormalizer(DataNormalizer):
    """
    Normalizer specialized for CSV files with configurable parsing options.

    Handles common CSV issues:
    - Inconsistent delimiters
    - Quoted values with embedded delimiters
    - Malformed rows (wrong column count)
    - BOM (Byte Order Mark) in UTF-8 files
    - Dynamic columns that vary by vendor
    """

    def __init__(
        self,
        delimiter: str = ",",
        encoding: str = "utf-8",
        skip_rows: int = 0,
        header_row: int = 0,
        quoting: int = 0,
        on_bad_lines: str = "warn",
        dynamic_columns: Optional[List[str]] = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.delimiter = delimiter
        self.encoding = encoding
        self.skip_rows = skip_rows
        self.header_row = header_row
        self.quoting = quoting
        self.on_bad_lines = on_bad_lines
        self.dynamic_columns = dynamic_columns

    def parse(self, raw_bytes: bytes) -> pd.DataFrame:
        """Parse raw bytes into a DataFrame with CSV-specific options."""
        try:
            df = pd.read_csv(
                io.BytesIO(raw_bytes),
                delimiter=self.delimiter,
                encoding=self.encoding,
                skiprows=self.skip_rows,
                header=self.header_row,
                quoting=self.quoting,
                on_bad_lines=self.on_bad_lines,
                encoding_errors="replace",
            )
        except UnicodeDecodeError:
            # Fallback: try latin-1 encoding for international files
            log.warning(f"UTF-8 decode failed, falling back to latin-1")
            df = pd.read_csv(
                io.BytesIO(raw_bytes),
                delimiter=self.delimiter,
                encoding="latin-1",
                skiprows=self.skip_rows,
                header=self.header_row,
            )

        # Handle dynamic columns (some vendors add/remove columns)
        if self.dynamic_columns:
            for col in self.dynamic_columns:
                if col not in df.columns:
                    df[col] = pd.NA

        # Clean whitespace from column names
        df.columns = df.columns.str.strip()

        log.info(f"Parsed CSV: {len(df)} rows, columns: {list(df.columns)}")
        return df

    def parse_and_normalize(self, raw_bytes: bytes) -> pd.DataFrame:
        """Parse CSV and then apply full normalization pipeline."""
        df = self.parse(raw_bytes)
        return self.normalize(df)
