"""
Data Vault Business Key Mapper — null indicator normalization.

Demonstrates:
- Business key sanitization for Data Vault loading
- Ghost record handling (replacing nulls with sentinel value)
- Consistent null-indicator detection across data sources
- Used by DataVaultOperator before hash key generation
"""
from typing import Any, List, Optional

# Standard null-like values that should be replaced with ghost record key
NULL_INDICATORS = {"-", "?", "nan", "null", "NULL", "None", "N/A", "NA", "", " "}

GHOST_RECORD_KEY = "-1"


def business_key_indicator(value: Any, ghost_key: str = GHOST_RECORD_KEY) -> str:
    """
    Normalize a business key value for Data Vault loading.

    Replaces any null-like value with the ghost record key (-1).
    This ensures that hub and link tables never have NULL hash keys,
    which would break referential integrity in the Data Vault model.

    Examples:
        business_key_indicator("ABC123") → "ABC123"
        business_key_indicator(None)     → "-1"
        business_key_indicator("")       → "-1"
        business_key_indicator("nan")    → "-1"
    """
    if value is None:
        return ghost_key
    str_value = str(value).strip()
    if str_value in NULL_INDICATORS:
        return ghost_key
    return str_value
