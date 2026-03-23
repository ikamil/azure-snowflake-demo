"""
Fiscal date macros for Jinja2 template interpolation in DAGs.

Demonstrates:
- Custom Airflow macros registered via plugins
- Fiscal calendar calculations (52/53-week year)
- Template usage: {{ get_fiscal_info(ds) }}
- Zero-padded formatting for fiscal period/week
"""
from datetime import datetime

from common.timetables.fiscal_calendar import get_fiscal_info as _get_fiscal_info


def get_fiscal_info(ds: str) -> dict:
    """
    Airflow macro: convert execution date to fiscal info.
    Usage in templates: {{ get_fiscal_info(ds) }}
    """
    date = datetime.strptime(ds, "%Y-%m-%d")
    return _get_fiscal_info(date)


def to_fiscal(ds: str, fmt: str = "{fy}-P{fp:02d}-W{fw:02d}") -> str:
    """
    Format execution date as fiscal string.
    Usage: {{ to_fiscal(ds) }} → "2024-P03-W10"
    """
    info = get_fiscal_info(ds)
    return fmt.format(
        fy=info["fiscal_year"],
        fp=info["fiscal_period"],
        fw=info["fiscal_week"],
        fq=info["fiscal_quarter"],
    )
