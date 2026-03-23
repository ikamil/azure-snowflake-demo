"""
Custom Fiscal Calendar Timetable for Airflow scheduling.

Demonstrates:
- Custom Airflow timetable implementation (Airflow 2.x)
- 52/53-week fiscal year calendar (4-4-5 pattern)
- Fiscal period-based scheduling (monthly-equivalent)
- Day-of-fiscal-period scheduling with configurable offsets
- Integration with Airflow's scheduler for proper catchup/backfill

The fiscal year starts the day following the last Saturday
of the previous civil year. Each fiscal period spans 28 days
(4 weeks), with an optional 53rd week in some years.
"""
from datetime import datetime, timedelta
from typing import Optional

from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable
from pendulum import DateTime, instance as pendulum_instance


def get_fiscal_year_start(civil_year: int) -> datetime:
    """
    Calculate the start date of the fiscal year for a given civil year.
    Fiscal year starts the day after the last Saturday of the previous civil year.
    """
    # Find last day of December in previous year
    dec_31 = datetime(civil_year - 1, 12, 31)
    # Find last Saturday of December
    days_since_saturday = (dec_31.weekday() - 5) % 7
    last_saturday = dec_31 - timedelta(days=days_since_saturday)
    # Fiscal year starts the next day (Sunday)
    return last_saturday + timedelta(days=1)


def get_fiscal_info(date: datetime) -> dict:
    """
    Convert a calendar date to fiscal year, period, week, and quarter.

    Returns:
        {
            "fiscal_year": 2024,
            "fiscal_period": 3,    # 1-13
            "fiscal_week": 10,     # 1-52/53
            "fiscal_quarter": 1,   # 1-4
        }
    """
    # Find which fiscal year this date belongs to
    fy_start = get_fiscal_year_start(date.year)
    if date < fy_start:
        fy_start = get_fiscal_year_start(date.year - 1)

    days_into_fy = (date - fy_start).days
    fiscal_week = days_into_fy // 7 + 1
    fiscal_period = days_into_fy // 28 + 1  # 28 days per period
    fiscal_quarter = (fiscal_period - 1) // 3 + 1
    fiscal_year = fy_start.year + 1  # FY is labeled by its end year

    return {
        "fiscal_year": fiscal_year,
        "fiscal_period": min(fiscal_period, 13),
        "fiscal_week": min(fiscal_week, 53),
        "fiscal_quarter": min(fiscal_quarter, 4),
    }


class EveryFiscalPeriod(Timetable):
    """
    Timetable that triggers once per fiscal period (approximately monthly).
    Each period spans 28 days aligned to the fiscal calendar.
    """

    def __init__(self, hour: int = 0, minute: int = 0):
        self.hour = hour
        self.minute = minute

    @classmethod
    def at(cls, hour: int = 0, minute: int = 0) -> "EveryFiscalPeriod":
        """Factory: EveryFiscalPeriod.at(hour=15, minute=30)"""
        return cls(hour=hour, minute=minute)

    def infer_manual_data_interval(self, run_after: DateTime) -> DataInterval:
        """Determine the data interval for a manually triggered run."""
        dt = run_after.naive()
        info = get_fiscal_info(dt)
        fy_start = get_fiscal_year_start(dt.year)
        period_start = fy_start + timedelta(days=(info["fiscal_period"] - 1) * 28)
        period_end = period_start + timedelta(days=28)
        return DataInterval(
            start=pendulum_instance(period_start),
            end=pendulum_instance(period_end),
        )

    def next_dagrun_info(
        self, *, last_automated_data_interval: Optional[DataInterval], restriction: TimeRestriction
    ) -> Optional[DagRunInfo]:
        """Calculate the next DAG run based on fiscal period boundaries."""
        if last_automated_data_interval is None:
            # First run
            if restriction.earliest is None:
                return None
            start = restriction.earliest
        else:
            start = last_automated_data_interval.end

        # Next period starts 28 days after current period
        run_after = start.replace(hour=self.hour, minute=self.minute, second=0)
        next_end = start + timedelta(days=28)

        if restriction.latest is not None and run_after > restriction.latest:
            return None

        return DagRunInfo(
            run_after=run_after,
            data_interval=DataInterval(start=start, end=next_end),
        )


class ShiftedFiscalPeriod(Timetable):
    """
    Timetable that triggers on a specific day within each fiscal period.
    Uses a day_shift from the period start (0 = first day, 1 = second, etc.).

    Example: ShiftedFiscalPeriod.at(hour=6, day_shift=2)
    triggers on the 3rd day of each fiscal period at 06:00.
    """

    def __init__(self, hour: int = 0, minute: int = 0, day_shift: int = 0):
        self.hour = hour
        self.minute = minute
        self.day_shift = day_shift

    @classmethod
    def at(cls, hour: int = 0, minute: int = 0, day_shift: int = 0):
        return cls(hour=hour, minute=minute, day_shift=day_shift)

    def infer_manual_data_interval(self, run_after: DateTime) -> DataInterval:
        dt = run_after.naive()
        info = get_fiscal_info(dt)
        fy_start = get_fiscal_year_start(dt.year)
        period_start = fy_start + timedelta(days=(info["fiscal_period"] - 1) * 28)
        period_end = period_start + timedelta(days=28)
        return DataInterval(
            start=pendulum_instance(period_start),
            end=pendulum_instance(period_end),
        )

    def next_dagrun_info(self, *, last_automated_data_interval, restriction):
        if last_automated_data_interval is None:
            if restriction.earliest is None:
                return None
            start = restriction.earliest
        else:
            start = last_automated_data_interval.end

        trigger_date = start + timedelta(days=self.day_shift)
        run_after = trigger_date.replace(hour=self.hour, minute=self.minute, second=0)
        next_end = start + timedelta(days=28)

        if restriction.latest is not None and run_after > restriction.latest:
            return None

        return DagRunInfo(
            run_after=run_after,
            data_interval=DataInterval(start=start, end=next_end),
        )
