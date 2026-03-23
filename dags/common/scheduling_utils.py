"""
Scheduling utilities for deterministic DAG schedule randomization.

Demonstrates:
- Hash-based schedule offset to distribute DAGs across time windows
- Prevents "thundering herd" when many DAGs share the same interval
- Uses DAG ID as seed for consistent, reproducible offsets
"""
import hashlib


def compute_schedule(dag_id: str, interval: str) -> str:
    """
    Generate a deterministic cron schedule that distributes DAGs
    evenly across the given interval.

    Supported intervals:
    - "Xm" (minutes): 5m, 10m, 15m, 30m — must divide 60
    - "Xh" (hours): 1h, 2h, 4h, 6h, 12h — must divide 24
    - "1d" (daily)

    Uses MD5 hash of dag_id for consistent offset, so the same
    DAG always gets the same schedule across deployments.

    Example:
        compute_schedule("vendor_a_load", "1h") → "23 * * * *"
        compute_schedule("vendor_b_load", "1h") → "47 * * * *"
    """
    hash_int = int(hashlib.md5(dag_id.encode()).hexdigest(), 16)

    if interval.endswith("m"):
        minutes = int(interval[:-1])
        offset = hash_int % minutes
        return f"{offset}-59/{minutes} * * * *"

    elif interval.endswith("h"):
        hours = int(interval[:-1])
        minute_offset = hash_int % 60
        hour_offset = hash_int % hours
        return f"{minute_offset} {hour_offset}-23/{hours} * * *"

    elif interval == "1d":
        minute_offset = hash_int % 60
        hour_offset = hash_int % 24
        return f"{minute_offset} {hour_offset} * * *"

    raise ValueError(f"Unsupported interval: {interval}")
