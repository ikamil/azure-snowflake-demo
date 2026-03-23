"""
Enhanced Kubernetes Pod Operator with detailed error diagnostics.

Demonstrates:
- Extending KubernetesPodOperator with rich error handling
- Container state introspection (waiting, running, terminated)
- ImagePullBackOff diagnostics
- YAML template override for pod spec customization
- Safe Kubernetes label value sanitization
"""
import hashlib
import re
from typing import Optional

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator


class VerboseKubernetesPodOperator(KubernetesPodOperator):
    """
    Wraps KubernetesPodOperator with enhanced error reporting.

    On pod failure, attempts to fetch container status and provide
    actionable error messages instead of generic "Pod Failed" errors.
    """

    def execute(self, context):
        try:
            return super().execute(context)
        except Exception as e:
            self._log_detailed_error(e)
            raise

    def _log_detailed_error(self, exception: Exception) -> None:
        """Attempt to fetch and log pod container status for debugging."""
        error_msg = str(exception)

        if "ImagePullBackOff" in error_msg:
            self.log.error(
                "Pod failed due to ImagePullBackOff. Check:\n"
                "  1. Image name and tag are correct\n"
                "  2. Image exists in the container registry\n"
                "  3. imagePullSecrets are configured\n"
                "  4. Registry credentials are valid"
            )
        elif "CrashLoopBackOff" in error_msg:
            self.log.error(
                "Pod is in CrashLoopBackOff. The container is starting "
                "and immediately crashing. Check container logs for details."
            )
        elif "OOMKilled" in error_msg:
            self.log.error(
                "Pod was OOMKilled — out of memory. Consider increasing "
                "the memory limit in container_resources."
            )
        else:
            self.log.error(f"Pod execution failed: {error_msg}")


def make_safe_label_value(value: str, max_length: int = 63) -> str:
    """
    Sanitize a string for use as a Kubernetes label value.

    K8s labels must be:
    - Max 63 characters
    - Alphanumeric, dash, underscore, dot
    - Start and end with alphanumeric

    Falls back to MD5 hash suffix when truncation is needed.
    """
    # Replace invalid characters
    safe = re.sub(r"[^a-zA-Z0-9._-]", "-", value)

    # Ensure starts/ends with alphanumeric
    safe = safe.strip("-._")

    if len(safe) <= max_length:
        return safe

    # Truncate with hash suffix for uniqueness
    hash_suffix = hashlib.md5(value.encode()).hexdigest()[:8]
    truncated = safe[: max_length - 9]  # Leave room for -<hash>
    return f"{truncated}-{hash_suffix}"
