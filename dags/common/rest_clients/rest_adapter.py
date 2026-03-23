"""
Generic REST API adapter with retry logic and credential masking.

Demonstrates:
- Reusable HTTP client pattern for vendor API integrations
- Automatic retry with configurable backoff
- Sensitive parameter masking in logs
- Structured Result objects for consistent error handling
- Base class for vendor-specific REST clients
"""
import logging
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger(__name__)


@dataclass
class Result:
    """Standardized API response wrapper."""
    status_code: int
    message: str = ""
    data: Any = None


class RestAdapter:
    """
    Generic REST client with built-in retry, logging, and error handling.

    Features:
    - Configurable retry count and backoff
    - SSL verification toggle (for internal APIs behind corporate proxies)
    - Automatic sensitive parameter redaction in logs
    - Session-based connection pooling
    """

    SENSITIVE_KEYS = {"token", "api_key", "password", "secret", "authorization"}

    def __init__(
        self,
        base_url: str = "",
        api_key: str = "",
        ssl_verify: bool = True,
        max_retries: int = 2,
        retry_wait_seconds: int = 60,
        timeout: int = 120,
    ):
        self.base_url = base_url
        self.api_key = api_key
        self.ssl_verify = ssl_verify
        self.timeout = timeout

        # Configure session with retry strategy
        self.session = requests.Session()
        retry_strategy = Retry(
            total=max_retries,
            backoff_factor=retry_wait_seconds,
            status_forcelist=[429, 500, 502, 503, 504],
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)

    def get(
        self,
        endpoint: str,
        headers: Optional[Dict] = None,
        params: Optional[Dict] = None,
    ) -> Result:
        """Execute GET request with logging and error handling."""
        return self._request("GET", endpoint, headers=headers, params=params)

    def post(
        self,
        endpoint: str,
        headers: Optional[Dict] = None,
        params: Optional[Dict] = None,
        data: Optional[Any] = None,
        json_body: Optional[Dict] = None,
    ) -> Result:
        """Execute POST request with logging and error handling."""
        return self._request(
            "POST", endpoint, headers=headers, params=params,
            data=data, json_body=json_body,
        )

    def _request(
        self,
        method: str,
        endpoint: str,
        headers: Optional[Dict] = None,
        params: Optional[Dict] = None,
        data: Optional[Any] = None,
        json_body: Optional[Dict] = None,
    ) -> Result:
        url = f"{self.base_url}/{endpoint}" if self.base_url else endpoint

        # Log request with sensitive params masked
        safe_params = self._mask_sensitive(params or {})
        log.info(f"{method} {url} params={safe_params}")

        try:
            response = self.session.request(
                method=method,
                url=url,
                headers=headers,
                params=params,
                data=data,
                json=json_body,
                verify=self.ssl_verify,
                timeout=self.timeout,
            )

            # Attempt JSON decoding
            try:
                response_data = response.json()
            except ValueError:
                response_data = response.text

            if 200 <= response.status_code < 300:
                return Result(
                    status_code=response.status_code,
                    message="OK",
                    data=response_data,
                )
            else:
                log.warning(f"HTTP {response.status_code}: {response.text[:500]}")
                return Result(
                    status_code=response.status_code,
                    message=response.text[:500],
                    data=response_data,
                )

        except requests.exceptions.RequestException as e:
            log.error(f"Request failed: {e}")
            return Result(status_code=0, message=str(e))

    def _mask_sensitive(self, params: Dict) -> Dict:
        """Redact sensitive parameter values in log output."""
        masked = {}
        for key, value in params.items():
            if key.lower() in self.SENSITIVE_KEYS:
                masked[key] = "***REDACTED***"
            else:
                masked[key] = value
        return masked
