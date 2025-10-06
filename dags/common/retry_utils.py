"""
Retry utilities for API calls and external services
"""
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    before_sleep_log
)
import requests
import logging

logger = logging.getLogger(__name__)


# Retry decorator for API calls
api_retry = retry(
    # Retry up to 3 times
    stop=stop_after_attempt(3),

    # Wait 2^x * 1 seconds between retries (2s, 4s, 8s)
    wait=wait_exponential(multiplier=1, min=2, max=10),

    # Only retry on network/timeout errors
    retry=retry_if_exception_type((
        requests.exceptions.RequestException,
        requests.exceptions.Timeout,
        requests.exceptions.ConnectionError
    )),

    # Log before each retry
    before_sleep=before_sleep_log(logger, logging.WARNING)
)


# Example usage:
# @api_retry
# def fetch_jobs_page(page: int):
#     response = requests.get(...)
#     response.raise_for_status()
#     return response.json()
