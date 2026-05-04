"""
Shopify REST API client with cursor-based pagination and rate-limit handling.

Shopify imposes a 2 calls/second burst limit on the REST API. This client
uses leaky-bucket detection via the X-Shopify-Shop-Api-Call-Limit header
and backs off before hitting the limit rather than after.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Generator, Optional
from urllib.parse import urlencode

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)


@dataclass
class ShopifyConfig:
    shop_domain: str       # e.g. "myshop.myshopify.com"
    access_token: str
    api_version: str = "2024-04"
    page_size: int = 250
    rate_limit_buffer: float = 0.9  # back off at 90% of bucket capacity


class ShopifyClient:
    def __init__(self, config: ShopifyConfig) -> None:
        self._cfg = config
        self._base = f"https://{config.shop_domain}/admin/api/{config.api_version}"
        self._session = self._build_session()

    def _build_session(self) -> requests.Session:
        session = requests.Session()
        session.headers.update({
            "X-Shopify-Access-Token": self._cfg.access_token,
            "Content-Type": "application/json",
        })
        retry = Retry(total=5, backoff_factor=1, status_forcelist=[429, 500, 502, 503])
        session.mount("https://", HTTPAdapter(max_retries=retry))
        return session

    def _check_rate_limit(self, response: requests.Response) -> None:
        header = response.headers.get("X-Shopify-Shop-Api-Call-Limit", "0/40")
        used, total = (int(x) for x in header.split("/"))
        if used / total >= self._cfg.rate_limit_buffer:
            sleep_time = 0.5
            logger.debug("Rate limit at %d/%d — sleeping %.1fs", used, total, sleep_time)
            time.sleep(sleep_time)

    def _get(self, endpoint: str, params: Optional[dict] = None) -> requests.Response:
        url = f"{self._base}/{endpoint}.json"
        resp = self._session.get(url, params=params, timeout=30)
        resp.raise_for_status()
        self._check_rate_limit(resp)
        return resp

    def get_orders(
        self,
        updated_at_min: Optional[datetime] = None,
        status: str = "any",
    ) -> Generator[list[dict], None, None]:
        """Yield pages of orders using cursor-based pagination."""
        params: dict = {
            "limit": self._cfg.page_size,
            "status": status,
        }
        if updated_at_min:
            params["updated_at_min"] = updated_at_min.isoformat()

        while True:
            resp = self._get("orders", params)
            orders = resp.json().get("orders", [])
            if not orders:
                break
            yield orders

            # Shopify uses Link header for cursor pagination
            link = resp.headers.get("Link", "")
            if 'rel="next"' not in link:
                break
            next_url = [p.split(";")[0].strip().strip("<>") for p in link.split(",") if 'rel="next"' in p][0]
            params = {"page_info": next_url.split("page_info=")[1].split("&")[0]}

    def get_customers(
        self,
        updated_at_min: Optional[datetime] = None,
    ) -> Generator[list[dict], None, None]:
        params: dict = {"limit": self._cfg.page_size}
        if updated_at_min:
            params["updated_at_min"] = updated_at_min.isoformat()

        while True:
            resp = self._get("customers", params)
            customers = resp.json().get("customers", [])
            if not customers:
                break
            yield customers
            link = resp.headers.get("Link", "")
            if 'rel="next"' not in link:
                break
            next_url = [p.split(";")[0].strip().strip("<>") for p in link.split(",") if 'rel="next"' in p][0]
            params = {"page_info": next_url.split("page_info=")[1].split("&")[0]}

    def get_products(self) -> Generator[list[dict], None, None]:
        params: dict = {"limit": self._cfg.page_size}
        while True:
            resp = self._get("products", params)
            products = resp.json().get("products", [])
            if not products:
                break
            yield products
            link = resp.headers.get("Link", "")
            if 'rel="next"' not in link:
                break
            next_url = [p.split(";")[0].strip().strip("<>") for p in link.split(",") if 'rel="next"' in p][0]
            params = {"page_info": next_url.split("page_info=")[1].split("&")[0]}
