"""
Incremental loader: Shopify → BigQuery.

Reads the last watermark from a BQ control table, fetches only records
updated since that watermark, and appends them with WRITE_APPEND.
A daily dbt run downstream deduplicates via a MERGE on the staging tables.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Optional

import pandas as pd
from google.cloud import bigquery

from ingestion.shopify_client import ShopifyClient, ShopifyConfig

logger = logging.getLogger(__name__)

WATERMARK_TABLE = "shopify_pipeline.ingestion_watermarks"


class IncrementalLoader:
    def __init__(self, client: ShopifyClient, bq_client: bigquery.Client, dataset: str) -> None:
        self._shopify = client
        self._bq = bq_client
        self._dataset = dataset

    def _get_watermark(self, entity: str) -> Optional[datetime]:
        query = f"""
            SELECT MAX(watermark_ts) as wm
            FROM `{WATERMARK_TABLE}`
            WHERE entity = @entity
        """
        job = self._bq.query(
            query,
            job_config=bigquery.QueryJobConfig(
                query_parameters=[bigquery.ScalarQueryParameter("entity", "STRING", entity)]
            ),
        )
        row = next(iter(job.result()), None)
        if row and row["wm"]:
            return row["wm"].replace(tzinfo=timezone.utc)
        return None

    def _set_watermark(self, entity: str, ts: datetime) -> None:
        rows = [{"entity": entity, "watermark_ts": ts.isoformat(), "updated_at": datetime.utcnow().isoformat()}]
        table = self._bq.get_table(WATERMARK_TABLE)
        errors = self._bq.insert_rows_json(table, rows)
        if errors:
            raise RuntimeError(f"Failed to update watermark: {errors}")

    def _load_to_bq(self, rows: list[dict], table_id: str) -> int:
        if not rows:
            return 0
        df = pd.DataFrame(rows)
        df["_ingested_at"] = datetime.utcnow().isoformat()
        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        )
        job = self._bq.load_table_from_dataframe(df, f"{self._dataset}.{table_id}", job_config=job_config)
        job.result()
        return len(rows)

    def load_orders(self) -> int:
        watermark = self._get_watermark("orders")
        logger.info("Loading orders updated since %s", watermark)
        total = 0
        max_ts: Optional[datetime] = None

        for page in self._shopify.get_orders(updated_at_min=watermark):
            flat = []
            for order in page:
                flat.append({
                    "order_id": order["id"],
                    "email": order.get("email"),
                    "financial_status": order.get("financial_status"),
                    "fulfillment_status": order.get("fulfillment_status"),
                    "currency": order.get("currency"),
                    "total_price": float(order.get("total_price", 0)),
                    "subtotal_price": float(order.get("subtotal_price", 0)),
                    "total_tax": float(order.get("total_tax", 0)),
                    "total_discounts": float(order.get("total_discounts", 0)),
                    "line_items_count": len(order.get("line_items", [])),
                    "customer_id": (order.get("customer") or {}).get("id"),
                    "created_at": order.get("created_at"),
                    "updated_at": order.get("updated_at"),
                    "processed_at": order.get("processed_at"),
                    "cancelled_at": order.get("cancelled_at"),
                    "_raw": json.dumps(order),
                })
                ts = datetime.fromisoformat(order["updated_at"].replace("Z", "+00:00"))
                if max_ts is None or ts > max_ts:
                    max_ts = ts

            loaded = self._load_to_bq(flat, "raw_orders")
            total += loaded
            logger.info("Loaded %d orders (running total: %d)", loaded, total)

        if max_ts:
            self._set_watermark("orders", max_ts)
        logger.info("Orders load complete: %d rows", total)
        return total

    def load_customers(self) -> int:
        watermark = self._get_watermark("customers")
        logger.info("Loading customers updated since %s", watermark)
        total = 0
        max_ts: Optional[datetime] = None

        for page in self._shopify.get_customers(updated_at_min=watermark):
            flat = []
            for c in page:
                flat.append({
                    "customer_id": c["id"],
                    "email": c.get("email"),
                    "first_name": c.get("first_name"),
                    "last_name": c.get("last_name"),
                    "phone": c.get("phone"),
                    "orders_count": c.get("orders_count", 0),
                    "total_spent": float(c.get("total_spent", 0)),
                    "currency": c.get("currency"),
                    "tags": c.get("tags", ""),
                    "accepts_marketing": c.get("accepts_marketing", False),
                    "country": (c.get("default_address") or {}).get("country"),
                    "created_at": c.get("created_at"),
                    "updated_at": c.get("updated_at"),
                })
                ts = datetime.fromisoformat(c["updated_at"].replace("Z", "+00:00"))
                if max_ts is None or ts > max_ts:
                    max_ts = ts

            loaded = self._load_to_bq(flat, "raw_customers")
            total += loaded

        if max_ts:
            self._set_watermark("customers", max_ts)
        logger.info("Customers load complete: %d rows", total)
        return total
