"""
Cloud Function: Shopify webhook → BigQuery.

Shopify sends a POST for every order.create / order.updated / customer event.
This function validates the HMAC signature, parses the payload, and inserts
the raw event into BigQuery for downstream processing.

Deploy:
    gcloud functions deploy shopify-webhook \
        --runtime python311 \
        --trigger-http \
        --allow-unauthenticated \
        --set-secrets SHOPIFY_WEBHOOK_SECRET=shopify-secret:latest \
        --set-env-vars BQ_DATASET=shopify_raw,GCP_PROJECT=my-project
"""

import hashlib
import hmac
import json
import logging
import os
from datetime import datetime

import functions_framework
from flask import Request
from google.cloud import bigquery

logger = logging.getLogger(__name__)

BQ_CLIENT = bigquery.Client()
DATASET = os.environ.get("BQ_DATASET", "shopify_raw")
PROJECT = os.environ.get("GCP_PROJECT")
SECRET = os.environ.get("SHOPIFY_WEBHOOK_SECRET", "")

TOPIC_TO_TABLE = {
    "orders/create": "raw_orders_webhook",
    "orders/updated": "raw_orders_webhook",
    "orders/cancelled": "raw_orders_webhook",
    "customers/create": "raw_customers_webhook",
    "customers/update": "raw_customers_webhook",
}


def verify_hmac(request: Request) -> bool:
    digest = hmac.new(
        SECRET.encode("utf-8"),
        request.get_data(),
        hashlib.sha256,
    ).digest()
    import base64
    computed = base64.b64encode(digest).decode()
    received = request.headers.get("X-Shopify-Hmac-Sha256", "")
    return hmac.compare_digest(computed, received)


@functions_framework.http
def handle_webhook(request: Request):
    if request.method != "POST":
        return "Method not allowed", 405

    if SECRET and not verify_hmac(request):
        logger.warning("Invalid HMAC — rejecting webhook")
        return "Unauthorized", 401

    topic = request.headers.get("X-Shopify-Topic", "")
    shop = request.headers.get("X-Shopify-Shop-Domain", "")
    table_name = TOPIC_TO_TABLE.get(topic)

    if not table_name:
        logger.info("Unhandled topic: %s", topic)
        return "OK", 200

    payload = request.get_json(silent=True) or {}
    row = {
        "topic": topic,
        "shop_domain": shop,
        "payload": json.dumps(payload),
        "received_at": datetime.utcnow().isoformat(),
    }

    table_id = f"{PROJECT}.{DATASET}.{table_name}" if PROJECT else f"{DATASET}.{table_name}"
    errors = BQ_CLIENT.insert_rows_json(table_id, [row])

    if errors:
        logger.error("BigQuery insert error: %s", errors)
        return "Internal Server Error", 500

    logger.info("Webhook %s → %s OK", topic, table_id)
    return "OK", 200
