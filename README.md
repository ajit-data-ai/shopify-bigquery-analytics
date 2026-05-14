# Shopify → BigQuery Analytics Pipeline

End-to-end e-commerce analytics pipeline ingesting Shopify data into BigQuery via two paths: a daily incremental REST API pull and a real-time webhook receiver (Cloud Function). dbt models on top produce sales, customer LTV, and product performance marts ready for Looker Studio or any BI tool.

## Architecture

```
Shopify REST API                    Shopify Webhooks
(orders, customers, products)       (order.create, order.updated)
        │                                    │
        │  incremental pull                  │  HMAC-validated POST
        │  cursor pagination                 ▼
        │                          Cloud Function (Python)
        │                                    │
        ▼                                    ▼
  Python ingestion job            BigQuery raw_orders_webhook
  (watermark-based)
        │
        ▼
  BigQuery raw tables
  (raw_orders, raw_customers, raw_products)
        │
        ▼
  dbt (daily run)
  ├── staging/    dedup, type cast, timestamp parse
  ├── mart/       sales_daily, customer_ltv, product_performance
        │
        ▼
  Looker Studio / Metabase
```

## Data Models

| Model | Grain | Key metrics |
|---|---|---|
| `mart_sales_daily` | Calendar day | Gross revenue, net revenue, AOV, item count |
| `mart_customer_ltv` | Customer | Lifetime value, segment (champion / loyal / at_risk / new) |

## Quick Start

### 1. Ingestion (daily batch)

```bash
pip install -r requirements.txt

export SHOPIFY_SHOP_DOMAIN="myshop.myshopify.com"
export SHOPIFY_ACCESS_TOKEN="shpat_..."
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/sa.json"
export BQ_DATASET="shopify_raw"

python -m ingestion.run --entities orders,customers,products
```

### 2. Webhook receiver (real-time)

```bash
# Deploy to Cloud Functions
gcloud functions deploy shopify-webhook \
    --runtime python311 \
    --trigger-http \
    --allow-unauthenticated \
    --set-secrets SHOPIFY_WEBHOOK_SECRET=shopify-secret:latest \
    --set-env-vars BQ_DATASET=shopify_raw,GCP_PROJECT=my-project

# Register the webhook in Shopify
curl -X POST "https://$SHOPIFY_SHOP_DOMAIN/admin/api/2024-04/webhooks.json" \
    -H "X-Shopify-Access-Token: $SHOPIFY_ACCESS_TOKEN" \
    -H "Content-Type: application/json" \
    -d '{"webhook": {"topic": "orders/create", "address": "https://REGION-PROJECT.cloudfunctions.net/shopify-webhook", "format": "json"}}'
```

### 3. dbt models

```bash
cd dbt
pip install dbt-bigquery
dbt deps && dbt seed && dbt run && dbt test
```

## Incremental Strategy

The loader reads a watermark from `shopify_pipeline.ingestion_watermarks` (a BQ control table), fetches only records with `updated_at > watermark`, and appends them. The dbt staging models deduplicate using `ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC)`, so reprocessing is safe.

## Shopify API Rate Limits

The client monitors the `X-Shopify-Shop-Api-Call-Limit` header and backs off at 90% bucket capacity before hitting the limit. For large stores (100k+ orders), run the initial historical load with `--page-size 250` and expect ~2–4 hours at ~1,500 req/min.
