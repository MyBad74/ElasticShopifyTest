
# main.py
import base64, hashlib, hmac, json, os, time, threading
from datetime import datetime, timezone
from typing import Dict, Any, Iterable

import requests
from fastapi import FastAPI, Request, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from elasticsearch import Elasticsearch, helpers
from apscheduler.schedulers.background import BackgroundScheduler

# ---- Env
SHOP = os.getenv("SHOPIFY_SHOP_DOMAIN")
ADMIN_TOKEN = os.getenv("SHOPIFY_ADMIN_TOKEN")
APP_SECRET = os.getenv("SHOPIFY_APP_SECRET")
PUBLIC_BASE_URL = os.getenv("PUBLIC_BASE_URL")

ELASTIC_URL = os.getenv("ELASTIC_URL")
ELASTIC_CLOUD_ID = os.getenv("ELASTIC_CLOUD_ID")
ELASTIC_API_KEY = os.getenv("ELASTIC_API_KEY")
ELASTIC_USERNAME = os.getenv("ELASTIC_USERNAME")
ELASTIC_PASSWORD = os.getenv("ELASTIC_PASSWORD")

IDX_PRODUCTS = os.getenv("ES_INDEX_PRODUCTS", "shop_products")
IDX_ORDERS = os.getenv("ES_INDEX_ORDERS", "shop_orders")
IDX_CUSTOMERS = os.getenv("ES_INDEX_CUSTOMERS", "shop_customers")
IDX_WEBVITALS = os.getenv("ES_INDEX_WEBVITALS", "shop_webvitals")

PSI_API_KEY = os.getenv("PSI_API_KEY")
PSI_STRATEGY = os.getenv("PSI_STRATEGY", "mobile")
PSI_URL = os.getenv("PSI_URL")

API_VERSION = "2026-01"  # pin to current; adjust later if needed

# ---- Elasticsearch client
if ELASTIC_CLOUD_ID and ELASTIC_API_KEY:
    es = Elasticsearch(cloud_id=ELASTIC_CLOUD_ID, api_key=ELASTIC_API_KEY)
elif ELASTIC_URL and ELASTIC_API_KEY:
    es = Elasticsearch(ELASTIC_URL, api_key=ELASTIC_API_KEY, verify_certs=True)
elif ELASTIC_URL and ELASTIC_USERNAME:
    es = Elasticsearch(ELASTIC_URL, basic_auth=(ELASTIC_USERNAME, ELASTIC_PASSWORD), verify_certs=True)
else:
    raise RuntimeError("Configure Elasticsearch connection env vars")

# ---- FastAPI
app = FastAPI(title="Shopify→Elasticsearch Bridge")

# ---- Utilities
def verify_hmac(raw_body: bytes, hmac_header: str) -> bool:
    digest = hmac.new(APP_SECRET.encode("utf-8"), raw_body, hashlib.sha256).digest()
    computed = base64.b64encode(digest).decode()
    # timing-safe compare
    return hmac.compare_digest(computed, hmac_header or "")

def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def index_one(index: str, _id: str, doc: Dict[str, Any]):
    # Add a consistent @timestamp for time-based charts
    if "@timestamp" not in doc:
        doc["@timestamp"] = now_iso()
    es.index(index=index, id=_id, document=doc)

# ---- Webhook handler (single endpoint, route by topic)
@app.post("/webhooks")
async def webhooks(
    request: Request,
    x_shopify_hmac_sha256: str = Header(None, alias="X-Shopify-Hmac-Sha256"),
    x_shopify_topic: str = Header(None, alias="X-Shopify-Topic"),
    x_shopify_shop_domain: str = Header(None, alias="X-Shopify-Shop-Domain"),
):
    raw = await request.body()
    if not verify_hmac(raw, x_shopify_hmac_sha256):
        raise HTTPException(status_code=401, detail="Invalid HMAC")

    payload = json.loads(raw.decode("utf-8"))
    topic = (x_shopify_topic or "").lower()

    # minimal routing
    if topic.startswith("orders/"):
        _id = str(payload.get("id") or payload.get("admin_graphql_api_id"))
        index_one(IDX_ORDERS, _id, payload)
    elif topic.startswith("products/"):
        _id = str(payload.get("id") or payload.get("admin_graphql_api_id"))
        index_one(IDX_PRODUCTS, _id, payload)
    elif topic.startswith("customers/"):
        _id = str(payload.get("id") or payload.get("admin_graphql_api_id"))
        index_one(IDX_CUSTOMERS, _id, payload)
    else:
        # still acknowledge quickly
        return JSONResponse({"ok": True, "ignored": topic})

    # Respond within 5 seconds; heavy work should be offloaded/queued
    return JSONResponse({"ok": True})

# ---- Backfill (GraphQL Bulk Operations)
def graphql(query: str, variables: Dict[str, Any] = None) -> Dict[str, Any]:
    url = f"https://{SHOP}/admin/api/{API_VERSION}/graphql.json"
    headers = {
        "X-Shopify-Access-Token": ADMIN_TOKEN,
        "Content-Type": "application/json",
    }
    r = requests.post(url, headers=headers, json={"query": query, "variables": variables or {}})
    r.raise_for_status()
    return r.json()

def run_bulk_query(gql: str) -> str:
    mutation = """
    mutation runBulk($query: String!) {
      bulkOperationRunQuery(query: $query) {
        bulkOperation { id status }
        userErrors { field message }
      }
    }"""
    res = graphql(mutation, {"query": gql})
    err = res.get("data", {}).get("bulkOperationRunQuery", {}).get("userErrors")
    if err:
        raise RuntimeError(err)
    return "ok"

def poll_bulk_result_url(timeout_sec=1800) -> str:
    # In 2026-01+ we can list recent ops; for simplicity poll current
    # (alternatively use bulkOperations query)
    q = """{ currentBulkOperation { id status errorCode url objectCount } }"""
    start = time.time()
    while time.time() - start < timeout_sec:
        data = graphql(q).get("data", {}).get("currentBulkOperation") or {}
        if data.get("status") in ("COMPLETED", "FAILED", "CANCELED"):
            if data.get("status") != "COMPLETED":
                raise RuntimeError(f"Bulk failed: {data}")
            return data.get("url")
        time.sleep(3)
    raise TimeoutError("Bulk operation timed out")

def stream_jsonl(url: str) -> Iterable[Dict[str, Any]]:
    with requests.get(url, stream=True) as r:
        r.raise_for_status()
        for line in r.iter_lines():
            if not line:
                continue
            yield json.loads(line)

def bulk_index(index: str, docs: Iterable[Dict[str, Any]]):
    actions = (
        {
            "_index": index,
            "_id": str(d.get("id") or d.get("admin_graphql_api_id")),
            "_source": {**d, "@timestamp": now_iso()},
        }
        for d in docs
    )
    helpers.bulk(es, actions, chunk_size=500, request_timeout=120)

def backfill_all():
    # PRODUCTS (include variants)
    gql_products = """
    {
      products(first: 250) {
        edges {
          node {
            id title handle createdAt updatedAt
            variants(first: 100) { edges { node { id sku title price } } }
          }
        }
      }
    }"""
    run_bulk_query(gql_products)
    url = poll_bulk_result_url()
    bulk_index(IDX_PRODUCTS, (e["data"] for e in stream_jsonl(url)))

    # CUSTOMERS
    gql_customers = """
    {
      customers(first: 250) {
        edges {
          node { id email firstName lastName createdAt updatedAt }
        }
      }
    }"""
    run_bulk_query(gql_customers)
    url = poll_bulk_result_url()
    bulk_index(IDX_CUSTOMERS, (e["data"] for e in stream_jsonl(url)))

    # ORDERS
    gql_orders = """
    {
      orders(first: 250, query: "created_at:>1970-01-01") {
        edges {
          node {
            id name createdAt updatedAt processedAt currencyCode
            totalPriceSet { shopMoney { amount currencyCode } }
            customer { id email }
            lineItems(first: 100) { edges { node { sku quantity name } } }
          }
        }
      }
    }"""
    run_bulk_query(gql_orders)
    url = poll_bulk_result_url()
    bulk_index(IDX_ORDERS, (e["data"] for e in stream_jsonl(url)))

# ---- PageSpeed Insights (Core Web Vitals) job
def fetch_pagespeed(url: str, strategy: str = "mobile") -> Dict[str, Any]:
    # PSI v5 endpoint
    ep = "https://pagespeedonline.googleapis.com/pagespeedonline/v5/runPagespeed"
    params = {"url": url, "strategy": strategy, "category": "performance", "key": PSI_API_KEY}
    r = requests.get(ep, params=params, timeout=120)
    r.raise_for_status()
    return r.json()

def collect_web_vitals():
    if not (PSI_API_KEY and PSI_URL):
        return
    data = fetch_pagespeed(PSI_URL, PSI_STRATEGY)
    # Extract key bits (lab + field data varies by PSI and CrUX availability)
    doc = {
        "@timestamp": now_iso(),
        "url": PSI_URL,
        "strategy": PSI_STRATEGY,
        "performance_score": data.get("lighthouseResult", {})
            .get("categories", {}).get("performance", {}).get("score"),
        "loadingExperience": data.get("loadingExperience", {}),
        "lighthouse": {
            "audits": {
                k: v.get("numericValue")
                for k, v in data.get("lighthouseResult", {}).get("audits", {}).items()
                if isinstance(v, dict) and "numericValue" in v
            }
        },
        "raw": data,  # keep raw for completeness
    }
    es.index(index=IDX_WEBVITALS, document=doc)

# ---- Startup: optional backfill + schedule PSI job
@app.on_event("startup")
def on_startup():
    # Create indices if missing (simple, dynamic mapping)
    for name in (IDX_PRODUCTS, IDX_CUSTOMERS, IDX_ORDERS, IDX_WEBVITALS):
        if not es.indices.exists(index=name):
            es.indices.create(index=name)

    # Run backfill in a thread so the app starts quickly
    threading.Thread(target=backfill_all, daemon=True).start()

    # Schedule daily PSI pulls (03:00 UTC)
    sched = BackgroundScheduler(timezone="UTC")
    sched.add_job(collect_web_vitals, "cron", hour=3, minute=0)
    sched.start()
