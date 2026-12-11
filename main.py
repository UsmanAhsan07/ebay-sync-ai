"""FastAPI entrypoint for the eBaySync AI Amazon-to-eBay Dropshipping SaaS."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import random
from typing import Any, Optional

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, RedirectResponse
from pydantic import BaseModel, Field
from supabase import Client, create_client

from amazon_service import (
    EbayPreviewResponse,
    build_ebay_preview,
    calculate_ebay_pricing,
    extract_asin,
    fetch_amazon_product,
)
from ebay_service import (
    EbayApiError,
    build_ebay_authorize_url,
    exchange_ebay_code,
    publish_product_to_ebay,
    sync_ebay_listing_price_and_stock,
)

load_dotenv()

logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).resolve().parent
PRODUCTS_TABLE = "products"
PRICE_LOGS_TABLE = "price_logs"
ORDERS_TABLE = "ebay_orders"
REPRICER_INTERVAL_MINUTES = 15

SAMPLE_BUYERS = (
    ("Sarah Jenkins", "742 Evergreen Terrace, Apt 4B, Austin, TX 78701"),
    ("Marcus Vance", "1180 Peachtree St NE, Suite 300, Atlanta, GA 30309"),
    ("Elena Rostova", "455 Market St, Floor 5, San Francisco, CA 94105"),
    ("David Kim", "2310 NW 14th Ave, Portland, OR 97209"),
)

scheduler = AsyncIOScheduler()
repricer_lock = asyncio.Lock()


class ImportRequest(BaseModel):
    amazon_input: str = Field(..., description="Amazon product URL or 10-character ASIN")
    profit_margin_percent: float = Field(default=20.0, ge=0.0, le=500.0)
    override_title: Optional[str] = None
    override_price: Optional[float] = None
    override_image_url: Optional[str] = None
    override_in_stock: Optional[bool] = None

class RecheckRequest(BaseModel):
    profit_margin_percent: Optional[float] = Field(default=None, ge=0.0, le=500.0)


def _get_supabase() -> Client:
    url = os.getenv("SUPABASE_URL", "").strip()
    key = os.getenv("SUPABASE_KEY", "").strip()
    if not url or not key:
        raise HTTPException(
            status_code=503,
            detail="SUPABASE_URL and SUPABASE_KEY must be configured in .env.",
        )
    return create_client(url, key)


def _run_supabase(fn: Any) -> Any:
    try:
        return fn()
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Supabase error: {exc}") from exc


def _build_price_note(
    old_amz: float,
    new_amz: float,
    old_ebay: float,
    new_ebay: float,
    old_stock: bool,
    new_stock: bool,
    is_mock: bool,
) -> str:
    price_changed = round(old_amz, 2) != round(new_amz, 2) or round(old_ebay, 2) != round(new_ebay, 2)
    stock_changed = old_stock != new_stock

    if price_changed and stock_changed:
        note = "Price & stock updated"
    elif price_changed:
        note = "Price updated"
    elif stock_changed:
        note = "Stock status changed"
    else:
        note = "No change"

    return f"{note} (fallback)" if is_mock else note


async def _sync_product_row(
    supabase: Client,
    row: dict[str, Any],
    margin_override: Optional[float] = None,
    log_audit: bool = False,
) -> tuple[dict[str, Any], bool]:
    """Re-fetch Amazon details, recalculate pricing, update `products`, and optionally insert a `price_logs` row."""
    asin = row["asin"]
    margin = (
        margin_override
        if margin_override is not None
        else float(row.get("profit_margin_percent", 20.0))
    )

    old_amz = float(row.get("amazon_price") or 0.0)
    old_ebay = float(row.get("ebay_price") or 0.0)
    old_stock = bool(row.get("in_stock"))

    product = await fetch_amazon_product(asin)
    if product.is_mock and not row.get("is_mock", True):
        return row, False
    pricing = calculate_ebay_pricing(product.price, margin)

    updates = {
        "amazon_price": pricing.amazon_price,
        "ebay_price": pricing.ebay_price,
        "profit_margin_percent": pricing.profit_margin_percent,
        "estimated_profit": pricing.estimated_profit,
        "in_stock": product.in_stock,
        "is_mock": product.is_mock,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }

    updated = await asyncio.to_thread(
        lambda: _run_supabase(
            lambda: supabase.table(PRODUCTS_TABLE)
            .update(updates)
            .eq("asin", asin)
            .execute()
        )
    )
    saved = updated.data[0] if updated.data else {**row, **updates}

    changed = (
        round(old_amz, 2) != round(pricing.amazon_price, 2)
        or round(old_ebay, 2) != round(pricing.ebay_price, 2)
        or old_stock != product.in_stock
    )

    if changed and saved.get("is_published") and saved.get("ebay_offer_id"):
        try:
            await sync_ebay_listing_price_and_stock(saved, supabase=supabase)
        except Exception as exc:
            logger.warning("eBay offer sync failed for %s: %s", asin, exc)

    if log_audit:
        log_record = {
            "asin": asin,
            "old_amazon_price": round(old_amz, 2),
            "new_amazon_price": pricing.amazon_price,
            "old_ebay_price": round(old_ebay, 2),
            "new_ebay_price": pricing.ebay_price,
            "in_stock": product.in_stock,
            "note": _build_price_note(
                old_amz,
                pricing.amazon_price,
                old_ebay,
                pricing.ebay_price,
                old_stock,
                product.in_stock,
                product.is_mock,
            ),
        }
        await asyncio.to_thread(
            lambda: _run_supabase(
                lambda: supabase.table(PRICE_LOGS_TABLE).insert(log_record).execute()
            )
        )

    return saved, changed


async def run_repricer_cycle() -> dict[str, Any]:
    """Re-check all products in Supabase, update prices/stock, and log to `price_logs`."""
    async with repricer_lock:
        supabase = _get_supabase()
        response = await asyncio.to_thread(
            lambda: _run_supabase(
                lambda: supabase.table(PRODUCTS_TABLE).select("*").execute()
            )
        )
        rows = response.data or []
        checked = 0
        updated_count = 0
        errors = 0

        for row in rows:
            try:
                _, changed = await _sync_product_row(supabase, row, log_audit=True)
                checked += 1
                if changed:
                    updated_count += 1
            except Exception as exc:
                errors += 1
                logger.warning("Repricer failed for ASIN %s: %s", row.get("asin"), exc)

        return {
            "checked": checked,
            "updated": updated_count,
            "errors": errors,
            "ran_at": datetime.now(timezone.utc).isoformat(),
            "interval_minutes": REPRICER_INTERVAL_MINUTES,
            "scheduler_running": scheduler.running,
        }


async def _scheduled_repricer_job() -> None:
    try:
        result = await run_repricer_cycle()
        logger.info("Scheduled repricer cycle completed: %s", result)
    except Exception as exc:
        logger.exception("Scheduled repricer cycle failed: %s", exc)


@asynccontextmanager
async def lifespan(_: FastAPI):
    scheduler.add_job(
        _scheduled_repricer_job,
        "interval",
        minutes=REPRICER_INTERVAL_MINUTES,
        id="auto_repricer",
        replace_existing=True,
    )
    scheduler.start()
    logger.info("24/7 Auto-Repricer scheduler started (%sm interval).", REPRICER_INTERVAL_MINUTES)
    try:
        yield
    finally:
        if scheduler.running:
            scheduler.shutdown(wait=False)


app = FastAPI(title="eBaySync AI", version="0.3.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/", include_in_schema=False)
async def serve_dashboard() -> FileResponse:
    return FileResponse(BASE_DIR / "index.html")


@app.get("/health")
async def health() -> dict[str, Any]:
    return {"status": "ok", "scheduler_running": scheduler.running}


@app.post("/products/preview", response_model=EbayPreviewResponse)
async def preview_product(payload: ImportRequest) -> EbayPreviewResponse:
    try:
        return await build_ebay_preview(payload.amazon_input, payload.profit_margin_percent)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.get("/products")
async def list_products() -> dict[str, list[dict[str, Any]]]:
    supabase = _get_supabase()
    response = await asyncio.to_thread(
        lambda: _run_supabase(
            lambda: supabase.table(PRODUCTS_TABLE)
            .select("*")
            .order("updated_at", desc=True)
            .execute()
        )
    )
    return {"products": response.data or []}

@app.post("/products/import")
async def import_product(payload: ImportRequest) -> dict[str, Any]:
    try:
        normalized_asin = extract_asin(payload.amazon_input)
        preview = await build_ebay_preview(normalized_asin, payload.profit_margin_percent)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    has_live_override = bool(payload.override_title and payload.override_price and payload.override_price > 0)
    amazon_title = payload.override_title.strip() if payload.override_title else preview.product.title
    amazon_price = round(float(payload.override_price), 2) if (payload.override_price and payload.override_price > 0) else preview.pricing.amazon_price
    image_url = payload.override_image_url.strip() if payload.override_image_url else preview.product.image_url
    in_stock = payload.override_in_stock if payload.override_in_stock is not None else preview.product.in_stock

    pricing = calculate_ebay_pricing(amazon_price, payload.profit_margin_percent)
    seo_title = amazon_title[:80].rsplit(" ", 1)[0] if len(amazon_title) > 80 else amazon_title
    live_html_desc = (
        f"<div><h2>{seo_title}</h2>"
        "<p>Brand new item sourced for fast, reliable delivery.</p>"
        f"<ul><li>Condition: New</li><li>Reference ID: {normalized_asin}</li>"
        "<li>Fast shipping and secure packaging</li></ul></div>"
    )

    supabase = _get_supabase()
    record = {
        "asin": normalized_asin,
        "amazon_title": amazon_title,
        "ebay_title": seo_title if has_live_override else preview.listing.seo_title,
        "html_description": live_html_desc if has_live_override else preview.listing.html_description,
        "image_url": image_url,
        "amazon_price": pricing.amazon_price,
        "ebay_price": pricing.ebay_price,
        "profit_margin_percent": pricing.profit_margin_percent,
        "estimated_profit": pricing.estimated_profit,
        "in_stock": in_stock,
        "is_mock": False if has_live_override else preview.product.is_mock,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }

    response = await asyncio.to_thread(
        lambda: _run_supabase(
            lambda: supabase.table(PRODUCTS_TABLE)
            .upsert(record, on_conflict="asin")
            .execute()
        )
    )
    saved = response.data[0] if response.data else record
    return {"product": saved}


@app.post("/products/{asin}/recheck")
async def recheck_product(asin: str, payload: Optional[RecheckRequest] = None) -> dict[str, Any]:
    try:
        normalized_asin = extract_asin(asin)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    supabase = _get_supabase()
    existing = await asyncio.to_thread(
        lambda: _run_supabase(
            lambda: supabase.table(PRODUCTS_TABLE)
            .select("*")
            .eq("asin", normalized_asin)
            .limit(1)
            .execute()
        )
    )
    if not existing.data:
        raise HTTPException(status_code=404, detail=f"Product {normalized_asin} not found.")

    margin = payload.profit_margin_percent if payload else None
    saved, _ = await _sync_product_row(supabase, existing.data[0], margin_override=margin)
    return {"product": saved}


@app.delete("/products/{asin}")
async def delete_product(asin: str) -> dict[str, Any]:
    try:
        normalized_asin = extract_asin(asin)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    supabase = _get_supabase()
    await asyncio.to_thread(
        lambda: _run_supabase(
            lambda: supabase.table(PRODUCTS_TABLE)
            .delete()
            .eq("asin", normalized_asin)
            .execute()
        )
    )
    return {"deleted": True, "asin": normalized_asin}


@app.post("/repricer/run-now")
async def trigger_repricer_now() -> dict[str, Any]:
    return await run_repricer_cycle()


@app.get("/repricer/logs")
async def get_repricer_logs() -> dict[str, Any]:
    supabase = _get_supabase()
    response = await asyncio.to_thread(
        lambda: _run_supabase(
            lambda: supabase.table(PRICE_LOGS_TABLE)
            .select("*")
            .order("checked_at", desc=True)
            .limit(20)
            .execute()
        )
    )
    return {
        "logs": response.data or [],
        "scheduler_running": scheduler.running,
        "interval_minutes": REPRICER_INTERVAL_MINUTES,
    }


@app.post("/products/{asin}/publish")
async def publish_product(asin: str) -> dict[str, Any]:
    try:
        normalized_asin = extract_asin(asin)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    supabase = _get_supabase()
    existing = await asyncio.to_thread(
        lambda: _run_supabase(
            lambda: supabase.table(PRODUCTS_TABLE)
            .select("*")
            .eq("asin", normalized_asin)
            .limit(1)
            .execute()
        )
    )
    if not existing.data:
        raise HTTPException(status_code=404, detail=f"Product {normalized_asin} not found.")

    row = existing.data[0]
    try:
        ebay_result = await publish_product_to_ebay(row, supabase=supabase)
    except EbayApiError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc

    base_updates = {
        "is_published": True,
        "ebay_item_id": ebay_result["listing_id"],
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    updates_with_offer = {**base_updates, "ebay_offer_id": ebay_result["offer_id"]}

    try:
        updated = await asyncio.to_thread(
            lambda: supabase.table(PRODUCTS_TABLE)
            .update(updates_with_offer)
            .eq("asin", normalized_asin)
            .execute()
        )
    except Exception as exc:
        if "ebay_offer_id" in str(exc):
            updated = await asyncio.to_thread(
                lambda: _run_supabase(
                    lambda: supabase.table(PRODUCTS_TABLE)
                    .update(base_updates)
                    .eq("asin", normalized_asin)
                    .execute()
                )
            )
        else:
            raise HTTPException(status_code=502, detail=f"Supabase error: {exc}") from exc

    saved = updated.data[0] if updated.data else {**row, **base_updates}
    saved.setdefault("ebay_offer_id", ebay_result["offer_id"])
    saved["ebay_listing_url"] = ebay_result["listing_url"]
    return {
        "product": saved,
        "mode": ebay_result["mode"],
        "listing_id": ebay_result["listing_id"],
        "offer_id": ebay_result["offer_id"],
        "listing_url": ebay_result["listing_url"],
    }


@app.get("/orders")
async def list_orders() -> dict[str, list[dict[str, Any]]]:
    supabase = _get_supabase()
    response = await asyncio.to_thread(
        lambda: _run_supabase(
            lambda: supabase.table(ORDERS_TABLE)
            .select("*")
            .order("created_at", desc=True)
            .execute()
        )
    )
    return {"orders": response.data or []}


@app.post("/orders/simulate")
async def simulate_order() -> dict[str, Any]:
    supabase = _get_supabase()
    products_res = await asyncio.to_thread(
        lambda: _run_supabase(
            lambda: supabase.table(PRODUCTS_TABLE).select("*").execute()
        )
    )
    products = products_res.data or []
    if not products:
        raise HTTPException(
            status_code=400,
            detail="Import at least one product before simulating an eBay order.",
        )

    published = [p for p in products if p.get("is_published")]
    product = random.choice(published or products)
    buyer_name, shipping_address = random.choice(SAMPLE_BUYERS)

    sale_price = round(float(product.get("ebay_price") or 0.0), 2)
    amazon_cost = round(float(product.get("amazon_price") or 0.0), 2)
    net_profit = round(float(product.get("estimated_profit") or 0.0), 2)

    order_record = {
        "order_number": f"EBAY-ORD-{random.randint(100000, 999999)}",
        "asin": product["asin"],
        "product_title": product.get("ebay_title") or product.get("amazon_title") or product["asin"],
        "buyer_name": buyer_name,
        "shipping_address": shipping_address,
        "sale_price": sale_price,
        "amazon_cost": amazon_cost,
        "net_profit": net_profit,
        "status": "Pending Fulfillment",
    }

    inserted = await asyncio.to_thread(
        lambda: _run_supabase(
            lambda: supabase.table(ORDERS_TABLE).insert(order_record).execute()
        )
    )
    saved = inserted.data[0] if inserted.data else order_record
    return {"order": saved}


@app.post("/orders/{order_id}/fulfill")
async def fulfill_order(order_id: str) -> dict[str, Any]:
    supabase = _get_supabase()
    tracking_number = f"AMZ-TRK-{random.randint(10000000, 99999999)}"
    updates = {
        "status": "Shipped & Synced",
        "tracking_number": tracking_number,
    }

    updated = await asyncio.to_thread(
        lambda: _run_supabase(
            lambda: supabase.table(ORDERS_TABLE)
            .update(updates)
            .eq("id", order_id)
            .execute()
        )
    )
    if not updated.data:
        raise HTTPException(status_code=404, detail=f"Order {order_id} not found.")
    return {"order": updated.data[0]}

class LoginRequest(BaseModel):
    password: str


@app.post("/auth/login")
async def verify_login(payload: LoginRequest) -> dict[str, Any]:
    expected = os.getenv("APP_PASSWORD", "admin123").strip()
    if payload.password.strip() != expected:
        raise HTTPException(status_code=401, detail="Invalid password.")
    return {"authenticated": True}


@app.get("/api/ebay/connect")
async def ebay_connect() -> RedirectResponse:
    try:
        auth_url = build_ebay_authorize_url()
    except EbayApiError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    return RedirectResponse(url=auth_url, status_code=302)


@app.get("/api/ebay/callback")
async def ebay_callback(
    code: Optional[str] = None,
    error: Optional[str] = None,
    error_description: Optional[str] = None,
) -> RedirectResponse:
    if error:
        raise HTTPException(status_code=400, detail=error_description or error)
    if not code:
        raise HTTPException(status_code=400, detail="Missing authorization code.")

    try:
        await exchange_ebay_code(code, supabase=_get_supabase())
    except EbayApiError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc

    return RedirectResponse(url="/?ebay_connected=1", status_code=302)
