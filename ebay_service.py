"""Real eBay Sandbox/Production Inventory & Offer REST API publishing service."""

from __future__ import annotations

import asyncio
import base64
import logging
import os
import re
import time
from datetime import datetime, timezone
from typing import Any, Optional
from urllib.parse import quote, urlencode
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape as xml_escape

import httpx
from supabase import create_client

logger = logging.getLogger(__name__)

DEFAULT_WAREHOUSE_KEY = "default_us_warehouse"
DEFAULT_CATEGORY_ID = "112529"
FALLBACK_IMAGE_URL = "https://ir.ebaystatic.com/pictures/aw/pics/s_1x2.gif"
APP_SETTINGS_TABLE = "app_settings"
EBAY_TOKEN_KEY = "ebay_oauth_tokens"

EBAY_OAUTH_SCOPES = (
    "https://api.ebay.com/oauth/api_scope/sell.inventory",
    "https://api.ebay.com/oauth/api_scope/sell.account",
    "https://api.ebay.com/oauth/api_scope/sell.fulfillment",
)

_token_cache: dict[str, Any] = {}

DEFAULT_ASPECTS: dict[str, list[str]] = {
    "Brand": ["Unbranded"],
    "Type": ["Standard"],
    "Size Type": ["Regular"],
    "Size": ["M"],
    "Department": ["Men"],
    "Color": ["Multicolor"],
    "Style": ["Classic"],
    "Model": ["Standard"],
}

MISSING_ASPECT_RE = re.compile(
    r"item specific\s+['\"]?([A-Za-z0-9 /\-&]+?)['\"]?\s+is missing",
    re.IGNORECASE,
)


class EbayApiError(Exception):
    """Raised when eBay configuration is missing or the eBay REST API returns an error."""

    def __init__(self, status_code: int, detail: Any) -> None:
        self.status_code = status_code
        self.detail = detail
        super().__init__(str(detail))


def get_ebay_config() -> tuple[str, str, str]:
    """Return (ebay_env, api_base_url, web_base_url) from environment variables."""
    ebay_env = os.getenv("EBAY_ENV", "sandbox").strip().lower() or "sandbox"
    if ebay_env == "sandbox":
        return ebay_env, "https://api.sandbox.ebay.com", "https://sandbox.ebay.com"
    return ebay_env, "https://api.ebay.com", "https://www.ebay.com"


def get_ebay_auth_base() -> str:
    """Return eBay OAuth consent host for the active EBAY_ENV."""
    ebay_env, _, _ = get_ebay_config()
    return "https://auth.sandbox.ebay.com" if ebay_env == "sandbox" else "https://auth.ebay.com"


def _resolve_supabase(supabase: Optional[Any]) -> Optional[Any]:
    if supabase is not None:
        return supabase
    url = os.getenv("SUPABASE_URL", "").strip()
    key = os.getenv("SUPABASE_KEY", "").strip()
    if not url or not key:
        return None
    return create_client(url, key)


async def _read_stored_tokens(supabase: Optional[Any] = None) -> dict[str, Any]:
    client = _resolve_supabase(supabase)
    if client is not None:
        try:
            res = await asyncio.to_thread(
                lambda: client.table(APP_SETTINGS_TABLE)
                .select("value")
                .eq("key", EBAY_TOKEN_KEY)
                .limit(1)
                .execute()
            )
            if res.data and isinstance(res.data[0].get("value"), dict):
                _token_cache.clear()
                _token_cache.update(res.data[0]["value"])
        except Exception as exc:
            logger.warning("Could not read %s from Supabase (%s); using in-memory cache.", EBAY_TOKEN_KEY, exc)
    return dict(_token_cache)


async def _save_stored_tokens(tokens: dict[str, Any], supabase: Optional[Any] = None) -> None:
    _token_cache.clear()
    _token_cache.update(tokens)
    client = _resolve_supabase(supabase)
    if client is not None:
        try:
            await asyncio.to_thread(
                lambda: client.table(APP_SETTINGS_TABLE)
                .upsert({"key": EBAY_TOKEN_KEY, "value": tokens}, on_conflict="key")
                .execute()
            )
        except Exception as exc:
            logger.warning("Could not persist %s to Supabase (%s); kept in memory.", EBAY_TOKEN_KEY, exc)


def _get_oauth_credentials(require_runame: bool = False) -> tuple[str, str, str]:
    client_id = os.getenv("EBAY_CLIENT_ID", "").strip()
    client_secret = os.getenv("EBAY_CLIENT_SECRET", "").strip()
    runame = os.getenv("EBAY_RUNAME", "").strip()
    if not client_id or not client_secret:
        raise EbayApiError(400, "EBAY_CLIENT_ID and EBAY_CLIENT_SECRET must be configured in .env.")
    if require_runame and not runame:
        raise EbayApiError(400, "EBAY_RUNAME must be configured in .env.")
    return client_id, client_secret, runame


def _basic_auth_header(client_id: str, client_secret: str) -> str:
    encoded = base64.b64encode(f"{client_id}:{client_secret}".encode("utf-8")).decode("ascii")
    return f"Basic {encoded}"


def build_ebay_authorize_url() -> str:
    """Build eBay OAuth2 authorization consent URL."""
    client_id, _, runame = _get_oauth_credentials(require_runame=True)
    params = urlencode(
        {
            "client_id": client_id,
            "redirect_uri": runame,
            "response_type": "code",
            "scope": " ".join(EBAY_OAUTH_SCOPES),
        }
    )
    return f"{get_ebay_auth_base()}/oauth2/authorize?{params}"


async def exchange_ebay_code(code: str, supabase: Optional[Any] = None) -> dict[str, Any]:
    """Exchange OAuth2 authorization code for access_token and refresh_token."""
    client_id, client_secret, runame = _get_oauth_credentials(require_runame=True)
    _, api_base, _ = get_ebay_config()
    headers = {
        "Authorization": _basic_auth_header(client_id, client_secret),
        "Content-Type": "application/x-www-form-urlencoded",
    }
    form = {
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": runame,
    }
    async with httpx.AsyncClient(headers=headers, timeout=20.0) as client:
        res = await client.post(f"{api_base}/identity/v1/oauth2/token", data=form)
    if not res.is_success:
        raise EbayApiError(400, _extract_error_detail(res))
    try:
        data = res.json()
    except ValueError:
        raise EbayApiError(400, {"error": "Invalid JSON response from eBay"})
    if not isinstance(data, dict) or not str(data.get("refresh_token") or "").strip():
        raise EbayApiError(400, data)
    if not str(data.get("access_token") or "").strip():
        raise EbayApiError(400, data)

    tokens = {
        "access_token": data["access_token"],
        "refresh_token": str(data["refresh_token"]).strip(),
        "expires_at": time.time() + int(data.get("expires_in", 7200)),
        "scope": " ".join(EBAY_OAUTH_SCOPES),
    }
    await _save_stored_tokens(tokens, supabase=supabase)
    return tokens


async def _refresh_access_token(refresh_token: str, supabase: Optional[Any] = None) -> str:
    """Refresh eBay access_token using refresh_token and persist updated token."""
    client_id, client_secret, _ = _get_oauth_credentials(require_runame=False)
    _, api_base, _ = get_ebay_config()
    scope = "https://ebay.com https://ebay.com"
    headers = {
        "Authorization": _basic_auth_header(client_id, client_secret),
        "Content-Type": "application/x-www-form-urlencoded",
    }
    form = {
        "grant_type": "refresh_token",
        "refresh_token": refresh_token,
        "scope": scope,
    }
    async with httpx.AsyncClient(headers=headers, timeout=20.0) as client:
        res = await client.post(f"{api_base}/identity/v1/oauth2/token", data=form)
    _raise_if_error(res)

    data = res.json()
    tokens = {
        "access_token": data["access_token"],
        "refresh_token": data.get("refresh_token") or refresh_token,
        "expires_at": time.time() + int(data.get("expires_in", 7200)),
        "scope": scope,
    }
    await _save_stored_tokens(tokens, supabase=supabase)
    return tokens["access_token"]


async def _force_refresh_access_token(supabase: Optional[Any] = None) -> str:
    """Always prefer the persisted/environment refresh_token over a stale user token."""
    stored = await _read_stored_tokens(supabase=supabase)
    refresh_token = str(stored.get("refresh_token") or "").strip()
    if not refresh_token:
        refresh_token = os.getenv("EBAY_REFRESH_TOKEN", "").strip()
    if not refresh_token:
        raise EbayApiError(400, "No eBay refresh_token is configured.")
    return await _refresh_access_token(refresh_token, supabase=supabase)


async def get_valid_ebay_token(supabase: Optional[Any] = None) -> str:
    """Return a valid eBay access token, refreshing persisted credentials first."""
    stored = await _read_stored_tokens(supabase=supabase)
    access_token = str(stored.get("access_token") or "").strip()
    expires_at = float(stored.get("expires_at") or 0.0)
    if access_token and time.time() < expires_at - 300:
        return access_token

    refresh_token = str(stored.get("refresh_token") or "").strip()
    if not refresh_token:
        refresh_token = os.getenv("EBAY_REFRESH_TOKEN", "").strip()
    if refresh_token:
        return await _refresh_access_token(refresh_token, supabase=supabase)

    fallback_token = os.getenv("EBAY_USER_TOKEN", "").strip()
    if fallback_token:
        return fallback_token

    raise EbayApiError(400, "No valid eBay OAuth token or EBAY_USER_TOKEN configured.")


async def fetch_ebay_orders(supabase: Optional[Any] = None) -> list[dict[str, Any]]:
    """Fetch up to 20 buyer orders from eBay's Fulfillment REST API."""
    user_token = await get_valid_ebay_token(supabase=supabase)
    _, api_base, _ = get_ebay_config()
    headers = {
        "Authorization": f"Bearer {user_token}",
        "Content-Language": "en-US",
        "Content-Type": "application/json",
    }

    async with httpx.AsyncClient(headers=headers, timeout=20.0) as client:
        response = await _ebay_rest_request(
            client,
            supabase,
            "GET",
            f"{api_base}/sell/fulfillment/v1/order",
            params={"limit": 20},
        )
        _raise_if_error(response)

    data = response.json()
    return data.get("orders") or []


async def upload_ebay_tracking(
    order_id: str,
    line_item_id: str,
    quantity: int,
    tracking_number: str,
    shipping_carrier_code: str,
    supabase: Optional[Any] = None,
) -> dict[str, Any]:
    """Upload a shipping fulfillment and tracking number to eBay."""
    user_token = await get_valid_ebay_token(supabase=supabase)
    _, api_base, _ = get_ebay_config()
    headers = {
        "Authorization": f"Bearer {user_token}",
        "Content-Language": "en-US",
        "Content-Type": "application/json",
    }
    payload = {
        "lineItems": [
            {
                "lineItemId": line_item_id,
                "quantity": max(1, int(quantity)),
            }
        ],
        "shippedDate": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "shippingCarrierCode": shipping_carrier_code,
        "trackingNumber": tracking_number,
    }

    async with httpx.AsyncClient(headers=headers, timeout=20.0) as client:
        response = await _ebay_rest_request(
            client,
            supabase,
            "POST",
            f"{api_base}/sell/fulfillment/v1/order/{quote(order_id, safe='')}/shipping_fulfillment",
            json=payload,
        )
        _raise_if_error(response)

    if response.content:
        try:
            return response.json()
        except ValueError:
            return {}
    return {}


def _extract_error_detail(response: httpx.Response) -> Any:
    """Return parsed eBay JSON error payload or raw text."""
    try:
        return response.json()
    except ValueError:
        return response.text or f"eBay API returned HTTP {response.status_code}"


def _raise_if_error(response: httpx.Response) -> None:
    if not response.is_success:
        raise EbayApiError(response.status_code, _extract_error_detail(response))


def _is_invalid_access_token_detail(detail: Any) -> bool:
    text = str(detail).lower()
    if "invalid access token" in text or "errorid" in text and "1001" in text:
        return True
    if isinstance(detail, dict):
        for err in detail.get("errors") or []:
            if isinstance(err, dict):
                if str(err.get("errorId")) == "1001":
                    return True
                if "invalid access token" in str(err.get("message") or "").lower():
                    return True
    return False


async def _ebay_rest_request(
    client: httpx.AsyncClient,
    supabase: Optional[Any],
    method: str,
    url: str,
    **kwargs: Any,
) -> httpx.Response:
    """Execute an eBay REST request and force-refresh/retry once on Invalid access token."""
    response = await client.request(method, url, **kwargs)
    if response.status_code == 401:
        new_token = await _force_refresh_access_token(supabase=supabase)
        client.headers["Authorization"] = f"Bearer {new_token}"
        response = await client.request(method, url, **kwargs)
    return response


async def _ensure_merchant_location(client: httpx.AsyncClient, api_base: str) -> None:
    """Step A: Ensure default_us_warehouse exists."""
    url = f"{api_base}/sell/inventory/v1/location/{DEFAULT_WAREHOUSE_KEY}"
    get_res = await client.get(url)
    if get_res.is_success:
        return
    if get_res.status_code != 404:
        _raise_if_error(get_res)

    payload = {
        "location": {
            "address": {
                "city": "New York",
                "stateOrProvince": "NY",
                "postalCode": "10001",
                "country": "US",
            }
        },
        "locationTypes": ["WAREHOUSE"],
        "name": "Default US Warehouse",
        "merchantLocationStatus": "ENABLED",
    }
    post_res = await client.post(url, json=payload)
    _raise_if_error(post_res)


async def _upsert_inventory_item(
    client: httpx.AsyncClient,
    api_base: str,
    sku: str,
    title: str,
    description: str,
    image_url: str,
    aspects: dict[str, list[str]],
) -> None:
    """Step 3: Create or replace inventory item keyed by ASIN with category aspects."""
    valid_image = image_url if image_url.startswith(("https://", "http://")) else FALLBACK_IMAGE_URL
    clean_title = title[:80].strip()
    payload = {
        "product": {
            "title": clean_title,
            "description": description or f"<p>{clean_title}</p>",
            "aspects": aspects,
            "imageUrls": [valid_image],
        },
        "condition": "NEW",
        "availability": {
            "shipToLocationAvailability": {
                "quantity": 5,
            }
        },
    }
    res = await client.put(f"{api_base}/sell/inventory/v1/inventory_item/{sku}", json=payload)
    _raise_if_error(res)


async def _get_or_create_policy_id(
    client: httpx.AsyncClient,
    api_base: str,
    endpoint_slug: str,
    list_key: str,
    id_key: str,
    create_payload: dict[str, Any],
) -> str:
    """Fetch first existing EBAY_US seller policy ID or create a default one."""
    base_url = f"{api_base}/sell/account/v1/{endpoint_slug}"
    get_res = await client.get(base_url, params={"marketplace_id": "EBAY_US"})
    _raise_if_error(get_res)

    policies = get_res.json().get(list_key) or []
    if policies:
        return policies[0][id_key]

    create_res = await client.post(base_url, json=create_payload)
    _raise_if_error(create_res)
    return create_res.json()[id_key]


async def _opt_in_business_policies(client: httpx.AsyncClient, api_base: str) -> None:
    """Opt in to Business Policy Management before querying /sell/account/v1 policies."""
    try:
        await client.post(
            f"{api_base}/sell/account/v1/program/opt_in",
            json={"programType": "SELLING_POLICY_MANAGEMENT"},
        )
    except httpx.HTTPError:
        pass
    await asyncio.sleep(1)


async def _get_listing_policies(client: httpx.AsyncClient, api_base: str) -> dict[str, str]:
    await _opt_in_business_policies(client, api_base)
    fulfillment_id = await _get_or_create_policy_id(
        client,
        api_base,
        "fulfillment_policy",
        "fulfillmentPolicies",
        "fulfillmentPolicyId",
        {
            "name": "Default US Shipping Policy",
            "marketplaceId": "EBAY_US",
            "categoryTypes": [{"name": "ALL_EXCLUDING_MOTORS_VEHICLES"}],
            "handlingTime": {"value": 2, "unit": "DAY"},
            "shippingOptions": [
                {
                    "optionType": "DOMESTIC",
                    "costType": "FLAT_RATE",
                    "shippingServices": [
                        {
                            "sortOrder": 1,
                            "shippingCarrierCode": "USPS",
                            "shippingServiceCode": "USPSPriority",
                            "shippingCost": {"value": "0.0", "currency": "USD"},
                            "freeShipping": True,
                        }
                    ],
                }
            ],
        },
    )
    payment_id = await _get_or_create_policy_id(
        client,
        api_base,
        "payment_policy",
        "paymentPolicies",
        "paymentPolicyId",
        {
            "name": "Default US Payment Policy",
            "marketplaceId": "EBAY_US",
            "categoryTypes": [{"name": "ALL_EXCLUDING_MOTORS_VEHICLES"}],
            "immediatePay": True,
        },
    )
    return_id = await _get_or_create_policy_id(
        client,
        api_base,
        "return_policy",
        "returnPolicies",
        "returnPolicyId",
        {
            "name": "Default US Return Policy",
            "marketplaceId": "EBAY_US",
            "categoryTypes": [{"name": "ALL_EXCLUDING_MOTORS_VEHICLES"}],
            "returnsAccepted": True,
            "returnPeriod": {"value": 30, "unit": "DAY"},
            "returnShippingCostPayer": "BUYER",
        },
    )
    return {
        "fulfillmentPolicyId": fulfillment_id,
        "paymentPolicyId": payment_id,
        "returnPolicyId": return_id,
    }


async def _resolve_leaf_category_id(
    client: httpx.AsyncClient,
    api_base: str,
    title: str,
) -> str:
    """Step 1: Fetch a guaranteed leaf category ID from eBay Taxonomy API."""
    query = quote(title[:60].strip() or "electronics")
    url = f"{api_base}/commerce/taxonomy/v1/category_tree/0/get_category_suggestions?q={query}"
    try:
        res = await client.get(url)
        if res.status_code == 401:
            _raise_if_error(res)
        if res.is_success:
            suggestions = res.json().get("categorySuggestions") or []
            if suggestions:
                cat_id = (suggestions[0].get("category") or {}).get("categoryId")
                if cat_id:
                    return str(cat_id)
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        pass
    return DEFAULT_CATEGORY_ID


async def _fetch_category_aspects(
    client: httpx.AsyncClient,
    api_base: str,
    category_id: str,
) -> dict[str, list[str]]:
    """Step 2: Fetch required item specifics for category_id and merge safe defaults."""
    aspects: dict[str, list[str]] = {}
    url = f"{api_base}/commerce/taxonomy/v1/category_tree/0/get_item_aspects_for_category"
    try:
        res = await client.get(url, params={"category_id": category_id})
        if res.status_code == 401:
            _raise_if_error(res)
        if res.is_success:
            for aspect in res.json().get("aspects") or []:
                constraint = aspect.get("aspectConstraint") or {}
                if constraint.get("aspectRequired") is not True:
                    continue
                name = str(aspect.get("localizedAspectName") or "").strip()
                if not name:
                    continue
                if name.lower() == "brand":
                    aspects[name] = ["Unbranded"]
                elif aspect.get("aspectValues"):
                    first_val = str(aspect["aspectValues"][0].get("localizedValue") or "Standard")
                    aspects[name] = [first_val]
                else:
                    aspects[name] = ["Standard"]
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        pass

    for key, default_val in DEFAULT_ASPECTS.items():
        aspects.setdefault(key, list(default_val))
    return aspects


def _extract_missing_aspect_name(detail: Any) -> Optional[str]:
    """Parse missing item specific name X from an eBay 400 error payload."""
    messages: list[str] = []
    if isinstance(detail, dict):
        for err in detail.get("errors") or []:
            if isinstance(err, dict) and err.get("message"):
                messages.append(str(err["message"]))
    messages.append(str(detail))

    for msg in messages:
        if "item specific" not in msg.lower():
            continue
        match = MISSING_ASPECT_RE.search(msg)
        if match:
            return match.group(1).strip()
    return None


async def _create_or_update_offer(
    client: httpx.AsyncClient,
    api_base: str,
    sku: str,
    description: str,
    ebay_price: float,
    category_id: str,
) -> str:
    """Create or update an offer for SKU and return offerId."""
    policies = await _get_listing_policies(client, api_base)
    offer_payload = {
        "sku": sku,
        "marketplaceId": "EBAY_US",
        "format": "FIXED_PRICE",
        "availableQuantity": 5,
        "categoryId": category_id,
        "listingDescription": description,
        "pricingSummary": {
            "price": {
                "value": f"{float(ebay_price):.2f}",
                "currency": "USD",
            }
        },
        "merchantLocationKey": DEFAULT_WAREHOUSE_KEY,
        "listingPolicies": policies,
    }

    existing_res = await client.get(f"{api_base}/sell/inventory/v1/offer", params={"sku": sku})
    if existing_res.is_success and (existing_res.json().get("offers") or []):
        offer_id = existing_res.json()["offers"][0]["offerId"]
        upd_res = await client.put(
            f"{api_base}/sell/inventory/v1/offer/{offer_id}",
            json=offer_payload,
        )
        _raise_if_error(upd_res)
        return offer_id

    offer_res = await client.post(f"{api_base}/sell/inventory/v1/offer", json=offer_payload)
    _raise_if_error(offer_res)
    return offer_res.json()["offerId"]


async def _publish_offer_with_aspect_retry(
    client: httpx.AsyncClient,
    api_base: str,
    sku: str,
    title: str,
    description: str,
    image_url: str,
    aspects: dict[str, list[str]],
    offer_id: str,
) -> str:
    """Publish offer, retrying once if eBay reports a missing item specific."""
    pub_url = f"{api_base}/sell/inventory/v1/offer/{offer_id}/publish"
    pub_res = await client.post(pub_url)
    if pub_res.is_success:
        return pub_res.json()["listingId"]

    detail = _extract_error_detail(pub_res)
    if pub_res.status_code == 400 and "item specific" in str(detail).lower():
        missing_aspect = _extract_missing_aspect_name(detail)
        if missing_aspect:
            aspects[missing_aspect] = ["Standard"]
            await _upsert_inventory_item(
                client, api_base, sku, title, description, image_url, aspects
            )
            retry_res = await client.post(pub_url)
            _raise_if_error(retry_res)
            return retry_res.json()["listingId"]

    raise EbayApiError(pub_res.status_code, detail)


def _is_business_policy_ineligible(exc: EbayApiError) -> bool:
    """Return True when eBay returns errorId 20403 (not eligible for Business Policy)."""
    if isinstance(exc.detail, dict):
        for err in exc.detail.get("errors") or []:
            if isinstance(err, dict) and str(err.get("errorId")) == "20403":
                return True
    return "20403" in str(exc.detail)


async def _publish_via_trading_api(
    user_token: str,
    api_base: str,
    sku: str,
    title: str,
    description: str,
    image_url: str,
    ebay_price: float,
    category_id: str,
) -> str:
    """Fallback to eBay Trading API AddFixedPriceItem XML when Business Policies are unsupported."""
    valid_image = image_url if image_url.startswith(("https://", "http://")) else FALLBACK_IMAGE_URL
    safe_title = xml_escape(title[:80].strip())
    safe_sku = xml_escape(sku)
    safe_desc = (description or f"<p>{safe_title}</p>").replace("]]>", "]]]]><![CDATA[>")
    safe_image = xml_escape(valid_image)

    xml_body = f"""<?xml version="1.0" encoding="utf-8"?>
<AddFixedPriceItemRequest xmlns="urn:ebay:apis:eBLBaseComponents">
  <Item>
    <Title>{safe_title}</Title>
    <Description><![CDATA[{safe_desc}]]></Description>
    <PrimaryCategory>
      <CategoryID>{xml_escape(category_id)}</CategoryID>
    </PrimaryCategory>
    <StartPrice currencyID="USD">{float(ebay_price):.2f}</StartPrice>
    <ConditionID>1000</ConditionID>
    <Country>US</Country>
    <Currency>USD</Currency>
    <DispatchTimeMax>3</DispatchTimeMax>
    <ListingDuration>GTC</ListingDuration>
    <Quantity>5</Quantity>
    <Location>New York, NY</Location>
    <SKU>{safe_sku}</SKU>
    <PictureDetails>
      <PictureURL>{safe_image}</PictureURL>
    </PictureDetails>
    <ShippingDetails>
      <ShippingType>Flat</ShippingType>
      <ShippingServiceOptions>
        <ShippingServicePriority>1</ShippingServicePriority>
        <ShippingService>USPSPriority</ShippingService>
        <ShippingServiceCost currencyID="USD">0.00</ShippingServiceCost>
      </ShippingServiceOptions>
    </ShippingDetails>
    <ReturnPolicy>
      <ReturnsAcceptedOption>ReturnsAccepted</ReturnsAcceptedOption>
      <ReturnsWithinOption>Days_30</ReturnsWithinOption>
      <RefundOption>MoneyBack</RefundOption>
    </ReturnPolicy>
  </Item>
</AddFixedPriceItemRequest>"""

    headers = {
        "X-EBAY-API-SITEID": "0",
        "X-EBAY-API-COMPATIBILITY-LEVEL": "1193",
        "X-EBAY-API-CALL-NAME": "AddFixedPriceItem",
        "X-EBAY-API-IAF-TOKEN": user_token,
        "Content-Type": "text/xml",
    }

    async with httpx.AsyncClient(headers=headers, timeout=20.0) as trading_client:
        res = await trading_client.post(f"{api_base}/ws/api.dll", content=xml_body.encode("utf-8"))

    if not res.is_success:
        raise EbayApiError(res.status_code, res.text or f"eBay Trading API returned HTTP {res.status_code}")

    ns = {"e": "urn:ebay:apis:eBLBaseComponents"}
    try:
        root = ET.fromstring(res.text)
    except ET.ParseError as exc:
        raise EbayApiError(502, f"Invalid XML from eBay Trading API: {exc}") from exc

    ack = (root.findtext("e:Ack", default="", namespaces=ns) or "").strip()
    item_id = (root.findtext("e:ItemID", default="", namespaces=ns) or "").strip()
    if ack == "Failure" or not item_id:
        long_msg = (
            root.findtext(".//e:Errors/e:LongMessage", default="", namespaces=ns)
            or root.findtext(".//e:Errors/e:ShortMessage", default="", namespaces=ns)
            or res.text
        )
        raise EbayApiError(400, long_msg.strip())

    return item_id


async def publish_product_to_ebay(
    product: dict[str, Any],
    supabase: Optional[Any] = None,
) -> dict[str, str]:
    """Execute the 3-step eBay Inventory & Offer publish flow with Trading API fallback for 20403."""
    ebay_env, api_base, web_base = get_ebay_config()
    sku = str(product["asin"]).strip().upper()
    title = str(product.get("ebay_title") or product.get("amazon_title") or sku)
    description = str(product.get("html_description") or f"<p>{title}</p>")
    image_url = str(product.get("image_url") or "")
    ebay_price = float(product.get("ebay_price") or 0.0)

    offer_id = ""
    category_id = DEFAULT_CATEGORY_ID

    async def publish_once(user_token: str) -> str:
        nonlocal offer_id, category_id
        headers = {
            "Authorization": f"Bearer {user_token}",
            "Content-Language": "en-US",
            "Content-Type": "application/json",
        }
        async with httpx.AsyncClient(headers=headers, timeout=20.0) as client:
            category_id = await _resolve_leaf_category_id(client, api_base, title)
            aspects = await _fetch_category_aspects(client, api_base, category_id)
            await _ensure_merchant_location(client, api_base)
            await _upsert_inventory_item(
                client, api_base, sku, title, description, image_url, aspects
            )
            offer_id = await _create_or_update_offer(
                client, api_base, sku, description, ebay_price, category_id
            )
            listing_id = await _publish_offer_with_aspect_retry(
                client, api_base, sku, title, description, image_url, aspects, offer_id
            )
        return listing_id

    user_token = await get_valid_ebay_token(supabase=supabase)
    try:
        listing_id = await publish_once(user_token)
    except EbayApiError as exc:
        if exc.status_code == 401:
            user_token = await _force_refresh_access_token(supabase=supabase)
            try:
                listing_id = await publish_once(user_token)
            except EbayApiError as retry_exc:
                if _is_business_policy_ineligible(retry_exc):
                    listing_id = await _publish_via_trading_api(
                        user_token, api_base, sku, title, description, image_url, ebay_price, category_id
                    )
                else:
                    raise
        elif not _is_business_policy_ineligible(exc):
            raise
        else:
            listing_id = await _publish_via_trading_api(
                user_token, api_base, sku, title, description, image_url, ebay_price, category_id
            )

    return {
        "mode": ebay_env,
        "offer_id": offer_id,
        "listing_id": listing_id,
        "listing_url": f"{web_base}/itm/{listing_id}",
    }


async def sync_ebay_listing_price_and_stock(
    product: dict[str, Any],
    supabase: Optional[Any] = None,
) -> None:
    """Sync updated price and stock quantity to an existing eBay offer using get_valid_ebay_token()."""
    offer_id = str(product.get("ebay_offer_id") or "").strip()
    if not offer_id:
        return

    user_token = await get_valid_ebay_token(supabase=supabase)
    _, api_base, _ = get_ebay_config()
    sku = str(product["asin"]).strip().upper()
    quantity = 5 if product.get("in_stock") else 0
    ebay_price = float(product.get("ebay_price") or 0.0)

    headers = {
        "Authorization": f"Bearer {user_token}",
        "Content-Language": "en-US",
        "Content-Type": "application/json",
    }
    async with httpx.AsyncClient(headers=headers, timeout=20.0) as client:
        offer_res = await _ebay_rest_request(
            client,
            supabase,
            "GET",
            f"{api_base}/sell/inventory/v1/offer/{offer_id}",
        )
        _raise_if_error(offer_res)
        offer_data = offer_res.json()
        offer_data["availableQuantity"] = quantity
        offer_data.setdefault("pricingSummary", {})["price"] = {
            "value": f"{ebay_price:.2f}",
            "currency": "USD",
        }
        upd_res = await _ebay_rest_request(
            client,
            supabase,
            "PUT",
            f"{api_base}/sell/inventory/v1/offer/{offer_id}",
            json=offer_data,
        )
        _raise_if_error(upd_res)
        logger.info("Synced eBay offer %s (SKU %s): $%.2f, qty=%d", offer_id, sku, ebay_price, quantity)
