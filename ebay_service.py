"""Real eBay Sandbox/Production Inventory & Offer REST API publishing service."""

from __future__ import annotations

import asyncio
import os
from typing import Any
from urllib.parse import quote
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape as xml_escape

import httpx

DEFAULT_WAREHOUSE_KEY = "default_us_warehouse"
DEFAULT_CATEGORY_ID = "112529"
TABLET_FALLBACK_CATEGORY_ID = "171485"
FALLBACK_IMAGE_URL = "https://ir.ebaystatic.com/pictures/aw/pics/s_1x2.gif"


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


def _extract_error_detail(response: httpx.Response) -> Any:
    """Return parsed eBay JSON error payload or raw text."""
    try:
        return response.json()
    except ValueError:
        return response.text or f"eBay API returned HTTP {response.status_code}"


def _raise_if_error(response: httpx.Response) -> None:
    if not response.is_success:
        raise EbayApiError(response.status_code, _extract_error_detail(response))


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
) -> None:
    """Step B: Create or replace inventory item keyed by ASIN."""
    valid_image = image_url if image_url.startswith(("https://", "http://")) else FALLBACK_IMAGE_URL
    payload = {
        "product": {
            "title": title[:80].strip(),
            "description": description or f"<p>{title[:80].strip()}</p>",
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


def _fallback_leaf_category_id(title: str) -> str:
    lowered = title.lower()
    if "tablet" in lowered or "ipad" in lowered or "ebook" in lowered:
        return TABLET_FALLBACK_CATEGORY_ID
    return DEFAULT_CATEGORY_ID


async def _resolve_leaf_category_id(
    client: httpx.AsyncClient,
    api_base: str,
    title: str,
) -> str:
    """Fetch a guaranteed leaf category ID from eBay Taxonomy API, with leaf fallback."""
    query = quote(title[:60].strip() or "electronics")
    url = f"{api_base}/commerce/taxonomy/v1/category_tree/0/get_category_suggestions?q={query}"
    try:
        res = await client.get(url)
        if res.is_success:
            suggestions = res.json().get("categorySuggestions") or []
            if suggestions:
                cat_id = (suggestions[0].get("category") or {}).get("categoryId")
                if cat_id:
                    return str(cat_id)
    except (httpx.HTTPError, ValueError, KeyError, TypeError):
        pass
    return _fallback_leaf_category_id(title)


async def _create_and_publish_offer(
    client: httpx.AsyncClient,
    api_base: str,
    sku: str,
    title: str,
    description: str,
    ebay_price: float,
    category_id: str,
) -> tuple[str, str]:
    """Step C: Create/update offer for SKU with a valid leaf category and publish it."""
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

    offer_res = await client.post(f"{api_base}/sell/inventory/v1/offer", json=offer_payload)
    if offer_res.is_success:
        offer_id = offer_res.json()["offerId"]
    else:
        existing_res = await client.get(f"{api_base}/sell/inventory/v1/offer", params={"sku": sku})
        if existing_res.is_success and (existing_res.json().get("offers") or []):
            offer_id = existing_res.json()["offers"][0]["offerId"]
            upd_res = await client.put(
                f"{api_base}/sell/inventory/v1/offer/{offer_id}",
                json=offer_payload,
            )
            _raise_if_error(upd_res)
        else:
            _raise_if_error(offer_res)

    pub_res = await client.post(f"{api_base}/sell/inventory/v1/offer/{offer_id}/publish")
    _raise_if_error(pub_res)
    listing_id = pub_res.json()["listingId"]
    return offer_id, listing_id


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


async def publish_product_to_ebay(product: dict[str, Any]) -> dict[str, str]:
    """Execute the 3-step eBay Inventory & Offer publish flow with Trading API fallback for 20403."""
    user_token = os.getenv("EBAY_USER_TOKEN", "").strip()
    _ = os.getenv("EBAY_CLIENT_ID", "").strip()
    _ = os.getenv("EBAY_CLIENT_SECRET", "").strip()
    if not user_token:
        raise EbayApiError(400, "EBAY_USER_TOKEN is missing from environment variables.")

    ebay_env, api_base, web_base = get_ebay_config()
    sku = str(product["asin"]).strip().upper()
    title = str(product.get("ebay_title") or product.get("amazon_title") or sku)
    description = str(product.get("html_description") or f"<p>{title}</p>")
    image_url = str(product.get("image_url") or "")
    ebay_price = float(product.get("ebay_price") or 0.0)

    headers = {
        "Authorization": f"Bearer {user_token}",
        "Content-Language": "en-US",
        "Content-Type": "application/json",
    }

    offer_id = ""
    category_id = _fallback_leaf_category_id(title)
    try:
        async with httpx.AsyncClient(headers=headers, timeout=20.0) as client:
            category_id = await _resolve_leaf_category_id(client, api_base, title)
            await _ensure_merchant_location(client, api_base)
            await _upsert_inventory_item(client, api_base, sku, title, description, image_url)
            offer_id, listing_id = await _create_and_publish_offer(
                client, api_base, sku, title, description, ebay_price, category_id
            )
    except EbayApiError as exc:
        if not _is_business_policy_ineligible(exc):
            raise
        listing_id = await _publish_via_trading_api(
            user_token, api_base, sku, title, description, image_url, ebay_price, category_id
        )

    return {
        "mode": ebay_env,
        "offer_id": offer_id,
        "listing_id": listing_id,
        "listing_url": f"{web_base}/itm/{listing_id}",
    }
