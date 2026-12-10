"""Amazon product extraction, eBay SEO content generation, and pricing service."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from typing import Optional
from urllib.parse import parse_qs, urlparse

from bs4 import BeautifulSoup
from dotenv import load_dotenv
from google import genai
from google.genai import types
import httpx
from pydantic import BaseModel, Field

load_dotenv()

logger = logging.getLogger(__name__)

EBAY_FINAL_VALUE_FEE_RATE = 0.1325
DEFAULT_GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash-lite").strip()

ASIN_DIRECT_RE = re.compile(r"^[A-Z0-9]{10}$")
ASIN_URL_PATTERNS = (
    re.compile(r"/(?:dp|gp/product|gp/aw/d|exec/obidos/ASIN)/([A-Z0-9]{10})(?:[/?#]|$)", re.IGNORECASE),
    re.compile(r"/([A-Z0-9]{10})(?:[/?#]|$)", re.IGNORECASE),
)

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "DNT": "1",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
}

BLOCK_MARKERS = (
    "validateCaptcha",
    "Type the characters you see in this image",
    "api-services-support@amazon.com",
    "Sorry, we just need to make sure you're not a robot",
)


class AmazonProduct(BaseModel):
    asin: str
    title: str
    price: float
    image_url: str
    in_stock: bool
    is_mock: bool = False


class EbayListingContent(BaseModel):
    seo_title: str = Field(..., max_length=80)
    html_description: str


class PricingBreakdown(BaseModel):
    amazon_price: float
    profit_margin_percent: float
    ebay_fee_rate: float
    ebay_fee_amount: float
    ebay_price: float
    estimated_profit: float


class EbayPreviewResponse(BaseModel):
    product: AmazonProduct
    listing: EbayListingContent
    pricing: PricingBreakdown


def extract_asin(amazon_input: str) -> str:
    """Extract and normalize a 10-character Amazon ASIN from a URL or direct ASIN."""
    cleaned = amazon_input.strip()
    if not cleaned:
        raise ValueError("Amazon URL or ASIN cannot be empty.")

    candidate = cleaned.upper()
    if ASIN_DIRECT_RE.fullmatch(candidate):
        return candidate

    parsed = urlparse(cleaned if "://" in cleaned else f"https://{cleaned}")
    if "amazon." not in parsed.netloc.lower():
        raise ValueError(f"Could not extract a valid 10-character ASIN from: {amazon_input}")

    query_params = parse_qs(parsed.query)
    for key in ("asin", "ASIN", "pd_rd_i"):
        values = query_params.get(key)
        if values:
            q_candidate = values[0].strip().upper()
            if ASIN_DIRECT_RE.fullmatch(q_candidate):
                return q_candidate

    for pattern in ASIN_URL_PATTERNS:
        match = pattern.search(parsed.path)
        if match:
            return match.group(1).upper()

    raise ValueError(f"Could not extract a valid 10-character ASIN from: {amazon_input}")


def _parse_price(raw_price: str) -> Optional[float]:
    """Extract a float price from formatted currency text."""
    match = re.search(r"(\d[\d,]*\.?\d*)", raw_price)
    if not match:
        return None
    try:
        value = float(match.group(1).replace(",", ""))
        return round(value, 2) if value > 0 else None
    except ValueError:
        return None


def _is_blocked_html(html: str) -> bool:
    """Detect Amazon anti-bot / CAPTCHA pages."""
    return any(marker in html for marker in BLOCK_MARKERS)


def _parse_amazon_html(asin: str, html: str) -> Optional[AmazonProduct]:
    """Parse Amazon product page HTML into an AmazonProduct."""
    if _is_blocked_html(html):
        return None

    soup = BeautifulSoup(html, "html.parser")

    title_el = soup.select_one("#productTitle") or soup.select_one("h1#title span")
    title = title_el.get_text(" ", strip=True) if title_el else ""

    price: Optional[float] = None
    for selector in (
        "#corePrice_feature_div .a-price .a-offscreen",
        "#corePriceDisplay_desktop_feature_div .a-price .a-offscreen",
        ".a-price .a-offscreen",
        "#priceblock_ourprice",
        "#priceblock_dealprice",
    ):
        el = soup.select_one(selector)
        if el:
            price = _parse_price(el.get_text(strip=True))
            if price is not None:
                break

    image_url = ""
    img_el = soup.select_one("#landingImage") or soup.select_one("#imgBlkFront")
    if img_el:
        image_url = (img_el.get("data-old-hires") or img_el.get("src") or "").strip()
    if not image_url:
        og_img = soup.select_one('meta[property="og:image"]')
        if og_img:
            image_url = (og_img.get("content") or "").strip()

    availability_el = soup.select_one("#availability")
    availability_text = availability_el.get_text(" ", strip=True).lower() if availability_el else ""
    in_stock = (
        ("in stock" in availability_text and "unavailable" not in availability_text)
        or soup.select_one("#add-to-cart-button") is not None
    )

    if not title or price is None:
        return None

    fallback_img = "https://" + "https://ssl-images-amazon.com" + f"/images/P/{asin}.01.LZZZZZZZ.jpg"
    return AmazonProduct(
        asin=asin,
        title=title,
        price=price,
        image_url=image_url or fallback_img,
        in_stock=in_stock,
        is_mock=False,
    )


async def _fetch_via_reader_proxy(asin: str, domain: str = "amazon.com") -> Optional[AmazonProduct]:
    """Fetch real Amazon product details via clean reader proxy if direct request hits CAPTCHA."""
    proxy_url = "https://" + "r.jina.ai" + f"/http://www.{domain}/dp/{asin}"
    try:
        async with httpx.AsyncClient(timeout=18.0, follow_redirects=True) as client:
            resp = await client.get(proxy_url, headers={"Accept": "text/plain"})
            if resp.status_code != 200:
                return None
            text = resp.text
            if "Type the characters you see in this image" in text or len(text) < 300:
                return None

            title_match = re.search(r"Title:\s*(.+)", text)
            title = title_match.group(1).strip() if title_match else ""
            title = re.sub(r"^Amazon\.com\s*:\s*", "", title, flags=re.I).strip()

            price_matches = re.findall(r"\$(\d{1,4}(?:,\d{3})*\.\d{2})", text)
            price = _parse_price(price_matches[0]) if price_matches else None

            img_matches = re.findall(
                r"https://m\.media-amazon\.com/images/I/[A-Za-z0-9._%-]+\.(?:jpg|png|webp)",
                text,
            )
            default_img = "https://" + "https://ssl-images-amazon.com" + f"/images/P/{asin}.01.LZZZZZZZ.jpg"
            image_url = img_matches[0] if img_matches else default_img

            in_stock = "Currently unavailable" not in text and "Out of Stock" not in text

            if title and price is not None:
                return AmazonProduct(
                    asin=asin,
                    title=title[:250],
                    price=price,
                    image_url=image_url,
                    in_stock=in_stock,
                    is_mock=False,
                )
    except Exception as exc:
        logger.warning("Reader proxy fallback failed for ASIN %s: %s", asin, exc)
    return None


def _mock_amazon_product(asin: str) -> AmazonProduct:
    """Return a clean fallback product when both direct scrape and proxy fail."""
    return AmazonProduct(
        asin=asin,
        title=f"Wireless Noise Cancelling Bluetooth Headphones (Model {asin})",
        price=29.99,
        image_url="https://" + "placehold.co" + "/200x200/eef2ff/4f46e5?text=eBaySync+Item",
        in_stock=True,
        is_mock=True,
    )


async def fetch_amazon_product(amazon_input: str, domain: str = "amazon.com") -> AmazonProduct:
    """Fetch Amazon product details via direct HTML, then reader proxy, falling back to mock data."""
    asin = extract_asin(amazon_input)
    url = f"https://www.{domain}/dp/{asin}"

    try:
        async with httpx.AsyncClient(
            headers=BROWSER_HEADERS,
            follow_redirects=True,
            timeout=10.0,
        ) as client:
            response = await client.get(url)

        if response.status_code == 200:
            parsed = _parse_amazon_html(asin, response.text)
            if parsed is not None:
                return parsed
            logger.warning("Amazon HTML blocked by CAPTCHA for ASIN %s; trying reader proxy.", asin)
        else:
            logger.warning("Amazon returned HTTP %s for ASIN %s; trying reader proxy.", response.status_code, asin)
    except httpx.HTTPError as exc:
        logger.warning("HTTP error fetching ASIN %s (%s); trying reader proxy.", asin, exc)

    proxy_product = await _fetch_via_reader_proxy(asin, domain)
    if proxy_product is not None:
        return proxy_product

    return _mock_amazon_product(asin)


def _truncate_seo_title(title: str, limit: int = 80) -> str:
    """Trim title to at most `limit` characters on a word boundary when possible."""
    cleaned = " ".join(title.split())
    if len(cleaned) <= limit:
        return cleaned
    truncated = cleaned[:limit].rsplit(" ", 1)[0].strip()
    return truncated if truncated else cleaned[:limit].strip()


def _fallback_ebay_listing(product: AmazonProduct) -> EbayListingContent:
    """Generate deterministic eBay listing content if Gemini is unavailable."""
    seo_title = _truncate_seo_title(product.title, 80)
    html_description = (
        f"<div><h2>{seo_title}</h2>"
        "<p>Brand new item sourced for fast, reliable delivery.</p>"
        "<ul><li>Condition: New</li>"
        f"<li>Reference ID: {product.asin}</li>"
        "<li>Fast shipping and secure packaging</li></ul></div>"
    )
    return EbayListingContent(seo_title=seo_title, html_description=html_description)


def _generate_ebay_listing_sync(product: AmazonProduct, model: str) -> EbayListingContent:
    """Call Gemini synchronously to create an eBay SEO title and HTML description."""
    api_key = os.getenv("GEMINI_API_KEY", "").strip()
    if not api_key:
        logger.warning("GEMINI_API_KEY not configured; using fallback eBay content.")
        return _fallback_ebay_listing(product)

    prompt = (
        "You are an eBay SEO listing specialist. Given the product below, generate:\n"
        "1. `seo_title`: an eBay-compliant title strictly <= 80 characters, keyword-rich, "
        "no promotional spam (no FREE SHIPPING, L@@K, WOW, all-caps, or emojis).\n"
        "2. `html_description`: clean, mobile-friendly HTML (use div, h2, p, ul, li tags only; "
        "no script tags, no external links, and no mention of Amazon or Prime).\n\n"
        f"Product Title: {product.title}\n"
        f"Price: ${product.price:.2f}\n"
        f"In Stock: {product.in_stock}\n"
    )

    try:
        client = genai.Client(api_key=api_key)
        response = client.models.generate_content(
            model=model,
            contents=prompt,
            config=types.GenerateContentConfig(
                response_mime_type="application/json",
                response_schema=EbayListingContent,
                temperature=0.4,
            ),
        )
        data = json.loads(response.text)
        return EbayListingContent(
            seo_title=_truncate_seo_title(data["seo_title"], 80),
            html_description=data["html_description"].strip(),
        )
    except Exception as exc:
        logger.warning("Gemini generation failed (%s); using fallback eBay content.", exc)
        return _fallback_ebay_listing(product)


async def generate_ebay_listing(
    product: AmazonProduct,
    model: str = DEFAULT_GEMINI_MODEL,
) -> EbayListingContent:
    """Generate an eBay-compliant SEO title and clean HTML description via Gemini."""
    return await asyncio.to_thread(_generate_ebay_listing_sync, product, model)


def calculate_ebay_pricing(
    amazon_price: float,
    profit_margin_percent: float,
    fee_rate: float = EBAY_FINAL_VALUE_FEE_RATE,
) -> PricingBreakdown:
    """Calculate eBay price and net profit accounting for eBay final value fees (~13.25%)."""
    if amazon_price <= 0:
        raise ValueError("amazon_price must be greater than 0.")
    if profit_margin_percent < 0:
        raise ValueError("profit_margin_percent cannot be negative.")
    if not 0 <= fee_rate < 1:
        raise ValueError("fee_rate must be between 0 and 1.")

    target_profit = amazon_price * (profit_margin_percent / 100.0)
    ebay_price = round((amazon_price + target_profit) / (1.0 - fee_rate), 2)
    ebay_fee_amount = round(ebay_price * fee_rate, 2)
    estimated_profit = round(ebay_price - ebay_fee_amount - amazon_price, 2)

    return PricingBreakdown(
        amazon_price=round(amazon_price, 2),
        profit_margin_percent=profit_margin_percent,
        ebay_fee_rate=fee_rate,
        ebay_fee_amount=ebay_fee_amount,
        ebay_price=ebay_price,
        estimated_profit=estimated_profit,
    )


async def build_ebay_preview(amazon_input: str, profit_margin_percent: float) -> EbayPreviewResponse:
    """Fetch product, generate eBay SEO content, and compute pricing in one flow."""
    product = await fetch_amazon_product(amazon_input)
    listing = await generate_ebay_listing(product)
    pricing = calculate_ebay_pricing(product.price, profit_margin_percent)
    return EbayPreviewResponse(product=product, listing=listing, pricing=pricing)
