const API_URL = "https://" + "ebay-sync-ai" + ".vercel.app/products/import";
const asinDisplay = document.getElementById("asin-display");
const marginInput = document.getElementById("margin-input");
const importBtn = document.getElementById("import-btn");
const statusMsg = document.getElementById("status-msg");

let activeTabId = null;
let detectedAsin = null;

function extractAsinFromUrl(rawUrl) {
  if (!rawUrl) return null;
  try {
    const url = new URL(rawUrl);
    if (!url.hostname.toLowerCase().includes("amazon.")) return null;

    const queryAsin = url.searchParams.get("asin") || url.searchParams.get("pd_rd_i");
    if (queryAsin && /^[A-Z0-9]{10}$/i.test(queryAsin.trim())) {
      return queryAsin.trim().toUpperCase();
    }

    const patterns = [
      /\/(?:dp|gp\/product|gp\/aw\/d|exec\/obidos\/ASIN)\/([A-Z0-9]{10})(?:[/?#]|$)/i,
      /\/([A-Z0-9]{10})(?:[/?#]|$)/i,
    ];
    for (const pattern of patterns) {
      const match = url.pathname.match(pattern);
      if (match) return match[1].toUpperCase();
    }
  } catch {
    return null;
  }
  return null;
}

function scrapeAmazonDom() {
  const titleEl = document.querySelector("#productTitle") || document.querySelector("h1#title span");
  const title = titleEl ? titleEl.textContent.replace(/\s+/g, " ").trim() : "";

  let price = null;
  const priceSelectors = [
    "#corePrice_feature_div .a-price .a-offscreen",
    "#corePriceDisplay_desktop_feature_div .a-price .a-offscreen",
    ".a-price .a-offscreen",
    "#priceblock_ourprice",
    "#priceblock_dealprice"
  ];
  for (const sel of priceSelectors) {
    const el = document.querySelector(sel);
    if (el && el.textContent) {
      const match = el.textContent.replace(/,/g, "").match(/(\d+\.?\d*)/);
      if (match && Number(match[1]) > 0) {
        price = Number(match[1]);
        break;
      }
    }
  }

  let imageUrl = "";
  const imgEl = document.querySelector("#landingImage") || document.querySelector("#imgBlkFront");
  if (imgEl) {
    imageUrl = (imgEl.getAttribute("data-old-hires") || imgEl.getAttribute("src") || "").trim();
  }
  if (!imageUrl) {
    const ogImg = document.querySelector('meta[property="og:image"]');
    if (ogImg) imageUrl = (ogImg.getAttribute("content") || "").trim();
  }

  const availEl = document.querySelector("#availability");
  const availText = availEl ? availEl.textContent.toLowerCase() : "";
  const inStock =
    (availText.includes("in stock") && !availText.includes("unavailable")) ||
    document.querySelector("#add-to-cart-button") !== null;

  return { title, price, imageUrl, inStock };
}

function showStatus(text, isError = false) {
  statusMsg.textContent = text;
  statusMsg.className = `status ${isError ? "err" : "ok"}`;
}

async function initPopup() {
  const [tab] = await chrome.tabs.query({ active: true, currentWindow: true });
  activeTabId = tab?.id || null;
  detectedAsin = extractAsinFromUrl(tab?.url || "");

  if (detectedAsin) {
    asinDisplay.textContent = detectedAsin;
    asinDisplay.classList.remove("asin-missing");
    importBtn.disabled = false;
  } else {
    asinDisplay.textContent = "Open an Amazon product page to detect ASIN.";
    asinDisplay.classList.add("asin-missing");
    importBtn.disabled = true;
  }
}

importBtn.addEventListener("click", async () => {
  if (!detectedAsin) return;
  const margin = Number(marginInput.value);

  importBtn.disabled = true;
  importBtn.textContent = "Extracting & Optimizing...";
  statusMsg.className = "status";

  let pageData = { title: "", price: null, imageUrl: "", inStock: true };
  if (activeTabId && chrome.scripting) {
    try {
      const results = await chrome.scripting.executeScript({
        target: { tabId: activeTabId },
        func: scrapeAmazonDom,
      });
      if (results && results[0] && results[0].result) {
        pageData = results[0].result;
      }
    } catch {
      // Fallback to server-side fetch
    }
  }

  try {
    const res = await fetch(API_URL, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        amazon_input: detectedAsin,
        profit_margin_percent: Number.isFinite(margin) ? margin : 20,
        override_title: pageData.title || null,
        override_price: pageData.price || null,
        override_image_url: pageData.imageUrl || null,
        override_in_stock: pageData.inStock,
      }),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.detail || "Import failed");

    const p = data.product;
    showStatus(`Imported ${p.asin} · eBay $${Number(p.ebay_price).toFixed(2)} (+$${Number(p.estimated_profit).toFixed(2)} profit)`);
  } catch (err) {
    showStatus(`Error: ${err.message}`, true);
  } finally {
    importBtn.disabled = false;
    importBtn.textContent = "Import & AI Optimize";
  }
});

initPopup();
