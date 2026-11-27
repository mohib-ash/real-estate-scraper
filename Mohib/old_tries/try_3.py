from __future__ import annotations

import argparse
import asyncio
import csv
import hashlib
import json
import logging
import random
import re
import sqlite3
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
from bs4 import BeautifulSoup
from playwright.async_api import Browser, BrowserContext, Page, Playwright, async_playwright
from pydantic import BaseModel, Field, HttpUrl
from tenacity import AsyncRetrying, retry_if_exception_type, stop_after_attempt, wait_exponential

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("prod_uae_scraper")

PHONE_REGEX = re.compile(
    r"(?:(?:\+|00)?971[\s\-()]*\d[\d\s\-()]{6,11}\d|\b0[2-9][\s\-()]*\d[\d\s\-()]{5,9}\d)"
)
PRICE_REGEX = re.compile(r"\b(?:AED|USD)\s*[\d,]+(?:\.\d+)?(?:\s*[KMB])?\b", re.IGNORECASE)
AREA_REGEX = re.compile(r"\b[\d,]+(?:\.\d+)?\s*(?:sq\.?\s*ft\.?|sqft|sqm|m²)\b", re.IGNORECASE)

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
]


class RetryableFetchError(Exception):
    pass


class PropertyDatasetRow(BaseModel):
    # Core 5 required fields
    record_id: str
    url: HttpUrl
    domain: str
    title: str = ""
    phone_number: str = ""
    name: str = ""
    location: str = ""
    description: str = ""

    # Bonus fields for ontology / ML richness
    price: str = ""
    bedrooms: str = ""
    bathrooms: str = ""
    area: str = ""
    agency: str = ""
    reference_id: str = ""
    extra_json: str = "{}"

    # Operational metadata
    fetch_engine: str = "http"
    missing_core_fields: str = ""
    scraped_at: str


@dataclass(frozen=True)
class DomainProfile:
    title_selectors: list[str]
    name_selectors: list[str]
    location_selectors: list[str]
    description_selectors: list[str]
    phone_selectors: list[str]
    phone_reveal_selectors: list[str]
    price_selectors: list[str] = field(default_factory=list)
    agency_selectors: list[str] = field(default_factory=list)
    force_browser: bool = False


DOMAIN_PROFILES: dict[str, DomainProfile] = {
    "bayut.com": DomainProfile(
        title_selectors=["h1"],
        name_selectors=["[aria-label*='agent' i]", "[data-testid*='agent' i]", "[class*='agent-name' i]"],
        location_selectors=["[aria-label*='location' i]", "[data-testid*='location' i]", "[aria-label*='breadcrumb' i]"],
        description_selectors=["[aria-label*='description' i]", "[data-testid*='description' i]", "[class*='description' i]"],
        phone_selectors=["a[href^='tel:']", "[aria-label*='phone' i]", "[data-testid*='phone' i]"],
        phone_reveal_selectors=["button:has-text('Phone')", "button:has-text('Call')", "[aria-label*='phone' i]"],
        price_selectors=["[aria-label*='price' i]", "[data-testid*='price' i]"],
        agency_selectors=["[aria-label*='agency' i]", "[data-testid*='agency' i]"],
        force_browser=True,
    ),
    "propertyfinder.ae": DomainProfile(
        title_selectors=["h1"],
        name_selectors=["[data-testid*='agent' i]", "[aria-label*='agent' i]", "[class*='agent' i]"],
        location_selectors=["[data-testid*='location' i]", "[aria-label*='location' i]", "[class*='location' i]"],
        description_selectors=["[data-testid*='description' i]", "[aria-label*='description' i]", "[class*='description' i]"],
        phone_selectors=["a[href^='tel:']", "[data-testid*='phone' i]", "[aria-label*='phone' i]"],
        phone_reveal_selectors=["button:has-text('Call')", "button:has-text('Phone')", "[data-testid*='phone' i]"],
        price_selectors=["[data-testid*='price' i]", "[class*='price' i]"],
        agency_selectors=["[data-testid*='broker' i]", "[data-testid*='agency' i]"],
        force_browser=True,
    ),
    "propsearch.ae": DomainProfile(
        title_selectors=["h1"],
        name_selectors=["[class*='agent' i]", "[class*='broker' i]", "[class*='contact' i]"],
        location_selectors=["[class*='location' i]", "[class*='area' i]", "[class*='community' i]"],
        description_selectors=["[class*='description' i]", "[class*='overview' i]", "article"],
        phone_selectors=["a[href^='tel:']", "a[href*='wa.me']", "[class*='phone' i]"],
        phone_reveal_selectors=["button:has-text('Phone')", "button:has-text('Call')", "button:has-text('Show')"],
        price_selectors=["[class*='price' i]"],
        agency_selectors=["[class*='agency' i]", "[class*='company' i]"],
        force_browser=False,
    ),
    "emirates.estate": DomainProfile(
        title_selectors=["h1"],
        name_selectors=["[class*='agent' i]", "[class*='author' i]", "[class*='contact' i]"],
        location_selectors=["[class*='location' i]", "[class*='address' i]", "[class*='city' i]"],
        description_selectors=["[class*='description' i]", "[class*='content' i]", "article"],
        phone_selectors=["a[href^='tel:']", "[class*='phone' i]", "[class*='tel' i]"],
        phone_reveal_selectors=["button:has-text('Phone')", "button:has-text('Call')", "button:has-text('Show')"],
        price_selectors=["[class*='price' i]"],
        agency_selectors=["[class*='agency' i]", "[class*='broker' i]"],
        force_browser=False,
    ),
    "dubizzle.com": DomainProfile(
        title_selectors=["h1"],
        name_selectors=["[data-testid*='seller' i]", "[data-testid*='agent' i]", "[class*='seller' i]"],
        location_selectors=["[data-testid*='location' i]", "[aria-label*='location' i]", "[class*='location' i]"],
        description_selectors=["[data-testid*='description' i]", "[aria-label*='description' i]", "[class*='description' i]"],
        phone_selectors=["a[href^='tel:']", "[data-testid*='phone' i]", "[class*='phone' i]"],
        phone_reveal_selectors=["button:has-text('Phone')", "button:has-text('Call')", "button:has-text('Show')"],
        price_selectors=["[data-testid*='price' i]", "[class*='price' i]"],
        agency_selectors=["[data-testid*='agency' i]", "[data-testid*='company' i]"],
        force_browser=True,
    ),
}


class PipelineConfig(BaseModel):
    headless: bool = True
    concurrency: int = 3
    min_delay_sec: float = 0.8
    max_delay_sec: float = 2.0
    http_timeout_sec: float = 15.0
    browser_timeout_ms: int = 20000
    max_attempts: int = 3
    save_raw_html: bool = True
    raw_html_dir: Path = Path("data/raw_html")
    output_csv: Path = Path("data/ontology_properties.csv")
    state_db: Path = Path("data/scraper_state.sqlite3")


class CheckpointStore:
    def __init__(self, db_path: Path) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(db_path))
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS url_state (
                record_id TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                domain TEXT NOT NULL,
                status TEXT NOT NULL,
                missing_core TEXT DEFAULT '',
                updated_at TEXT NOT NULL
            )
            """
        )
        self.conn.commit()

    def is_done(self, record_id: str) -> bool:
        cur = self.conn.execute(
            "SELECT status FROM url_state WHERE record_id = ? AND status = 'done'",
            (record_id,),
        )
        return cur.fetchone() is not None

    def mark(self, record_id: str, url: str, domain: str, status: str, missing_core: str = "") -> None:
        self.conn.execute(
            """
            INSERT INTO url_state (record_id, url, domain, status, missing_core, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(record_id) DO UPDATE SET
                status = excluded.status,
                missing_core = excluded.missing_core,
                updated_at = excluded.updated_at
            """,
            (record_id, url, domain, status, missing_core, datetime.now(timezone.utc).isoformat()),
        )
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()


def clean_text(raw: str | None) -> str:
    if not raw:
        return ""
    return " ".join(raw.replace("\u00a0", " ").replace("\u202f", " ").split()).strip()


def resolve_domain(url: str) -> str | None:
    host = (urlparse(url).netloc or "").lower().removeprefix("www.")
    for key in DOMAIN_PROFILES:
        if host == key or host.endswith(f".{key}"):
            return key
    return None


def make_record_id(url: str) -> str:
    return hashlib.sha256(url.strip().encode("utf-8")).hexdigest()[:16]


def parse_json_ld(soup: BeautifulSoup) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for tag in soup.select("script[type='application/ld+json']"):
        raw = clean_text(tag.string or tag.get_text())
        if not raw:
            continue
        try:
            data = json.loads(raw)
            if isinstance(data, list):
                records.extend([item for item in data if isinstance(item, dict)])
            elif isinstance(data, dict):
                records.append(data)
        except json.JSONDecodeError:
            continue
    return records


def first_css_text(soup: BeautifulSoup, selectors: list[str], max_len: int = 10000) -> str:
    for sel in selectors:
        try:
            for el in soup.select(sel):
                txt = clean_text(el.get_text(" ", strip=True) or el.get("aria-label") or "")
                if txt and len(txt) <= max_len:
                    return txt
        except Exception:
            continue
    return ""


def extract_phone_from_soup(soup: BeautifulSoup, profile: DomainProfile, full_text: str) -> str:
    for tel_el in soup.select("a[href^='tel:']"):
        href_val = clean_text((tel_el.get("href") or "").replace("tel:", ""))
        if href_val:
            return href_val

    candidate = first_css_text(soup, profile.phone_selectors, max_len=140)
    if candidate:
        m = PHONE_REGEX.search(candidate)
        if m:
            return clean_text(m.group(0))
        if any(c.isdigit() for c in candidate):
            return candidate

    m = PHONE_REGEX.search(full_text)
    return clean_text(m.group(0)) if m else ""


def extract_record_from_html(
    html: str,
    url: str,
    domain: str,
    record_id: str,
    fetch_engine: str,
) -> PropertyDatasetRow:
    soup = BeautifulSoup(html, "lxml")
    body_text = clean_text(soup.body.get_text(" ", strip=True) if soup.body else soup.get_text(" ", strip=True))
    json_ld = parse_json_ld(soup)
    profile = DOMAIN_PROFILES[domain]

    # 1. Core fields: title, phone_number, name, location, description
    title = first_css_text(soup, profile.title_selectors, max_len=300)
    if not title:
        for obj in json_ld:
            if isinstance(obj.get("name"), str) and clean_text(obj["name"]):
                title = clean_text(obj["name"])
                break
    if not title and soup.title:
        title = clean_text(soup.title.string)

    name = first_css_text(soup, profile.name_selectors, max_len=160)
    if not name:
        for obj in json_ld:
            author = obj.get("author") or obj.get("provider")
            if isinstance(author, dict) and isinstance(author.get("name"), str):
                name = clean_text(author["name"])
                break

    location = first_css_text(soup, profile.location_selectors, max_len=300)
    if not location:
        for obj in json_ld:
            addr = obj.get("address")
            if isinstance(addr, dict):
                parts = [clean_text(str(addr.get(k, ""))) for k in ("addressLocality", "addressRegion", "streetAddress")]
                joined = ", ".join([p for p in parts if p])
                if joined:
                    location = joined
                    break

    description = first_css_text(soup, profile.description_selectors, max_len=15000)
    if not description:
        for obj in json_ld:
            if isinstance(obj.get("description"), str) and clean_text(obj["description"]):
                description = clean_text(obj["description"])
                break
    if not description:
        meta_desc = soup.find("meta", attrs={"name": re.compile("^description$", re.I)}) or soup.find(
            "meta", attrs={"property": re.compile("^og:description$", re.I)}
        )
        if meta_desc and meta_desc.get("content"):
            description = clean_text(str(meta_desc["content"]))

    phone_number = extract_phone_from_soup(soup, profile, body_text)

    # 2. Bonus fields
    price = first_css_text(soup, profile.price_selectors, max_len=80)
    if not price:
        pm = PRICE_REGEX.search(body_text)
        price = clean_text(pm.group(0)) if pm else ""

    area_m = AREA_REGEX.search(body_text)
    area = clean_text(area_m.group(0)) if area_m else ""

    bed_m = re.search(r"\b(\d+)\s*(?:bed(?:room)?s?|br)\b", body_text, re.IGNORECASE)
    bedrooms = f"{bed_m.group(1)} BR" if bed_m else ""

    bath_m = re.search(r"\b(\d+)\s*(?:bath(?:room)?s?|ba)\b", body_text, re.IGNORECASE)
    bathrooms = f"{bath_m.group(1)} BA" if bath_m else ""

    ref_m = re.search(
        r"\b(?:ref(?:erence)?\s*(?:no\.?|#|id)?[:\s-]*)([A-Za-z0-9_-]{4,24})\b",
        body_text,
        re.IGNORECASE,
    )
    reference_id = clean_text(ref_m.group(1)) if ref_m else ""
    agency = first_css_text(soup, profile.agency_selectors, max_len=160)

    core_fields = {
        "title": title,
        "phone_number": phone_number,
        "name": name,
        "location": location,
        "description": description,
    }
    missing_core = [k for k, v in core_fields.items() if not v]

    extra = {
        "json_ld_types": [str(x.get("@type")) for x in json_ld if x.get("@type")],
        "text_length": len(body_text),
    }

    return PropertyDatasetRow(
        record_id=record_id,
        url=url,
        domain=domain,
        title=title,
        phone_number=phone_number,
        name=name,
        location=location,
        description=description,
        price=price,
        bedrooms=bedrooms,
        bathrooms=bathrooms,
        area=area,
        agency=agency,
        reference_id=reference_id,
        extra_json=json.dumps(extra, ensure_ascii=False),
        fetch_engine=fetch_engine,
        missing_core_fields=",".join(missing_core),
        scraped_at=datetime.now(timezone.utc).isoformat(),
    )


async def fetch_via_http(client: httpx.AsyncClient, url: str) -> str:
    async for attempt in AsyncRetrying(
        reraise=True,
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=8),
        retry=retry_if_exception_type((httpx.RequestError, RetryableFetchError)),
    ):
        with attempt:
            resp = await client.get(url)
            if resp.status_code == 429 or resp.status_code >= 500:
                raise RetryableFetchError(f"HTTP {resp.status_code}")
            resp.raise_for_status()
            return resp.text
    raise RuntimeError("Unreachable")


async def fetch_via_playwright(
    context: BrowserContext,
    url: str,
    domain: str,
    timeout_ms: int,
) -> str:
    page: Page = await context.new_page()
    page.set_default_timeout(timeout_ms)
    try:
        await page.goto(url, wait_until="domcontentloaded")
        try:
            await page.wait_for_selector("h1, body", timeout=min(timeout_ms, 8000))
        except Exception:
            pass
        await page.wait_for_timeout(700)

        profile = DOMAIN_PROFILES[domain]
        # Attempt clicking phone/call reveal controls if no tel: link is already present
        existing_tel = await page.locator("a[href^='tel:']").count()
        if existing_tel == 0:
            for sel in profile.phone_reveal_selectors:
                try:
                    loc = page.locator(sel).first
                    if await loc.is_visible(timeout=1200):
                        await loc.scroll_into_view_if_needed(timeout=1500)
                        await loc.click(timeout=2000)
                        await page.wait_for_timeout(500)
                        break
                except Exception:
                    continue

        return await page.content()
    finally:
        await page.close()


def append_csv_row(csv_path: Path, row: PropertyDatasetRow, csv_lock: asyncio.Lock | None = None) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    file_exists = csv_path.exists()
    fieldnames = list(PropertyDatasetRow.model_fields.keys())
    with csv_path.open("a", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, quoting=csv.QUOTE_ALL)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row.model_dump(mode="json"))


async def process_url(
    url: str,
    cfg: PipelineConfig,
    http_client: httpx.AsyncClient,
    browser_context: BrowserContext,
    store: CheckpointStore,
    csv_lock: asyncio.Lock,
    semaphore: asyncio.Semaphore,
    stats: dict[str, int],
) -> None:
    clean_url = url.strip()
    if not clean_url:
        return

    domain = resolve_domain(clean_url)
    if not domain:
        logger.warning("Skipping unsupported domain: %s", clean_url)
        return

    record_id = make_record_id(clean_url)
    if store.is_done(record_id):
        stats["skipped"] += 1
        return

    async with semaphore:
        await asyncio.sleep(random.uniform(cfg.min_delay_sec, cfg.max_delay_sec))
        profile = DOMAIN_PROFILES[domain]
        html = ""
        engine_used = "http"

        try:
            if not profile.force_browser:
                try:
                    html = await fetch_via_http(http_client, clean_url)
                    # Escalate to browser if response looks like a JS shell or empty body
                    if len(clean_text(BeautifulSoup(html, "lxml").get_text(" ", strip=True))) < 120:
                        logger.info("Short HTTP body on %s; escalating to Playwright", clean_url)
                        html = await fetch_via_playwright(
                            browser_context, clean_url, domain, cfg.browser_timeout_ms
                        )
                        engine_used = "playwright"
                except Exception as http_exc:
                    logger.warning("HTTP fetch failed for %s (%s); falling back to Playwright", clean_url, http_exc)
                    html = await fetch_via_playwright(
                        browser_context, clean_url, domain, cfg.browser_timeout_ms
                    )
                    engine_used = "playwright"
            else:
                html = await fetch_via_playwright(
                    browser_context, clean_url, domain, cfg.browser_timeout_ms
                )
                engine_used = "playwright"

            if cfg.save_raw_html and html:
                cfg.raw_html_dir.mkdir(parents=True, exist_ok=True)
                (cfg.raw_html_dir / f"{domain}_{record_id}.html").write_text(html, encoding="utf-8")

            row = extract_record_from_html(
                html=html,
                url=clean_url,
                domain=domain,
                record_id=record_id,
                fetch_engine=engine_used,
            )

            async with csv_lock:
                append_csv_row(cfg.output_csv, row)
                store.mark(
                    record_id=record_id,
                    url=clean_url,
                    domain=domain,
                    status="done",
                    missing_core=row.missing_core_fields,
                )

            stats["saved"] += 1
            if row.missing_core_fields:
                stats["partial"] += 1
                logger.warning(
                    "[PARTIAL:%s] %s missing=[%s] title=%r",
                    engine_used,
                    domain,
                    row.missing_core_fields,
                    row.title[:50],
                )
            else:
                logger.info("[OK:%s] %s -> %s", engine_used, domain, row.title[:60])

        except Exception as exc:
            stats["failed"] += 1
            async with csv_lock:
                store.mark(record_id=record_id, url=clean_url, domain=domain, status="failed")
            logger.error("[FAIL] %s (%s): %s", clean_url, domain, exc)


async def run_scraper(urls: list[str], cfg: PipelineConfig) -> None:
    store = CheckpointStore(cfg.state_db)
    csv_lock = asyncio.Lock()
    semaphore = asyncio.Semaphore(cfg.concurrency)
    stats = {"saved": 0, "partial": 0, "skipped": 0, "failed": 0}

    headers = {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }

    playwright_ctx: Playwright
    browser: Browser
    async with (
        async_playwright() as playwright_ctx,
        httpx.AsyncClient(headers=headers, timeout=cfg.http_timeout_sec, follow_redirects=True) as http_client,
    ):
        browser = await playwright_ctx.chromium.launch(
            headless=cfg.headless,
            args=["--no-sandbox", "--disable-dev-shm-usage"],
        )
        context: BrowserContext = await browser.new_context(
            user_agent=random.choice(USER_AGENTS),
            viewport={"width": 1440, "height": 900},
            locale="en-US",
        )
        try:
            tasks = [
                process_url(
                    url=u,
                    cfg=cfg,
                    http_client=http_client,
                    browser_context=context,
                    store=store,
                    csv_lock=csv_lock,
                    semaphore=semaphore,
                    stats=stats,
                )
                for u in urls
            ]
            await asyncio.gather(*tasks)
        finally:
            await context.close()
            await browser.close()
            store.close()
            logger.info("Scraper finished | stats=%s", stats)


def load_urls_from_file(path: Path) -> list[str]:
    return [line.strip() for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def main() -> None:
    parser = argparse.ArgumentParser(description="Production UAE Real Estate Scraper")
    parser.add_argument("--urls-file", type=Path, help="Text file containing one listing URL per line")
    parser.add_argument("--output-csv", type=Path, default=Path("data/ontology_properties.csv"))
    parser.add_argument("--headless", action="store_true", default=True)
    parser.add_argument("--no-headless", action="store_false", dest="headless")
    parser.add_argument("--concurrency", type=int, default=2)
    args = parser.parse_args()

    if args.urls_file:
        urls = load_urls_from_file(args.urls_file)
    else:
        # Replace with actual individual listing URLs for testing
        urls = [
            "https://propsearch.ae/",
            "https://emirates.estate/",
        ]

    cfg = PipelineConfig(
        headless=args.headless,
        concurrency=args.concurrency,
        output_csv=args.output_csv,
    )
    start = time.perf_counter()
    asyncio.run(run_scraper(urls, cfg))
    logger.info("Total wall time: %.2fs", time.perf_counter() - start)


if __name__ == "__main__":
    main()