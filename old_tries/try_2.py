from __future__ import annotations

import csv
import hashlib
import json
import logging
import random
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlparse

from pydantic import BaseModel, Field, HttpUrl
from selenium import webdriver
from selenium.common.exceptions import (
    ElementClickInterceptedException,
    InvalidSessionIdException,
    StaleElementReferenceException,
    TimeoutException,
    WebDriverException,
)
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("uae_real_estate_scraper")

PHONE_REGEX = re.compile(
    r"(?:(?:\+|00)?971[\s\-()]*\d[\d\s\-()]{6,11}\d|\b0[2-9][\s\-()]*\d[\d\s\-()]{5,9}\d)"
)
PRICE_REGEX = re.compile(r"\b(?:AED|USD)\s*[\d,]+(?:\.\d+)?(?:\s*[KMB])?\b", re.IGNORECASE)
AREA_REGEX = re.compile(r"\b[\d,]+(?:\.\d+)?\s*(?:sq\.?\s*ft\.?|sqft|sqm|m²)\b", re.IGNORECASE)


class PropertyRecord(BaseModel):
    record_id: str
    url: HttpUrl
    domain: str
    title: str = ""
    phone_number: str = ""
    name: str = ""
    location: str = ""
    description: str = ""

    price: str = ""
    property_type: str = ""
    bedrooms: str = ""
    bathrooms: str = ""
    area: str = ""
    agency: str = ""
    reference_id: str = ""
    extra_fields_json: str = "{}"

    missing_core_fields: str = ""
    scraped_at: str


class ScraperConfig(BaseModel):
    headless: bool = True
    page_load_strategy: str = Field(default="eager", pattern="^(normal|eager|none)$")
    page_load_timeout_sec: float = 25.0
    wait_timeout_sec: float = 12.0
    min_delay_sec: float = 1.0
    max_delay_sec: float = 2.5
    max_retries: int = 2
    click_phone_reveals: bool = True
    save_raw_html: bool = True
    raw_html_dir: Path = Path("data/raw_html")
    output_csv: Path = Path("data/uae_properties.csv")


@dataclass(frozen=True)
class PortalSelectors:
    title: list[tuple[str, str]]
    phone: list[tuple[str, str]]
    phone_buttons: list[tuple[str, str]]
    name: list[tuple[str, str]]
    location: list[tuple[str, str]]
    description: list[tuple[str, str]]
    price: list[tuple[str, str]]
    agency: list[tuple[str, str]]


PORTAL_CONFIGS: dict[str, PortalSelectors] = {
    "bayut.com": PortalSelectors(
        title=[(By.TAG_NAME, "h1")],
        phone=[
            (By.CSS_SELECTOR, "a[href^='tel:']"),
            (By.CSS_SELECTOR, "[aria-label*='phone' i], [data-testid*='phone' i], [class*='phone' i]"),
        ],
        phone_buttons=[
            (By.XPATH, "//button[contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'phone') or contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'call')]"),
        ],
        name=[
            (By.CSS_SELECTOR, "[aria-label*='agent' i], [data-testid*='agent' i], [class*='agent-name' i], [class*='agent'] h2, [class*='agent'] h3"),
        ],
        location=[
            (By.CSS_SELECTOR, "[aria-label*='location' i], [data-testid*='location' i], [class*='breadcrumb' i], [class*='location' i]"),
        ],
        description=[
            (By.CSS_SELECTOR, "[aria-label*='description' i], [data-testid*='description' i], [class*='description' i]"),
        ],
        price=[
            (By.CSS_SELECTOR, "[aria-label*='price' i], [data-testid*='price' i], [class*='price' i]"),
        ],
        agency=[
            (By.CSS_SELECTOR, "[aria-label*='agency' i], [data-testid*='agency' i], [class*='agency' i]"),
        ],
    ),
    "propertyfinder.ae": PortalSelectors(
        title=[(By.TAG_NAME, "h1")],
        phone=[
            (By.CSS_SELECTOR, "a[href^='tel:']"),
            (By.CSS_SELECTOR, "[data-testid*='phone' i], [aria-label*='phone' i], [class*='phone' i]"),
        ],
        phone_buttons=[
            (By.XPATH, "//button[contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'call') or contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'phone')]"),
        ],
        name=[
            (By.CSS_SELECTOR, "[data-testid*='agent' i], [aria-label*='agent' i], [class*='agent' i]"),
        ],
        location=[
            (By.CSS_SELECTOR, "[data-testid*='location' i], [aria-label*='location' i], [class*='location' i]"),
        ],
        description=[
            (By.CSS_SELECTOR, "[data-testid*='description' i], [aria-label*='description' i], [class*='description' i]"),
        ],
        price=[
            (By.CSS_SELECTOR, "[data-testid*='price' i], [aria-label*='price' i], [class*='price' i]"),
        ],
        agency=[
            (By.CSS_SELECTOR, "[data-testid*='broker' i], [data-testid*='agency' i], [class*='broker' i]"),
        ],
    ),
    "propsearch.ae": PortalSelectors(
        title=[(By.TAG_NAME, "h1")],
        phone=[
            (By.CSS_SELECTOR, "a[href^='tel:']"),
            (By.CSS_SELECTOR, "[href*='wa.me'], [href*='whatsapp'], [class*='phone' i]"),
        ],
        phone_buttons=[
            (By.XPATH, "//button[contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'phone') or contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'call') or contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'show')]"),
        ],
        name=[
            (By.CSS_SELECTOR, "[class*='agent' i], [class*='broker' i], [class*='contact' i]"),
        ],
        location=[
            (By.CSS_SELECTOR, "[class*='location' i], [class*='area' i], [class*='community' i], [class*='breadcrumb' i]"),
        ],
        description=[
            (By.CSS_SELECTOR, "[class*='description' i], [class*='overview' i], [class*='about' i]"),
        ],
        price=[
            (By.CSS_SELECTOR, "[class*='price' i]"),
        ],
        agency=[
            (By.CSS_SELECTOR, "[class*='agency' i], [class*='company' i]"),
        ],
    ),
    "emirates.estate": PortalSelectors(
        title=[(By.TAG_NAME, "h1")],
        phone=[
            (By.CSS_SELECTOR, "a[href^='tel:']"),
            (By.CSS_SELECTOR, "[class*='phone' i], [class*='tel' i]"),
        ],
        phone_buttons=[
            (By.XPATH, "//button[contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'phone') or contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'call') or contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'show')]"),
        ],
        name=[
            (By.CSS_SELECTOR, "[class*='agent' i], [class*='author' i], [class*='contact' i]"),
        ],
        location=[
            (By.CSS_SELECTOR, "[class*='location' i], [class*='address' i], [class*='city' i]"),
        ],
        description=[
            (By.CSS_SELECTOR, "[class*='description' i], [class*='content' i], article"),
        ],
        price=[
            (By.CSS_SELECTOR, "[class*='price' i]"),
        ],
        agency=[
            (By.CSS_SELECTOR, "[class*='agency' i], [class*='broker' i]"),
        ],
    ),
    "dubizzle.com": PortalSelectors(
        title=[(By.TAG_NAME, "h1")],
        phone=[
            (By.CSS_SELECTOR, "a[href^='tel:']"),
            (By.CSS_SELECTOR, "[data-testid*='phone' i], [aria-label*='phone' i], [class*='phone' i]"),
        ],
        phone_buttons=[
            (By.XPATH, "//button[contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'phone') or contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'call') or contains(translate(., 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), 'show')]"),
        ],
        name=[
            (By.CSS_SELECTOR, "[data-testid*='seller' i], [data-testid*='agent' i], [data-testid*='user' i], [class*='seller' i]"),
        ],
        location=[
            (By.CSS_SELECTOR, "[data-testid*='location' i], [aria-label*='location' i], [class*='location' i]"),
        ],
        description=[
            (By.CSS_SELECTOR, "[data-testid*='description' i], [aria-label*='description' i], [class*='description' i]"),
        ],
        price=[
            (By.CSS_SELECTOR, "[data-testid*='price' i], [aria-label*='price' i], [class*='price' i]"),
        ],
        agency=[
            (By.CSS_SELECTOR, "[data-testid*='agency' i], [data-testid*='company' i], [class*='agency' i]"),
        ],
    ),
}


def clean_text(value: str | None) -> str:
    if not value:
        return ""
    return " ".join(value.replace("\u00a0", " ").replace("\u202f", " ").split()).strip()


def resolve_portal(url: str) -> str | None:
    host = (urlparse(url).netloc or "").lower().removeprefix("www.")
    for key in PORTAL_CONFIGS:
        if host == key or host.endswith(f".{key}"):
            return key
    return None


def build_driver(cfg: ScraperConfig) -> webdriver.Chrome:
    options = Options()
    options.page_load_strategy = cfg.page_load_strategy
    if cfg.headless:
        options.add_argument("--headless=new")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--disable-gpu")
    options.add_argument("--window-size=1920,1080")
    options.add_argument("--lang=en-US,en")
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    options.add_experimental_option("useAutomationExtension", False)
    options.add_experimental_option(
        "prefs",
        {
            "profile.managed_default_content_settings.images": 2,
            "profile.default_content_setting_values.notifications": 2,
        },
    )

    driver = webdriver.Chrome(options=options)
    driver.set_page_load_timeout(cfg.page_load_timeout_sec)
    driver.execute_cdp_cmd(
        "Page.addScriptToEvaluateOnNewDocument",
        {"source": "Object.defineProperty(navigator, 'webdriver', {get: () => undefined});"},
    )
    return driver


def wait_for_non_empty_body(driver: webdriver.Chrome, timeout_sec: float) -> None:
    def _ready(drv: webdriver.Chrome) -> bool:
        try:
            if drv.find_elements(By.TAG_NAME, "h1"):
                return True
            body_els = drv.find_elements(By.TAG_NAME, "body")
            if body_els and len((body_els[0].text or "").strip()) > 0:
                return True
            return False
        except StaleElementReferenceException:
            return False

    WebDriverWait(driver, timeout_sec).until(_ready)


def extract_json_ld(driver: webdriver.Chrome) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for script in driver.find_elements(By.CSS_SELECTOR, "script[type='application/ld+json']"):
        raw = clean_text(script.get_attribute("textContent"))
        if not raw:
            continue
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                items.extend([x for x in parsed if isinstance(x, dict)])
            elif isinstance(parsed, dict):
                items.append(parsed)
        except json.JSONDecodeError:
            continue
    return items


def extract_first_text(
    driver: webdriver.Chrome,
    locators: list[tuple[str, str]],
    max_len: int = 8000,
) -> str:
    for by, sel in locators:
        try:
            elements = driver.find_elements(by, sel)
        except (StaleElementReferenceException, WebDriverException):
            continue
        for el in elements:
            try:
                txt = clean_text(el.text or el.get_attribute("aria-label") or "")
                if txt and len(txt) <= max_len:
                    return txt
            except StaleElementReferenceException:
                continue
    return ""


def try_reveal_and_extract_phone(
    driver: webdriver.Chrome,
    cfg: ScraperConfig,
    selectors: PortalSelectors,
    body_text: str,
) -> str:
    for a_tag in driver.find_elements(By.CSS_SELECTOR, "a[href^='tel:']"):
        try:
            href = clean_text((a_tag.get_attribute("href") or "").replace("tel:", ""))
            if href:
                return href
        except StaleElementReferenceException:
            continue

    if cfg.click_phone_reveals:
        for by, sel in selectors.phone_buttons:
            try:
                btns = driver.find_elements(by, sel)
                for btn in btns[:2]:
                    try:
                        if btn.is_displayed() and btn.is_enabled():
                            driver.execute_script("arguments[0].scrollIntoView({block: 'center'});", btn)
                            btn.click()
                            time.sleep(0.3)
                            for a_tag in driver.find_elements(By.CSS_SELECTOR, "a[href^='tel:']"):
                                href = clean_text((a_tag.get_attribute("href") or "").replace("tel:", ""))
                                if href:
                                    return href
                            match = PHONE_REGEX.search(clean_text(btn.text))
                            if match:
                                return clean_text(match.group(0))
                    except (ElementClickInterceptedException, StaleElementReferenceException, WebDriverException):
                        continue
            except WebDriverException:
                continue

    candidate = extract_first_text(driver, selectors.phone, max_len=120)
    if candidate:
        match = PHONE_REGEX.search(candidate)
        if match:
            return clean_text(match.group(0))
        if any(ch.isdigit() for ch in candidate):
            return candidate

    match = PHONE_REGEX.search(body_text)
    return clean_text(match.group(0)) if match else ""


def extract_bonus_fields(
    driver: webdriver.Chrome,
    selectors: PortalSelectors,
    body_text: str,
    json_ld: list[dict[str, Any]],
) -> tuple[dict[str, str], dict[str, Any]]:
    price = extract_first_text(driver, selectors.price, max_len=80)
    if not price:
        p_match = PRICE_REGEX.search(body_text)
        price = clean_text(p_match.group(0)) if p_match else ""

    area_match = AREA_REGEX.search(body_text)
    area = clean_text(area_match.group(0)) if area_match else ""

    bed_match = re.search(r"\b(\d+)\s*(?:bed(?:room)?s?|br)\b", body_text, re.IGNORECASE)
    bedrooms = f"{bed_match.group(1)} BR" if bed_match else ""

    bath_match = re.search(r"\b(\d+)\s*(?:bath(?:room)?s?|ba)\b", body_text, re.IGNORECASE)
    bathrooms = f"{bath_match.group(1)} BA" if bath_match else ""

    ref_match = re.search(
        r"\b(?:ref(?:erence)?\s*(?:no\.?|#|id)?[:\s-]*)([A-Za-z0-9_-]{4,24})\b",
        body_text,
        re.IGNORECASE,
    )
    reference_id = clean_text(ref_match.group(1)) if ref_match else ""

    agency = extract_first_text(driver, selectors.agency, max_len=150)

    meta_tags: dict[str, str] = {}
    for m in driver.find_elements(By.TAG_NAME, "meta"):
        try:
            name_attr = clean_text(m.get_attribute("name") or m.get_attribute("property") or "")
            content_attr = clean_text(m.get_attribute("content") or "")
            if name_attr and content_attr and name_attr.lower() in {
                "description",
                "og:title",
                "og:description",
                "keywords",
            }:
                meta_tags[name_attr] = content_attr
        except StaleElementReferenceException:
            continue

    bonus = {
        "price": price,
        "property_type": "",
        "bedrooms": bedrooms,
        "bathrooms": bathrooms,
        "area": area,
        "agency": agency,
        "reference_id": reference_id,
    }
    extra = {
        "json_ld_count": len(json_ld),
        "meta_tags": meta_tags,
    }
    return bonus, extra


def scrape_single_url(
    driver: webdriver.Chrome,
    url: str,
    record_id: str,
    cfg: ScraperConfig,
) -> PropertyRecord | None:
    domain = resolve_portal(url)
    if not domain:
        logger.warning("Unsupported domain for URL: %s", url)
        return None

    selectors = PORTAL_CONFIGS[domain]
    driver.get(url)
    wait_for_non_empty_body(driver, cfg.wait_timeout_sec)
    time.sleep(0.5)

    logger.info(
        "Loaded domain=%s title=%r current_url=%s",
        domain,
        driver.title,
        driver.current_url,
    )

    if cfg.save_raw_html:
        cfg.raw_html_dir.mkdir(parents=True, exist_ok=True)
        (cfg.raw_html_dir / f"{domain}_{record_id}.html").write_text(
            driver.page_source, encoding="utf-8"
        )

    body_text = clean_text(driver.find_element(By.TAG_NAME, "body").text)
    json_ld = extract_json_ld(driver)

    title = extract_first_text(driver, selectors.title, max_len=300)
    if not title:
        for obj in json_ld:
            if isinstance(obj.get("name"), str) and clean_text(obj["name"]):
                title = clean_text(obj["name"])
                break

    name = extract_first_text(driver, selectors.name, max_len=150)
    location = extract_first_text(driver, selectors.location, max_len=250)
    description = extract_first_text(driver, selectors.description, max_len=12000)
    if not description:
        for m in driver.find_elements(
            By.CSS_SELECTOR, "meta[name='description'], meta[property='og:description']"
        ):
            try:
                c = clean_text(m.get_attribute("content"))
                if c:
                    description = c
                    break
            except StaleElementReferenceException:
                continue

    phone_number = try_reveal_and_extract_phone(driver, cfg, selectors, body_text)
    bonus, extra = extract_bonus_fields(driver, selectors, body_text, json_ld)

    core_map = {
        "title": title,
        "phone_number": phone_number,
        "name": name,
        "location": location,
        "description": description,
    }
    missing_core = [k for k, v in core_map.items() if not v]

    return PropertyRecord(
        record_id=record_id,
        url=url,
        domain=domain,
        title=title,
        phone_number=phone_number,
        name=name,
        location=location,
        description=description,
        price=bonus["price"],
        property_type=bonus["property_type"],
        bedrooms=bonus["bedrooms"],
        bathrooms=bonus["bathrooms"],
        area=bonus["area"],
        agency=bonus["agency"],
        reference_id=bonus["reference_id"],
        extra_fields_json=json.dumps(extra, ensure_ascii=False),
        missing_core_fields=",".join(missing_core),
        scraped_at=datetime.now(timezone.utc).isoformat(),
    )


def load_seen_ids(csv_path: Path) -> set[str]:
    if not csv_path.exists():
        return set()
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        return {
            row["record_id"]
            for row in csv.DictReader(f)
            if clean_text(row.get("record_id"))
        }


def append_record(csv_path: Path, record: PropertyRecord) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    exists = csv_path.exists()
    fieldnames = list(PropertyRecord.model_fields.keys())
    with csv_path.open("a", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, quoting=csv.QUOTE_ALL)
        if not exists:
            writer.writeheader()
        writer.writerow(record.model_dump(mode="json"))


def run_pipeline(urls: Iterable[str], cfg: ScraperConfig) -> None:
    seen_ids = load_seen_ids(cfg.output_csv)
    driver = build_driver(cfg)
    stats = {"saved": 0, "skipped": 0, "failed": 0, "restarts": 0}

    try:
        for raw_url in urls:
            url = raw_url.strip()
            if not url:
                continue

            record_id = hashlib.sha256(url.encode("utf-8")).hexdigest()[:16]
            if record_id in seen_ids:
                stats["skipped"] += 1
                continue

            saved = False
            for attempt in range(1, cfg.max_retries + 2):
                try:
                    record = scrape_single_url(driver, url, record_id, cfg)
                    if record is None:
                        break

                    append_record(cfg.output_csv, record)
                    seen_ids.add(record_id)
                    stats["saved"] += 1
                    saved = True

                    if record.missing_core_fields:
                        logger.warning(
                            "[PARTIAL] %s (%s) missing: %s",
                            record.domain,
                            url,
                            record.missing_core_fields,
                        )
                    else:
                        logger.info("[OK] %s -> %s", record.domain, record.title[:60])
                    break

                except StaleElementReferenceException:
                    logger.warning(
                        "Stale element on attempt %d for %s; retrying without browser restart",
                        attempt,
                        url,
                    )
                    if attempt <= cfg.max_retries:
                        time.sleep(1.0)

                except TimeoutException as exc:
                    logger.warning(
                        "Timeout on attempt %d for %s (url=%s, title=%r): %s",
                        attempt,
                        url,
                        driver.current_url,
                        driver.title,
                        exc.__class__.__name__,
                    )
                    if attempt <= cfg.max_retries:
                        time.sleep(min(2**attempt, 8))

                except WebDriverException as exc:
                    logger.warning(
                        "WebDriverException on attempt %d for %s: %s",
                        attempt,
                        url,
                        exc.__class__.__name__,
                    )
                    if isinstance(exc, InvalidSessionIdException) or "disconnected" in str(exc).lower():
                        try:
                            driver.quit()
                        except Exception:
                            pass
                        driver = build_driver(cfg)
                        stats["restarts"] += 1
                    if attempt <= cfg.max_retries:
                        time.sleep(min(2**attempt, 8))

            if not saved and resolve_portal(url) is not None:
                stats["failed"] += 1
                logger.error("[FAIL] %s", url)

            time.sleep(random.uniform(cfg.min_delay_sec, cfg.max_delay_sec))
    finally:
        try:
            driver.quit()
        except Exception:
            pass
        logger.info("Pipeline complete | stats=%s", stats)


if __name__ == "__main__":
    sample_listing_urls = [
        "https://www.bayut.com/",
        "https://www.propertyfinder.ae/",
        "https://propsearch.ae/",
        "https://emirates.estate/",
        "https://dubai.dubizzle.com/en/property-for-sale/residential/",
    ]
    run_pipeline(
        sample_listing_urls,
        ScraperConfig(
            headless=False,
            output_csv=Path("data/uae_properties_v3.csv"),
        ),
    )