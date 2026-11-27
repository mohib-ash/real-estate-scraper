from __future__ import annotations

import argparse
import asyncio
import csv
import hashlib
import ipaddress
import json
import logging
import os
import random
import re
import socket
import sqlite3
import tempfile
import threading
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal, Optional
from typing_extensions import override
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

import phonenumbers
from bs4 import BeautifulSoup, Tag
from crawlee import ConcurrencySettings
from crawlee.browsers import BrowserPool, PlaywrightBrowserController, PlaywrightBrowserPlugin
from crawlee.crawlers import PlaywrightCrawler, PlaywrightCrawlingContext
from crawlee.proxy_configuration import ProxyConfiguration
from crawlee.storage_clients import MemoryStorageClient
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, HttpUrl

try:
    from camoufox.async_api import AsyncNewBrowser
except ImportError:  # pragma: no cover
    from camoufox import AsyncNewBrowser  # type: ignore

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("uae_scraper_v5_14_diag")

ALLOWED_DOMAINS: tuple[str, ...] = (
    "bayut.com",
    "propertyfinder.ae",
    "propsearch.ae",
    "emirates.estate",
    "dubizzle.com",
)

TRACKING_PARAMS = {
    "utm_source",
    "utm_medium",
    "utm_campaign",
    "utm_term",
    "utm_content",
    "fbclid",
    "gclid",
    "ref",
    "source",
}

MAX_DESIRED_CONCURRENCY = 20
DEFAULT_DB_PATH = Path("data/uae_properties_v5_14.sqlite3")
DEFAULT_CSV_PATH = Path("data/uae_properties_v5_14.csv")

PRICE_REGEX = re.compile(
    r"(?:\b(?:AED|USD)\s*[\d,]+(?:\.\d+)?(?:\s*[KMB])?\b|\b[\d,]+(?:\.\d+)?(?:\s*[KMB])?\s*(?:AED|USD)\b)",
    re.IGNORECASE,
)
AREA_REGEX = re.compile(r"\b[\d,]+(?:\.\d+)?\s*(?:sq\.?\s*ft\.?|sqft|sqm|m²)\b", re.IGNORECASE)

# Intentionally conservative until diagnostic logs confirm actual portal detail URL shapes.
PROPERTY_LINK_PATTERNS: dict[str, re.Pattern[str]] = {
    "dubizzle.com": re.compile(r"^/properties/[^/?#]+/?$", re.IGNORECASE),
    "bayut.com": re.compile(r"^/property/[^/?#]+\.html$", re.IGNORECASE),
    "propertyfinder.ae": re.compile(r"^/en/[^?#]+-\d+\.html$", re.IGNORECASE),
    "propsearch.ae": re.compile(r"^/(?:properties|property)/[^/?#]+/?$", re.IGNORECASE),
    "emirates.estate": re.compile(r"^/[^?#]+-\d+/?$", re.IGNORECASE),
}

ObservationStatus = Literal[
    "complete",
    "partial",
    "failed",
    "blocked",
    "redirected_home",
    "cross_portal_redirect",
]
ALLOWED_OBSERVATION_STATUSES: set[str] = {
    "complete",
    "partial",
    "failed",
    "blocked",
    "redirected_home",
    "cross_portal_redirect",
    "discovery",
}

JobStatus = Literal["running", "completed", "failed", "interrupted"]
ALLOWED_JOB_STATUSES: set[str] = {"running", "completed", "failed", "interrupted"}

PRESERVE_EXISTING_STATUSES: set[str] = {
    "failed",
    "blocked",
    "redirected_home",
    "cross_portal_redirect",
}

EXPECTED_RECORD_COLUMNS: dict[str, str] = {
    "record_id": "TEXT",
    "last_observation_id": "TEXT",
    "canonical_url": "TEXT",
    "source_url": "TEXT",
    "final_url": "TEXT",
    "domain": "TEXT",
    "status": "TEXT",
    "attempts": "INTEGER",
    "record_updates": "INTEGER",
    "next_retry_at": "TEXT",
    "title": "TEXT",
    "phone_number": "TEXT",
    "name": "TEXT",
    "location": "TEXT",
    "description": "TEXT",
    "agent_phone": "TEXT",
    "agency_phone": "TEXT",
    "contact_phone": "TEXT",
    "unknown_contact_phone": "TEXT",
    "last_known_phone": "TEXT",
    "last_known_price": "TEXT",
    "price": "TEXT",
    "bedrooms": "TEXT",
    "bathrooms": "TEXT",
    "area": "TEXT",
    "agency": "TEXT",
    "reference_id": "TEXT",
    "missing_core_json": "TEXT",
    "provenance_json": "TEXT",
    "extra_json": "TEXT",
    "error_type": "TEXT",
    "error_reason": "TEXT",
    "last_attempt_at": "TEXT",
    "last_processed_at": "TEXT",
    "last_complete_at": "TEXT",
    "last_error_at": "TEXT",
    "created_at": "TEXT",
    "updated_at": "TEXT",
}

EXPECTED_OBSERVATION_COLUMNS: dict[str, str] = {
    "observation_id": "TEXT",
    "job_id": "TEXT",
    "record_id": "TEXT",
    "canonical_url": "TEXT",
    "source_url": "TEXT",
    "final_url": "TEXT",
    "domain": "TEXT",
    "attempt_number": "INTEGER",
    "observed_status": "TEXT",
    "title": "TEXT",
    "phone_number": "TEXT",
    "name": "TEXT",
    "location": "TEXT",
    "description": "TEXT",
    "agent_phone": "TEXT",
    "agency_phone": "TEXT",
    "contact_phone": "TEXT",
    "unknown_contact_phone": "TEXT",
    "price": "TEXT",
    "bedrooms": "TEXT",
    "bathrooms": "TEXT",
    "area": "TEXT",
    "agency": "TEXT",
    "reference_id": "TEXT",
    "missing_core_json": "TEXT",
    "provenance_json": "TEXT",
    "extra_json": "TEXT",
    "error_type": "TEXT",
    "error_reason": "TEXT",
    "duration_ms": "INTEGER",
    "observed_at": "TEXT",
}

EXPECTED_JOB_COLUMNS: dict[str, str] = {
    "job_id": "TEXT",
    "status": "TEXT",
    "submitted_urls": "INTEGER",
    "eligible_requests": "INTEGER",
    "scheduled_requests": "INTEGER",
    "max_requests_limit": "INTEGER",
    "handler_invocations": "INTEGER",
    "unique_urls_handled": "INTEGER",
    "complete_count": "INTEGER",
    "partial_count": "INTEGER",
    "failed_count": "INTEGER",
    "blocked_count": "INTEGER",
    "redirected_home_count": "INTEGER",
    "cross_portal_redirect_count": "INTEGER",
    "duration_ms": "INTEGER",
    "error_type": "TEXT",
    "error_reason": "TEXT",
    "started_at": "TEXT",
    "completed_at": "TEXT",
}


class PropertyRecord(BaseModel):
    record_id: str
    canonical_url: str
    source_url: str
    final_url: Optional[str] = None
    domain: str
    status: ObservationStatus = "partial"

    # Core 5 fields
    title: Optional[str] = None
    phone_number: Optional[str] = None
    name: Optional[str] = None
    location: Optional[str] = None
    description: Optional[str] = None

    # Granular contact & bonus fields
    agent_phone: Optional[str] = None
    agency_phone: Optional[str] = None
    contact_phone: Optional[str] = None
    unknown_contact_phone: Optional[str] = None
    price: Optional[str] = None
    bedrooms: Optional[str] = None
    bathrooms: Optional[str] = None
    area: Optional[str] = None
    agency: Optional[str] = None
    reference_id: Optional[str] = None

    missing_core_fields: list[str] = Field(default_factory=list)
    provenance: dict[str, dict[str, str]] = Field(default_factory=dict)
    extra: dict[str, Any] = Field(default_factory=dict)
    error_type: Optional[str] = None
    error_reason: Optional[str] = None
    scraped_at: str


@dataclass(frozen=True)
class PortalSelectors:
    listing_container: list[str]
    title: list[str]
    name: list[str]
    location: list[str]
    description: list[str]
    agent_phone: list[str]
    agency_phone: list[str]
    phone_reveal: list[str]
    price: list[str] = field(default_factory=list)
    area: list[str] = field(default_factory=list)
    bedrooms: list[str] = field(default_factory=list)
    bathrooms: list[str] = field(default_factory=list)
    agency: list[str] = field(default_factory=list)


BASE_PORTAL_SELECTORS: dict[str, PortalSelectors] = {
    "bayut.com": PortalSelectors(
        listing_container=["main", "[data-testid*='property-details' i]", "article"],
        title=["h1"],
        name=["[aria-label*='agent' i]", "[data-testid*='agent' i]", "[class*='agent-name' i]"],
        location=["[aria-label*='location' i]", "[data-testid*='location' i]"],
        description=["[aria-label*='description' i]", "[data-testid*='description' i]"],
        agent_phone=["[data-testid*='agent' i] a[href^='tel:' i]", "[class*='agent' i] a[href^='tel:' i]"],
        agency_phone=["[data-testid*='agency' i] a[href^='tel:' i]", "[class*='agency' i] a[href^='tel:' i]"],
        phone_reveal=["button:has-text('Phone')", "button:has-text('Call')"],
        price=["[aria-label*='price' i]", "[data-testid*='price' i]"],
        area=["[aria-label*='area' i]", "[data-testid*='area' i]"],
        bedrooms=["[aria-label*='bed' i]", "[data-testid*='bed' i]"],
        bathrooms=["[aria-label*='bath' i]", "[data-testid*='bath' i]"],
        agency=["[aria-label*='agency' i]", "[data-testid*='agency' i]"],
    ),
    "propertyfinder.ae": PortalSelectors(
        listing_container=["main", "[data-testid*='property-details' i]", "article"],
        title=["h1"],
        name=["[data-testid*='agent' i]", "[aria-label*='agent' i]"],
        location=["[data-testid*='location' i]", "[aria-label*='location' i]"],
        description=["[data-testid*='description' i]", "[data-testid*='description' i]"],
        agent_phone=["[data-testid*='agent' i] a[href^='tel:' i]", "[class*='agent' i] a[href^='tel:' i]"],
        agency_phone=["[data-testid*='broker' i] a[href^='tel:' i]", "[data-testid*='agency' i] a[href^='tel:' i]"],
        phone_reveal=["button:has-text('Call')", "button:has-text('Phone')"],
        price=["[data-testid*='price' i]", "[class*='price' i]"],
        area=["[data-testid*='area' i]", "[aria-label*='area' i]"],
        bedrooms=["[data-testid*='bed' i]", "[aria-label*='bed' i]"],
        bathrooms=["[data-testid*='bath' i]", "[aria-label*='bath' i]"],
        agency=["[data-testid*='broker' i]", "[data-testid*='agency' i]"],
    ),
    "propsearch.ae": PortalSelectors(
        listing_container=["main", "[class*='property' i]", "article"],
        title=["h1"],
        name=["[class*='agent' i]", "[class*='broker' i]"],
        location=["[class*='location' i]", "[class*='area' i]", "[class*='community' i]"],
        description=["[class*='description' i]", "[class*='overview' i]"],
        agent_phone=["[class*='agent' i] a[href^='tel:' i]", "[class*='broker' i] a[href^='tel:' i]"],
        agency_phone=["[class*='agency' i] a[href^='tel:' i]", "[class*='company' i] a[href^='tel:' i]"],
        phone_reveal=["button:has-text('Phone')", "button:has-text('Call')", "button:has-text('Show')"],
        price=["[class*='price' i]"],
        area=["[class*='area' i]", "[class*='size' i]"],
        bedrooms=["[class*='bed' i]"],
        bathrooms=["[class*='bath' i]"],
        agency=["[class*='agency' i]", "[class*='company' i]"],
    ),
    "emirates.estate": PortalSelectors(
        listing_container=["main", "[class*='property' i]", "article"],
        title=["h1"],
        name=["[class*='agent' i]", "[class*='author' i]"],
        location=["[class*='location' i]", "[class*='address' i]"],
        description=["[class*='description' i]", "[class*='content' i]"],
        agent_phone=["[class*='agent' i] a[href^='tel:' i]"],
        agency_phone=["[class*='agency' i] a[href^='tel:' i]", "[class*='broker' i] a[href^='tel:' i]"],
        phone_reveal=["button:has-text('Phone')", "button:has-text('Call')", "button:has-text('Show')"],
        price=["[class*='price' i]"],
        area=["[class*='area' i]", "[class*='size' i]"],
        bedrooms=["[class*='bed' i]"],
        bathrooms=["[class*='bath' i]"],
        agency=["[class*='agency' i]", "[class*='broker' i]"],
    ),
    "dubizzle.com": PortalSelectors(
        listing_container=["main", "[data-testid*='listing' i]", "article"],
        title=["h1"],
        name=["[data-testid*='seller' i]", "[data-testid*='agent' i]"],
        location=["[data-testid*='location' i]", "[aria-label*='location' i]"],
        description=["[data-testid*='description' i]", "[aria-label*='description' i]"],
        agent_phone=["[data-testid*='seller' i] a[href^='tel:' i]", "[data-testid*='agent' i] a[href^='tel:' i]"],
        agency_phone=["[data-testid*='agency' i] a[href^='tel:' i]", "[data-testid*='company' i] a[href^='tel:' i]"],
        phone_reveal=["button:has-text('Phone')", "button:has-text('Call')", "button:has-text('Show')"],
        price=["[data-testid*='price' i]", "[class*='price' i]"],
        area=["[data-testid*='area' i]", "[class*='area' i]"],
        bedrooms=["[data-testid*='bed' i]", "[class*='bed' i]"],
        bathrooms=["[data-testid*='bath' i]", "[class*='bath' i]"],
        agency=["[data-testid*='agency' i]", "[data-testid*='company' i]"],
    ),
}

PORTAL_SELECTORS: dict[str, PortalSelectors] = dict(BASE_PORTAL_SELECTORS)


def load_portal_selectors(selectors_file: Optional[Path] = None) -> dict[str, PortalSelectors]:
    merged = dict(BASE_PORTAL_SELECTORS)
    if selectors_file is None:
        return merged
    raw_text = selectors_file.read_text(encoding="utf-8")
    raw_data = json.loads(raw_text)
    if not isinstance(raw_data, dict):
        raise ValueError("Selectors JSON file must contain a top-level object mapping domain -> fields.")

    valid_fields = {
        "listing_container",
        "title",
        "name",
        "location",
        "description",
        "agent_phone",
        "agency_phone",
        "phone_reveal",
        "price",
        "area",
        "bedrooms",
        "bathrooms",
        "agency",
    }

    for domain, overrides in raw_data.items():
        if domain not in merged:
            raise ValueError(f"Unsupported domain '{domain}' in selectors file.")
        if not isinstance(overrides, dict):
            raise ValueError(f"Selector override for '{domain}' must be an object.")
        updates: dict[str, list[str]] = {}
        for k, v in overrides.items():
            if k not in valid_fields:
                raise ValueError(f"Unknown selector field '{k}' for domain '{domain}'.")
            if not isinstance(v, list) or not all(isinstance(item, str) for item in v):
                raise ValueError(f"Selector field '{k}' for '{domain}' must be a list of strings.")
            updates[k] = v
        merged[domain] = replace(merged[domain], **updates)

    return merged


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def clean_str(raw: Any) -> Optional[str]:
    if raw is None or not isinstance(raw, (str, int, float)):
        return None
    txt = " ".join(
        str(raw)
        .replace("\ufeff", "")
        .replace("\u00a0", " ")
        .replace("\u202f", " ")
        .split()
    ).strip()
    if not txt or txt.lower() in {"none", "null", "n/a", "na", "undefined"}:
        return None
    return txt


def safe_csv_value(value: Any) -> Any:
    if value is None:
        return ""
    if not isinstance(value, str):
        return value
    cleaned = value.replace("\ufeff", "")
    no_ctrl = "".join(ch for ch in cleaned if ord(ch) >= 32 or ch in ("\t", "\n", "\r"))
    stripped = no_ctrl.lstrip()
    if stripped.startswith(("=", "+", "-", "@", "\t", "\r", "\n")):
        return "'" + no_ctrl
    return no_ctrl


def normalize_phone(raw_phone: Any) -> Optional[str]:
    cleaned = clean_str(raw_phone)
    if not cleaned:
        return None
    try:
        parsed = phonenumbers.parse(cleaned, "AE")
        if phonenumbers.is_valid_number(parsed):
            return phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.E164)
    except Exception:
        return None
    return None


def _is_unsafe_ip(addr_str: str) -> bool:
    try:
        ip = ipaddress.ip_address(addr_str)
    except ValueError:
        return True
    return bool(
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    )


def resolve_and_validate_host(
    host: str,
    port: int,
    dns_cache: Optional[dict[tuple[str, int], bool]] = None,
    cache_lock: Optional[threading.Lock] = None,
) -> bool:
    """Reject hosts that resolve to loopback, private, link-local, multicast, or reserved IPs."""
    cache_key = (host, port)
    if dns_cache is not None:
        if cache_lock:
            with cache_lock:
                if cache_key in dns_cache:
                    return dns_cache[cache_key]
        elif cache_key in dns_cache:
            return dns_cache[cache_key]

    def _store(val: bool) -> bool:
        if dns_cache is not None:
            if cache_lock:
                with cache_lock:
                    dns_cache[cache_key] = val
            else:
                dns_cache[cache_key] = val
        return val

    if not host or host in {"localhost", "metadata.google.internal"}:
        return _store(False)
    try:
        literal_ip = ipaddress.ip_address(host)
        return _store(not _is_unsafe_ip(str(literal_ip)))
    except ValueError:
        pass
    try:
        addr_info = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror:
        return _store(False)
    if not addr_info:
        return _store(False)
    for entry in addr_info:
        sockaddr = entry[4]
        if not sockaddr:
            return _store(False)
        ip_str = str(sockaddr[0]).split("%", 1)[0]
        if _is_unsafe_ip(ip_str):
            return _store(False)
    return _store(True)


def canonicalize_url(
    url: str,
    *,
    check_dns: bool = True,
    dns_cache: Optional[dict[tuple[str, int], bool]] = None,
    cache_lock: Optional[threading.Lock] = None,
) -> tuple[str, str] | None:
    try:
        parsed = urlparse(url.strip())
        scheme = (parsed.scheme or "").lower()
        if scheme not in ("http", "https"):
            return None
        if parsed.username or parsed.password:
            return None
        port = parsed.port
        expected_port = 80 if scheme == "http" else 443
        if port is not None and port != expected_port:
            return None

        host = (parsed.hostname or "").lower().removeprefix("www.")
        if not host:
            return None
        domain = next((d for d in ALLOWED_DOMAINS if host == d or host.endswith(f".{d}")), None)
        if not domain:
            return None
        if check_dns and not resolve_and_validate_host(
            host, expected_port, dns_cache=dns_cache, cache_lock=cache_lock
        ):
            return None

        kept_q = [
            (k, v)
            for k, v in parse_qsl(parsed.query, keep_blank_values=False)
            if k.lower() not in TRACKING_PARAMS and not k.lower().startswith("utm_")
        ]
        clean_query = urlencode(kept_q)
        clean_path = parsed.path.rstrip("/") or "/"
        canonical = urlunparse((scheme, host, clean_path, "", clean_query, ""))
        return canonical, domain
    except Exception:
        return None


def is_homepage_path(url: str) -> bool:
    try:
        path = (urlparse(url).path or "/").strip("/")
        return path == ""
    except Exception:
        return False


def is_likely_property_detail_url(canonical_url: str, domain: str) -> bool:
    path = urlparse(canonical_url).path or "/"
    pattern = PROPERTY_LINK_PATTERNS.get(domain)
    return bool(pattern and pattern.match(path))


async def discover_property_urls(
    context: PlaywrightCrawlingContext,
    source_domain: str,
    dns_cache: dict[tuple[str, int], bool],
    cache_lock: Optional[threading.Lock] = None,
) -> tuple[list[str], dict[str, Any]]:
    hrefs: list[str] = await context.page.eval_on_selector_all(
        "a[href]",
        "els => els.map(e => e.getAttribute('href')).filter(Boolean)",
    )
    base_url = context.page.url or context.request.url
    logger.info(
        "[DISCOVERY_DIAGNOSTICS] domain=%s page=%s total_anchors=%d sample=%s",
        source_domain,
        base_url,
        len(hrefs),
        hrefs[:30],
    )

    found: list[str] = []
    seen: set[str] = set()
    same_domain_links = 0
    rejected_by_regex = 0
    accepted_by_regex = 0
    rejected_samples: list[str] = []

    for raw_href in hrefs:
        abs_url = urljoin(base_url, str(raw_href))
        norm = await asyncio.to_thread(
            canonicalize_url,
            abs_url,
            check_dns=True,
            dns_cache=dns_cache,
            cache_lock=cache_lock,
        )
        if not norm:
            continue
        canon_url, link_domain = norm
        if link_domain != source_domain:
            continue
        same_domain_links += 1

        if is_likely_property_detail_url(canon_url, source_domain):
            accepted_by_regex += 1
            if canon_url not in seen:
                seen.add(canon_url)
                found.append(canon_url)
        else:
            rejected_by_regex += 1
            if len(rejected_samples) < 20 and canon_url not in rejected_samples:
                rejected_samples.append(canon_url)

    diag = {
        "total_anchors": len(hrefs),
        "same_domain_links": same_domain_links,
        "rejected_by_regex": rejected_by_regex,
        "accepted_by_regex": accepted_by_regex,
        "rejected_samples": rejected_samples,
    }
    logger.info(
        "[DISCOVERY_COUNTS] domain=%s page=%s total_anchors=%d same_domain=%d accepted=%d rejected=%d rejected_samples=%s",
        source_domain,
        base_url,
        len(hrefs),
        same_domain_links,
        accepted_by_regex,
        rejected_by_regex,
        rejected_samples[:10],
    )
    return found, diag


def make_record_id(canonical_url: str) -> str:
    return hashlib.sha256(canonical_url.encode("utf-8")).hexdigest()


def make_observation_id() -> str:
    return uuid.uuid4().hex


def _fsync_parent_dir(target: Path) -> None:
    try:
        fd = os.open(str(target.parent), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def write_atomic_text(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=str(target.parent), delete=False
    ) as tmp:
        tmp.write(content)
        tmp.flush()
        os.fsync(tmp.fileno())
        tmp_path = Path(tmp.name)
    tmp_path.replace(target)
    _fsync_parent_dir(target)


def _parse_iso_utc(raw: str | None) -> Optional[datetime]:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _json_loads_dict(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


def _json_loads_list(raw: str | None) -> list[str]:
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
        return [str(x) for x in parsed] if isinstance(parsed, list) else []
    except Exception:
        return []


def _stamp_provenance(
    prov: dict[str, dict[str, str]],
    field_name: str,
    method: str,
    path: str,
    observed_at: str,
    attribution: str,
) -> None:
    prov[field_name] = {
        "method": method,
        "path": path,
        "attribution": attribution,
        "observed_at": observed_at,
    }


def _compute_observed_missing(
    title: Optional[str],
    phone_number: Optional[str],
    name: Optional[str],
    location: Optional[str],
    description: Optional[str],
) -> list[str]:
    core_map = {
        "title": title,
        "phone_number": phone_number,
        "name": name,
        "location": location,
        "description": description,
    }
    return [k for k, v in core_map.items() if not v]


class RecordsDB:
    SCHEMA_VERSION = 4

    def __init__(self, db_path: Path, refresh_after_hours: Optional[float] = None) -> None:
        self.refresh_after_hours = refresh_after_hours
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(db_path), timeout=30.0, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA busy_timeout=30000;")
        self.conn.execute("PRAGMA foreign_keys=ON;")
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_metadata (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS property_records (
                record_id TEXT PRIMARY KEY,
                last_observation_id TEXT,
                canonical_url TEXT UNIQUE NOT NULL,
                source_url TEXT NOT NULL,
                final_url TEXT,
                domain TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                record_updates INTEGER NOT NULL DEFAULT 0,
                next_retry_at TEXT,

                title TEXT,
                phone_number TEXT,
                name TEXT,
                location TEXT,
                description TEXT,

                agent_phone TEXT,
                agency_phone TEXT,
                contact_phone TEXT,
                unknown_contact_phone TEXT,
                last_known_phone TEXT,
                last_known_price TEXT,

                price TEXT,
                bedrooms TEXT,
                bathrooms TEXT,
                area TEXT,
                agency TEXT,
                reference_id TEXT,

                missing_core_json TEXT NOT NULL DEFAULT '[]',
                provenance_json TEXT NOT NULL DEFAULT '{}',
                extra_json TEXT NOT NULL DEFAULT '{}',
                error_type TEXT,
                error_reason TEXT,
                last_attempt_at TEXT,
                last_processed_at TEXT,
                last_complete_at TEXT,
                last_error_at TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS scrape_jobs (
                job_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                submitted_urls INTEGER NOT NULL DEFAULT 0,
                eligible_requests INTEGER NOT NULL DEFAULT 0,
                scheduled_requests INTEGER NOT NULL DEFAULT 0,
                max_requests_limit INTEGER NOT NULL DEFAULT 1,
                handler_invocations INTEGER NOT NULL DEFAULT 0,
                unique_urls_handled INTEGER NOT NULL DEFAULT 0,
                complete_count INTEGER NOT NULL DEFAULT 0,
                partial_count INTEGER NOT NULL DEFAULT 0,
                failed_count INTEGER NOT NULL DEFAULT 0,
                blocked_count INTEGER NOT NULL DEFAULT 0,
                redirected_home_count INTEGER NOT NULL DEFAULT 0,
                cross_portal_redirect_count INTEGER NOT NULL DEFAULT 0,
                duration_ms INTEGER NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),
                error_type TEXT,
                error_reason TEXT,
                started_at TEXT NOT NULL,
                completed_at TEXT
            )
            """
        )
        self._run_migrations()
        self._recover_orphaned_jobs()
        self._validate_schema()
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_records_status_retry ON property_records(status, next_retry_at);"
        )
        self.conn.commit()

    def get_schema_version(self) -> int:
        row = self.conn.execute(
            "SELECT value FROM schema_metadata WHERE key = 'schema_version'"
        ).fetchone()
        if not row:
            return 0
        try:
            return int(row[0])
        except ValueError:
            return 0

    def _add_column_if_missing(self, col: str, ddl: str) -> None:
        existing = {
            str(r[1]) for r in self.conn.execute("PRAGMA table_info(property_records)").fetchall()
        }
        if col not in existing:
            self.conn.execute(
                f"ALTER TABLE property_records ADD COLUMN {_quote_ident(col)} {ddl};"
            )

    def _set_schema_version(self, version: int) -> None:
        self.conn.execute(
            """
            INSERT INTO schema_metadata (key, value) VALUES ('schema_version', ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (str(version),),
        )

    def _migrate_v1(self) -> None:
        self._add_column_if_missing("last_known_phone", "TEXT")
        self._add_column_if_missing("last_known_price", "TEXT")

    def _migrate_v2(self) -> None:
        self._add_column_if_missing("record_updates", "INTEGER NOT NULL DEFAULT 0")
        self._add_column_if_missing("agent_phone", "TEXT")
        self._add_column_if_missing("agency_phone", "TEXT")
        self._add_column_if_missing("contact_phone", "TEXT")
        self._add_column_if_missing("last_attempt_at", "TEXT")
        self._add_column_if_missing("last_processed_at", "TEXT")
        self._add_column_if_missing("last_complete_at", "TEXT")
        self._add_column_if_missing("last_error_at", "TEXT")

    def _migrate_v3(self) -> None:
        self._add_column_if_missing("unknown_contact_phone", "TEXT")
        self._add_column_if_missing("error_type", "TEXT")

    def _migrate_v4(self) -> None:
        self._add_column_if_missing("last_observation_id", "TEXT")
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS scrape_observations (
                observation_id TEXT PRIMARY KEY,
                job_id TEXT NOT NULL,
                record_id TEXT NOT NULL,
                canonical_url TEXT NOT NULL,
                source_url TEXT NOT NULL,
                final_url TEXT,
                domain TEXT NOT NULL,
                attempt_number INTEGER NOT NULL CHECK (attempt_number >= 1),
                observed_status TEXT NOT NULL,

                title TEXT,
                phone_number TEXT,
                name TEXT,
                location TEXT,
                description TEXT,

                agent_phone TEXT,
                agency_phone TEXT,
                contact_phone TEXT,
                unknown_contact_phone TEXT,
                price TEXT,
                bedrooms TEXT,
                bathrooms TEXT,
                area TEXT,
                agency TEXT,
                reference_id TEXT,

                missing_core_json TEXT NOT NULL DEFAULT '[]',
                provenance_json TEXT NOT NULL DEFAULT '{}',
                extra_json TEXT NOT NULL DEFAULT '{}',
                error_type TEXT,
                error_reason TEXT,
                duration_ms INTEGER NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),
                observed_at TEXT NOT NULL,

                FOREIGN KEY (record_id) REFERENCES property_records(record_id),
                FOREIGN KEY (job_id) REFERENCES scrape_jobs(job_id)
            );
            """
        )
        self.conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_observations_record_observed
            ON scrape_observations(record_id, observed_at DESC);
            """
        )
        self.conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_observations_domain_status
            ON scrape_observations(domain, observed_status, observed_at DESC);
            """
        )
        self.conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_observations_status_observed
            ON scrape_observations(observed_status, observed_at DESC);
            """
        )
        self.conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_observations_job_id
            ON scrape_observations(job_id);
            """
        )

    def _run_migrations(self) -> None:
        current = self.get_schema_version()
        if current > self.SCHEMA_VERSION:
            raise RuntimeError(
                f"Database schema version {current} is newer than "
                f"supported version {self.SCHEMA_VERSION}."
            )
        if current == self.SCHEMA_VERSION:
            self._migrate_v4()
            return
        with self.conn:
            if current < 1:
                self._migrate_v1()
                self._set_schema_version(1)
            if current < 2:
                self._migrate_v2()
                self._set_schema_version(2)
            if current < 3:
                self._migrate_v3()
                self._set_schema_version(3)
            if current < 4:
                self._migrate_v4()
                self._set_schema_version(4)

    def _recover_orphaned_jobs(self) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        with self.conn:
            self.conn.execute(
                """
                UPDATE scrape_jobs
                SET status = 'interrupted',
                    error_type = COALESCE(error_type, 'ProcessInterrupted'),
                    error_reason = COALESCE(error_reason, 'Job left in running state prior to restart'),
                    completed_at = COALESCE(completed_at, ?)
                WHERE status = 'running'
                """,
                (now_iso,),
            )

    def _validate_table_spec(self, table: str, spec: dict[str, str]) -> None:
        info = self.conn.execute(f"PRAGMA table_info({_quote_ident(table)})").fetchall()
        by_name = {str(r[1]): r for r in info}
        missing = [col for col in spec if col not in by_name]
        if missing:
            raise RuntimeError(f"{table} missing expected columns: {', '.join(missing)}")
        for col, expected_type in spec.items():
            actual_type = str(by_name[col][2] or "").upper()
            if actual_type != expected_type:
                raise RuntimeError(
                    f"{table}.{col} expected type {expected_type}, got {actual_type or 'NONE'}"
                )

    def _validate_schema(self) -> None:
        self._validate_table_spec("property_records", EXPECTED_RECORD_COLUMNS)
        self._validate_table_spec("scrape_observations", EXPECTED_OBSERVATION_COLUMNS)
        self._validate_table_spec("scrape_jobs", EXPECTED_JOB_COLUMNS)

        rec_info = {
            str(r[1]): r for r in self.conn.execute("PRAGMA table_info(property_records)").fetchall()
        }
        if rec_info["record_id"][5] != 1:
            raise RuntimeError("property_records.record_id must be PRIMARY KEY")
        for req_col in ("canonical_url", "source_url", "domain", "status", "created_at", "updated_at"):
            if rec_info[req_col][3] != 1:
                raise RuntimeError(f"property_records.{req_col} must be NOT NULL")
        attempts_row = rec_info["attempts"]
        if attempts_row[3] != 1 or attempts_row[4] is None:
            raise RuntimeError("property_records.attempts must be NOT NULL with a default")

        has_canonical_unique = False
        for idx in self.conn.execute("PRAGMA index_list(property_records)").fetchall():
            if idx[2] == 1:
                idx_name = _quote_ident(str(idx[1]))
                cols = [
                    str(c[2]) for c in self.conn.execute(f"PRAGMA index_info({idx_name})").fetchall()
                ]
                if cols == ["canonical_url"]:
                    has_canonical_unique = True
                    break
        if not has_canonical_unique:
            raise RuntimeError("property_records.canonical_url must have a UNIQUE index")

        job_info = {
            str(r[1]): r for r in self.conn.execute("PRAGMA table_info(scrape_jobs)").fetchall()
        }
        if job_info["job_id"][5] != 1:
            raise RuntimeError("scrape_jobs.job_id must be PRIMARY KEY")
        for req_col in ("status", "started_at"):
            if job_info[req_col][3] != 1:
                raise RuntimeError(f"scrape_jobs.{req_col} must be NOT NULL")

        obs_info = {
            str(r[1]): r for r in self.conn.execute("PRAGMA table_info(scrape_observations)").fetchall()
        }
        if obs_info["observation_id"][5] != 1:
            raise RuntimeError("scrape_observations.observation_id must be PRIMARY KEY")
        for req_col in (
            "job_id",
            "record_id",
            "canonical_url",
            "source_url",
            "domain",
            "attempt_number",
            "observed_status",
            "duration_ms",
            "observed_at",
        ):
            if obs_info[req_col][3] != 1:
                raise RuntimeError(f"scrape_observations.{req_col} must be NOT NULL")

        fks = self.conn.execute("PRAGMA foreign_key_list(scrape_observations)").fetchall()
        fk_pairs = {(str(fk[3]), str(fk[2]), str(fk[4])) for fk in fks}
        if ("record_id", "property_records", "record_id") not in fk_pairs:
            raise RuntimeError("scrape_observations.record_id must reference property_records.record_id")
        if ("job_id", "scrape_jobs", "job_id") not in fk_pairs:
            raise RuntimeError("scrape_observations.job_id must reference scrape_jobs.job_id")

        obs_sql_row = self.conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='scrape_observations'"
        ).fetchone()
        obs_sql = str(obs_sql_row[0] or "").lower().replace(" ", "")
        if "attempt_number>=1" not in obs_sql or "duration_ms>=0" not in obs_sql:
            raise RuntimeError("scrape_observations missing required CHECK constraints")

        job_sql_row = self.conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='scrape_jobs'"
        ).fetchone()
        job_sql = str(job_sql_row[0] or "").lower().replace(" ", "")
        if "duration_ms>=0" not in job_sql:
            raise RuntimeError("scrape_jobs missing required duration_ms CHECK constraint")

        expected_index_defs: dict[str, tuple[str, list[str]]] = {
            "idx_observations_record_observed": ("scrape_observations", ["record_id", "observed_at"]),
            "idx_observations_domain_status": ("scrape_observations", ["domain", "observed_status", "observed_at"]),
            "idx_observations_status_observed": ("scrape_observations", ["observed_status", "observed_at"]),
            "idx_observations_job_id": ("scrape_observations", ["job_id"]),
        }
        for idx_name, (tbl, expected_cols) in expected_index_defs.items():
            idx_rows = self.conn.execute(f"PRAGMA index_list({_quote_ident(tbl)})").fetchall()
            matched = next((r for r in idx_rows if str(r[1]) == idx_name), None)
            if not matched:
                raise RuntimeError(f"Missing required index {idx_name}")
            actual_cols = [
                str(c[2])
                for c in self.conn.execute(f"PRAGMA index_info({_quote_ident(idx_name)})").fetchall()
            ]
            if actual_cols != expected_cols:
                raise RuntimeError(
                    f"Index {idx_name} columns {actual_cols} != expected {expected_cols}"
                )

    def start_job(
        self,
        job_id: str,
        *,
        submitted_urls: int,
        eligible_requests: int,
        scheduled_requests: int,
        max_requests_limit: int,
        started_at: str,
    ) -> None:
        with self.conn:
            self.conn.execute(
                """
                INSERT INTO scrape_jobs (
                    job_id, status, submitted_urls, eligible_requests, scheduled_requests,
                    max_requests_limit, started_at
                ) VALUES (?, 'running', ?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    submitted_urls,
                    eligible_requests,
                    scheduled_requests,
                    max_requests_limit,
                    started_at,
                ),
            )

    def finish_job(
        self,
        job_id: str,
        *,
        status: JobStatus,
        handler_invocations: int,
        unique_urls_handled: int,
        duration_ms: int,
        completed_at: str,
        error_type: Optional[str] = None,
        error_reason: Optional[str] = None,
    ) -> dict[str, int]:
        if status not in ALLOWED_JOB_STATUSES:
            raise ValueError(f"Invalid job status: {status}")
        cur = self.conn.execute(
            "SELECT observed_status, COUNT(*) FROM scrape_observations WHERE job_id = ? GROUP BY observed_status",
            (job_id,),
        )
        counts = {str(r[0]): int(r[1]) for r in cur.fetchall()}
        obs_stats = {
            "complete_count": counts.get("complete", 0),
            "partial_count": counts.get("partial", 0),
            "failed_count": counts.get("failed", 0),
            "blocked_count": counts.get("blocked", 0),
            "redirected_home_count": counts.get("redirected_home", 0),
            "cross_portal_redirect_count": counts.get("cross_portal_redirect", 0),
        }
        with self.conn:
            self.conn.execute(
                """
                UPDATE scrape_jobs SET
                    status = ?,
                    handler_invocations = ?,
                    unique_urls_handled = ?,
                    complete_count = ?,
                    partial_count = ?,
                    failed_count = ?,
                    blocked_count = ?,
                    redirected_home_count = ?,
                    cross_portal_redirect_count = ?,
                    duration_ms = ?,
                    error_type = ?,
                    error_reason = ?,
                    completed_at = ?
                WHERE job_id = ?
                """,
                (
                    status,
                    handler_invocations,
                    unique_urls_handled,
                    obs_stats["complete_count"],
                    obs_stats["partial_count"],
                    obs_stats["failed_count"],
                    obs_stats["blocked_count"],
                    obs_stats["redirected_home_count"],
                    obs_stats["cross_portal_redirect_count"],
                    max(duration_ms, 0),
                    error_type,
                    error_reason,
                    completed_at,
                    job_id,
                ),
            )
        return obs_stats

    def should_skip(self, record_id: str) -> bool:
        cur = self.conn.execute(
            """
            SELECT status, next_retry_at, last_processed_at, last_complete_at
            FROM property_records
            WHERE record_id = ?
            """,
            (record_id,),
        )
        row = cur.fetchone()
        if not row:
            return False
        status, next_retry_str, last_processed_str, last_complete_str = row
        if status == "discovery":
            return False
        now = datetime.now(timezone.utc)

        if status == "complete":
            if self.refresh_after_hours is None:
                return True
            anchor_dt = _parse_iso_utc(last_complete_str) or _parse_iso_utc(last_processed_str)
            if anchor_dt is None:
                return False
            return now < anchor_dt + timedelta(hours=self.refresh_after_hours)

        next_dt = _parse_iso_utc(next_retry_str)
        return bool(next_dt and now < next_dt)

    def record_attempt(
        self,
        record_id: str,
        canonical_url: str,
        source_url: str,
        domain: str,
    ) -> int:
        now_iso = datetime.now(timezone.utc).isoformat()
        with self.conn:
            self.conn.execute(
                """
                INSERT INTO property_records (
                    record_id, canonical_url, source_url, domain, status,
                    attempts, record_updates,
                    missing_core_json, provenance_json, extra_json,
                    last_attempt_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'failed', 1, 0, '[]', '{}', '{}', ?, ?, ?)
                ON CONFLICT(record_id) DO UPDATE SET
                    attempts = property_records.attempts + 1,
                    source_url = excluded.source_url,
                    last_attempt_at = excluded.last_attempt_at
                """,
                (record_id, canonical_url, source_url, domain, now_iso, now_iso, now_iso),
            )
            row = self.conn.execute(
                "SELECT attempts FROM property_records WHERE record_id = ?", (record_id,)
            ).fetchone()
        return max(int(row[0]) if row else 1, 1)

    def insert_observation_only(
        self,
        job_id: str,
        rec: PropertyRecord,
        *,
        attempt_number: int,
        duration_ms: int,
    ) -> str:
        """Persist a discovery observation without mutating active property detail records."""
        if rec.status not in ALLOWED_OBSERVATION_STATUSES:
            raise ValueError(f"Invalid observation status: {rec.status}")
        now_iso = datetime.now(timezone.utc).isoformat()
        observed_at = rec.scraped_at or now_iso
        obs_id = make_observation_id()
        obs_missing = rec.missing_core_fields or _compute_observed_missing(
            rec.title, rec.phone_number, rec.name, rec.location, rec.description
        )
        obs_extra = {
            **rec.extra,
            "page_kind": "discovery",
            "observed_status": rec.status,
            "observed_missing_fields": obs_missing,
            "last_observed_at": observed_at,
        }
        with self.conn:
            # Ensure parent record_id exists so scrape_observations foreign key is satisfied
            # without polluting detail records (status='discovery', attempts=0).
            self.conn.execute(
                """
                INSERT OR IGNORE INTO property_records (
                    record_id, canonical_url, source_url, final_url, domain, status,
                    attempts, record_updates,
                    missing_core_json, provenance_json, extra_json,
                    error_type, error_reason, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, 'discovery', 0, 0, '[]', '{}', '{"page_kind":"discovery"}', ?, ?, ?, ?)
                """,
                (
                    rec.record_id,
                    rec.canonical_url,
                    rec.source_url,
                    rec.final_url,
                    rec.domain,
                    rec.error_type,
                    rec.error_reason,
                    now_iso,
                    now_iso,
                ),
            )
            self.conn.execute(
                """
                INSERT INTO scrape_observations (
                    observation_id, job_id, record_id, canonical_url, source_url, final_url,
                    domain, attempt_number, observed_status,
                    title, phone_number, name, location, description,
                    agent_phone, agency_phone, contact_phone, unknown_contact_phone,
                    price, bedrooms, bathrooms, area, agency, reference_id,
                    missing_core_json, provenance_json, extra_json,
                    error_type, error_reason, duration_ms, observed_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?,
                    ?, ?, ?,
                    ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?,
                    ?, ?, ?, ?
                )
                """,
                (
                    obs_id,
                    job_id,
                    rec.record_id,
                    rec.canonical_url,
                    rec.source_url,
                    rec.final_url,
                    rec.domain,
                    max(attempt_number, 1),
                    rec.status,
                    rec.title,
                    rec.phone_number,
                    rec.name,
                    rec.location,
                    rec.description,
                    rec.agent_phone,
                    rec.agency_phone,
                    rec.contact_phone,
                    rec.unknown_contact_phone,
                    rec.price,
                    rec.bedrooms,
                    rec.bathrooms,
                    rec.area,
                    rec.agency,
                    rec.reference_id,
                    json.dumps(obs_missing, ensure_ascii=False),
                    json.dumps(rec.provenance, ensure_ascii=False),
                    json.dumps(obs_extra, ensure_ascii=False),
                    rec.error_type,
                    rec.error_reason,
                    max(duration_ms, 0),
                    observed_at,
                ),
            )
        return obs_id

    def upsert_record_and_observe(
        self,
        job_id: str,
        rec: PropertyRecord,
        *,
        attempt_number: int,
        duration_ms: int,
    ) -> str:
        if rec.status not in ALLOWED_OBSERVATION_STATUSES:
            raise ValueError(f"Invalid observation status: {rec.status}")

        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()
        observed_at = rec.scraped_at or now_iso
        obs_id = make_observation_id()
        obs_missing = rec.missing_core_fields or _compute_observed_missing(
            rec.title, rec.phone_number, rec.name, rec.location, rec.description
        )
        obs_extra = {
            **rec.extra,
            "observed_status": rec.status,
            "observed_missing_fields": obs_missing,
            "last_observed_at": observed_at,
        }

        with self.conn:
            cur = self.conn.execute(
                """
                SELECT attempts, record_updates, last_known_phone, last_known_price,
                       last_attempt_at, last_processed_at, last_complete_at, last_error_at, created_at,
                       title, phone_number, name, location, description,
                       agent_phone, agency_phone, contact_phone, unknown_contact_phone,
                       price, bedrooms, bathrooms, area, agency, reference_id,
                       missing_core_json, provenance_json, extra_json, status
                FROM property_records WHERE record_id = ?
                """,
                (rec.record_id,),
            )
            existing = cur.fetchone()
            was_discovery_stub = bool(existing and existing[27] == "discovery")
            attempts = max(existing[0] if existing else 0, attempt_number, 1)
            record_updates = (((existing[1] or 0) + 1) if (existing and not was_discovery_stub) else 1)
            lk_phone = rec.phone_number or (existing[2] if existing else None)
            lk_price = rec.price or (existing[3] if existing else None)
            last_attempt_at = now_iso
            last_processed_at = (
                now_iso
                if rec.status in ("complete", "partial")
                else (existing[5] if existing else None)
            )
            last_complete_at = (
                now_iso if rec.status == "complete" else (existing[6] if existing else None)
            )
            last_error_at = (
                now_iso
                if rec.status in PRESERVE_EXISTING_STATUSES
                else (existing[7] if existing else None)
            )
            created_at = (existing[8] if existing else None) or now_iso

            if existing and not was_discovery_stub and (rec.status in PRESERVE_EXISTING_STATUSES or rec.status == "partial"):
                title = rec.title if rec.title is not None else existing[9]
                phone_number = rec.phone_number if rec.phone_number is not None else existing[10]
                name = rec.name if rec.name is not None else existing[11]
                location = rec.location if rec.location is not None else existing[12]
                description = rec.description if rec.description is not None else existing[13]
                agent_phone = rec.agent_phone if rec.agent_phone is not None else existing[14]
                agency_phone = rec.agency_phone if rec.agency_phone is not None else existing[15]
                contact_phone = rec.contact_phone if rec.contact_phone is not None else existing[16]
                unknown_contact_phone = (
                    rec.unknown_contact_phone if rec.unknown_contact_phone is not None else existing[17]
                )
                price = rec.price if rec.price is not None else existing[18]
                bedrooms = rec.bedrooms if rec.bedrooms is not None else existing[19]
                bathrooms = rec.bathrooms if rec.bathrooms is not None else existing[20]
                area = rec.area if rec.area is not None else existing[21]
                agency = rec.agency if rec.agency is not None else existing[22]
                reference_id = rec.reference_id if rec.reference_id is not None else existing[23]
                if rec.status in PRESERVE_EXISTING_STATUSES and not any(existing[9:14]):
                    best_known_missing = obs_missing or _json_loads_list(existing[24])
                else:
                    best_known_missing = _compute_observed_missing(
                        title, phone_number, name, location, description
                    )
                merged_prov = _json_loads_dict(existing[25])
                merged_prov.update(rec.provenance)
                prov_dict = merged_prov
                extra_dict = {**_json_loads_dict(existing[26]), **obs_extra}
            elif existing and not was_discovery_stub and rec.status == "complete":
                title = rec.title
                phone_number = rec.phone_number
                name = rec.name
                location = rec.location
                description = rec.description
                agent_phone = rec.agent_phone if rec.agent_phone is not None else existing[14]
                agency_phone = rec.agency_phone if rec.agency_phone is not None else existing[15]
                contact_phone = rec.contact_phone if rec.contact_phone is not None else existing[16]
                unknown_contact_phone = (
                    rec.unknown_contact_phone if rec.unknown_contact_phone is not None else existing[17]
                )
                price = rec.price if rec.price is not None else existing[18]
                bedrooms = rec.bedrooms if rec.bedrooms is not None else existing[19]
                bathrooms = rec.bathrooms if rec.bathrooms is not None else existing[20]
                area = rec.area if rec.area is not None else existing[21]
                agency = rec.agency if rec.agency is not None else existing[22]
                reference_id = rec.reference_id if rec.reference_id is not None else existing[23]
                best_known_missing = _compute_observed_missing(
                    title, phone_number, name, location, description
                )
                merged_prov = _json_loads_dict(existing[25])
                merged_prov.update(rec.provenance)
                prov_dict = merged_prov
                extra_dict = {**_json_loads_dict(existing[26]), **obs_extra}
            else:
                title = rec.title
                phone_number = rec.phone_number
                name = rec.name
                location = rec.location
                description = rec.description
                agent_phone = rec.agent_phone
                agency_phone = rec.agency_phone
                contact_phone = rec.contact_phone
                unknown_contact_phone = rec.unknown_contact_phone
                price = rec.price
                bedrooms = rec.bedrooms
                bathrooms = rec.bathrooms
                area = rec.area
                agency = rec.agency
                reference_id = rec.reference_id
                best_known_missing = _compute_observed_missing(
                    title, phone_number, name, location, description
                )
                prov_dict = rec.provenance
                extra_dict = obs_extra

            if rec.status == "complete":
                next_retry = None
            elif rec.status == "blocked":
                next_retry = (now + timedelta(hours=6)).isoformat()
            elif rec.status in ("redirected_home", "cross_portal_redirect"):
                next_retry = (now + timedelta(hours=12)).isoformat()
            elif rec.status == "partial":
                next_retry = (now + timedelta(hours=1)).isoformat()
            else:
                next_retry = (now + timedelta(minutes=15 * min(max(attempts, 1), 8))).isoformat()

            self.conn.execute(
                """
                INSERT INTO property_records (
                    record_id, last_observation_id, canonical_url, source_url, final_url, domain, status,
                    attempts, record_updates, next_retry_at,
                    title, phone_number, name, location, description,
                    agent_phone, agency_phone, contact_phone, unknown_contact_phone,
                    last_known_phone, last_known_price,
                    price, bedrooms, bathrooms, area, agency, reference_id,
                    missing_core_json, provenance_json, extra_json,
                    error_type, error_reason,
                    last_attempt_at, last_processed_at, last_complete_at, last_error_at,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(record_id) DO UPDATE SET
                    last_observation_id = excluded.last_observation_id,
                    source_url = excluded.source_url,
                    final_url = excluded.final_url,
                    domain = excluded.domain,
                    status = excluded.status,
                    attempts = excluded.attempts,
                    record_updates = excluded.record_updates,
                    next_retry_at = excluded.next_retry_at,
                    title = excluded.title,
                    phone_number = excluded.phone_number,
                    name = excluded.name,
                    location = excluded.location,
                    description = excluded.description,
                    agent_phone = excluded.agent_phone,
                    agency_phone = excluded.agency_phone,
                    contact_phone = excluded.contact_phone,
                    unknown_contact_phone = excluded.unknown_contact_phone,
                    last_known_phone = excluded.last_known_phone,
                    last_known_price = excluded.last_known_price,
                    price = excluded.price,
                    bedrooms = excluded.bedrooms,
                    bathrooms = excluded.bathrooms,
                    area = excluded.area,
                    agency = excluded.agency,
                    reference_id = excluded.reference_id,
                    missing_core_json = excluded.missing_core_json,
                    provenance_json = excluded.provenance_json,
                    extra_json = excluded.extra_json,
                    error_type = excluded.error_type,
                    error_reason = excluded.error_reason,
                    last_attempt_at = excluded.last_attempt_at,
                    last_processed_at = excluded.last_processed_at,
                    last_complete_at = excluded.last_complete_at,
                    last_error_at = excluded.last_error_at,
                    updated_at = excluded.updated_at
                """,
                (
                    rec.record_id,
                    obs_id,
                    rec.canonical_url,
                    rec.source_url,
                    rec.final_url,
                    rec.domain,
                    rec.status,
                    attempts,
                    record_updates,
                    next_retry,
                    title,
                    phone_number,
                    name,
                    location,
                    description,
                    agent_phone,
                    agency_phone,
                    contact_phone,
                    unknown_contact_phone,
                    lk_phone,
                    lk_price,
                    price,
                    bedrooms,
                    bathrooms,
                    area,
                    agency,
                    reference_id,
                    json.dumps(best_known_missing, ensure_ascii=False),
                    json.dumps(prov_dict, ensure_ascii=False),
                    json.dumps(extra_dict, ensure_ascii=False),
                    rec.error_type,
                    rec.error_reason,
                    last_attempt_at,
                    last_processed_at,
                    last_complete_at,
                    last_error_at,
                    created_at,
                    now_iso,
                ),
            )

            self.conn.execute(
                """
                INSERT INTO scrape_observations (
                    observation_id, job_id, record_id, canonical_url, source_url, final_url,
                    domain, attempt_number, observed_status,
                    title, phone_number, name, location, description,
                    agent_phone, agency_phone, contact_phone, unknown_contact_phone,
                    price, bedrooms, bathrooms, area, agency, reference_id,
                    missing_core_json, provenance_json, extra_json,
                    error_type, error_reason, duration_ms, observed_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?,
                    ?, ?, ?,
                    ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?,
                    ?, ?, ?, ?
                )
                """,
                (
                    obs_id,
                    job_id,
                    rec.record_id,
                    rec.canonical_url,
                    rec.source_url,
                    rec.final_url,
                    rec.domain,
                    max(attempt_number, 1),
                    rec.status,
                    rec.title,
                    rec.phone_number,
                    rec.name,
                    rec.location,
                    rec.description,
                    rec.agent_phone,
                    rec.agency_phone,
                    rec.contact_phone,
                    rec.unknown_contact_phone,
                    rec.price,
                    rec.bedrooms,
                    rec.bathrooms,
                    rec.area,
                    rec.agency,
                    rec.reference_id,
                    json.dumps(obs_missing, ensure_ascii=False),
                    json.dumps(rec.provenance, ensure_ascii=False),
                    json.dumps(obs_extra, ensure_ascii=False),
                    rec.error_type,
                    rec.error_reason,
                    max(duration_ms, 0),
                    observed_at,
                ),
            )
        return obs_id

    def _write_csv_atomic(self, csv_path: Path, headers: list[str], rows: list[Any]) -> int:
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="", dir=str(csv_path.parent), delete=False
        ) as tmp:
            writer = csv.writer(tmp, quoting=csv.QUOTE_ALL)
            writer.writerow(headers)
            for r in rows:
                writer.writerow([safe_csv_value(v) for v in r])
            tmp.flush()
            os.fsync(tmp.fileno())
            tmp_path = Path(tmp.name)
        tmp_path.replace(csv_path)
        _fsync_parent_dir(csv_path)
        return len(rows)

    def export_csv_atomic(self, csv_path: Path) -> int:
        cur = self.conn.execute(
            """
            SELECT record_id, last_observation_id, canonical_url, source_url, final_url, domain, status,
                   attempts, record_updates, title, phone_number, name, location, description,
                   agent_phone, agency_phone, contact_phone, unknown_contact_phone,
                   price, bedrooms, bathrooms, area, agency, reference_id,
                   last_known_phone, last_known_price,
                   missing_core_json, provenance_json, error_type, error_reason,
                   last_attempt_at, last_processed_at, last_complete_at, last_error_at, updated_at
            FROM property_records
            WHERE status != 'discovery'
            ORDER BY updated_at ASC
            """
        )
        headers = [
            "record_id",
            "last_observation_id",
            "canonical_url",
            "source_url",
            "final_url",
            "domain",
            "status",
            "attempts",
            "record_updates",
            "title",
            "phone_number",
            "name",
            "location",
            "description",
            "agent_phone",
            "agency_phone",
            "contact_phone",
            "unknown_contact_phone",
            "price",
            "bedrooms",
            "bathrooms",
            "area",
            "agency",
            "reference_id",
            "last_known_phone",
            "last_known_price",
            "best_known_missing_core_fields",
            "provenance_json",
            "error_type",
            "error_reason",
            "last_attempt_at",
            "last_processed_at",
            "last_complete_at",
            "last_error_at",
            "updated_at",
        ]
        return self._write_csv_atomic(csv_path, headers, cur.fetchall())

    def export_observations_csv_atomic(self, csv_path: Path, job_id: Optional[str] = None) -> int:
        base_sql = """
            SELECT observation_id, job_id, record_id, canonical_url, source_url, final_url,
                   domain, attempt_number, observed_status,
                   title, phone_number, name, location, description,
                   agent_phone, agency_phone, contact_phone, unknown_contact_phone,
                   price, bedrooms, bathrooms, area, agency, reference_id,
                   missing_core_json, provenance_json, extra_json, error_type, error_reason,
                   duration_ms, observed_at
            FROM scrape_observations
        """
        if job_id:
            cur = self.conn.execute(f"{base_sql} WHERE job_id = ? ORDER BY observed_at ASC", (job_id,))
        else:
            cur = self.conn.execute(f"{base_sql} ORDER BY observed_at ASC")

        headers = [
            "observation_id",
            "job_id",
            "record_id",
            "canonical_url",
            "source_url",
            "final_url",
            "domain",
            "attempt_number",
            "observed_status",
            "title",
            "phone_number",
            "name",
            "location",
            "description",
            "agent_phone",
            "agency_phone",
            "contact_phone",
            "unknown_contact_phone",
            "price",
            "bedrooms",
            "bathrooms",
            "area",
            "agency",
            "reference_id",
            "observed_missing_core_fields",
            "provenance_json",
            "extra_json",
            "error_type",
            "error_reason",
            "duration_ms",
            "observed_at",
        ]
        return self._write_csv_atomic(csv_path, headers, cur.fetchall())

    def stats(self) -> dict[str, int]:
        cur = self.conn.execute(
            "SELECT status, COUNT(*) FROM property_records WHERE status != 'discovery' GROUP BY status"
        )
        counts = {str(row[0]): int(row[1]) for row in cur.fetchall()}
        complete_cnt = counts.get("complete", 0)
        partial_cnt = counts.get("partial", 0)
        return {
            "successful_records": complete_cnt + partial_cnt,
            "complete_records": complete_cnt,
            "partial_records": partial_cnt,
            "failed_records": counts.get("failed", 0),
            "blocked_records": counts.get("blocked", 0),
            "redirected_home_records": counts.get("redirected_home", 0),
            "cross_portal_redirects": counts.get("cross_portal_redirect", 0),
        }

    def close(self) -> None:
        self.conn.close()


def _flatten_json_ld(node: Any, out: list[dict[str, Any]], seen_ids: set[int]) -> None:
    if isinstance(node, dict):
        oid = id(node)
        if oid in seen_ids:
            return
        seen_ids.add(oid)
        out.append(node)
        if isinstance(node.get("@graph"), list):
            for g in node["@graph"]:
                _flatten_json_ld(g, out, seen_ids)
        for v in node.values():
            if isinstance(v, (dict, list)):
                _flatten_json_ld(v, out, seen_ids)
    elif isinstance(node, list):
        for item in node:
            _flatten_json_ld(item, out, seen_ids)


def extract_json_ld_nodes(soup: BeautifulSoup) -> list[dict[str, Any]]:
    nodes: list[dict[str, Any]] = []
    seen_ids: set[int] = set()
    for script in soup.select("script[type='application/ld+json']"):
        raw = clean_str(script.string or script.get_text())
        if not raw:
            continue
        try:
            _flatten_json_ld(json.loads(raw), nodes, seen_ids)
        except json.JSONDecodeError:
            continue
    return nodes


def _normalize_schema_type(val: str) -> str:
    return val.rsplit("/", 1)[-1].rsplit("#", 1)[-1]


def _type_matches(obj: dict[str, Any], allowed: set[str]) -> bool:
    t = obj.get("@type")
    if isinstance(t, str):
        return _normalize_schema_type(t) in allowed
    if isinstance(t, list):
        return any(isinstance(x, str) and _normalize_schema_type(x) in allowed for x in t)
    return False


def _select_listing_root(soup: BeautifulSoup, selectors: list[str]) -> Tag:
    for sel in selectors:
        try:
            el = soup.select_one(sel)
            if isinstance(el, Tag):
                return el
        except Exception:
            continue
    return soup.body if isinstance(soup.body, Tag) else soup


def first_css(
    root: Tag, selectors: list[str], max_len: int = 12000
) -> tuple[Optional[str], Optional[str]]:
    for sel in selectors:
        try:
            for el in root.select(sel):
                txt = clean_str(el.get_text(" ", strip=True) or el.get("aria-label"))
                if txt and len(txt) <= max_len:
                    return txt, sel
        except Exception:
            continue
    return None, None


def _first_tel_in_selectors(
    root: Tag, selectors: list[str]
) -> tuple[Optional[str], Optional[str]]:
    for sel in selectors:
        try:
            for el in root.select(sel):
                href = str(el.get("href") or "")
                cand = (
                    href[4:]
                    if href.lower().startswith("tel:")
                    else el.get_text(" ", strip=True)
                )
                p = normalize_phone(cand)
                if p:
                    return p, sel
        except Exception:
            continue
    return None, None


def extract_from_html(
    html: str,
    source_url: str,
    final_url: str,
    canonical_url: str,
    domain: str,
    record_id: str,
    selectors_map: Optional[dict[str, PortalSelectors]] = None,
) -> PropertyRecord:
    observed_at = datetime.now(timezone.utc).isoformat()
    soup = BeautifulSoup(html, "lxml")
    active_selectors = selectors_map or BASE_PORTAL_SELECTORS
    sel = active_selectors[domain]
    listing_root = _select_listing_root(soup, sel.listing_container)
    listing_text = clean_str(listing_root.get_text(" ", strip=True)) or ""
    ld_nodes = extract_json_ld_nodes(soup)
    prov: dict[str, dict[str, str]] = {}

    listing_types = {
        "Residence",
        "Apartment",
        "House",
        "SingleFamilyResidence",
        "Product",
        "RealEstateListing",
        "Accommodation",
    }
    agent_types = {"RealEstateAgent", "Person"}

    title, css_used = first_css(listing_root, sel.title, max_len=300)
    if title:
        _stamp_provenance(prov, "title", "css", css_used or "", observed_at, "listing")
    else:
        for obj in ld_nodes:
            if _type_matches(obj, listing_types):
                cand = clean_str(obj.get("name"))
                if cand:
                    title = cand
                    _stamp_provenance(prov, "title", "json_ld", "name", observed_at, "listing")
                    break

    name, css_used = first_css(listing_root, sel.name, max_len=160)
    if name:
        _stamp_provenance(prov, "name", "css", css_used or "", observed_at, "agent")
    else:
        for obj in ld_nodes:
            agent_obj = obj.get("agent")
            if isinstance(agent_obj, dict):
                cand = clean_str(agent_obj.get("name"))
                if cand:
                    name = cand
                    _stamp_provenance(prov, "name", "json_ld", "agent.name", observed_at, "agent")
                    break
            if _type_matches(obj, agent_types):
                cand = clean_str(obj.get("name"))
                if cand:
                    name = cand
                    _stamp_provenance(prov, "name", "json_ld", "RealEstateAgent.name", observed_at, "agent")
                    break
        if not name:
            for obj in ld_nodes:
                for key in ("provider", "seller"):
                    sub = obj.get(key)
                    if isinstance(sub, dict):
                        cand = clean_str(sub.get("name"))
                        if cand:
                            name = cand
                            _stamp_provenance(prov, "name", "json_ld", f"{key}.name", observed_at, "inferred")
                            break
                if name:
                    break

    location, css_used = first_css(listing_root, sel.location, max_len=300)
    if location:
        _stamp_provenance(prov, "location", "css", css_used or "", observed_at, "listing")
    else:
        for obj in ld_nodes:
            if _type_matches(obj, listing_types) and isinstance(obj.get("address"), dict):
                addr = obj["address"]
                parts = [
                    p
                    for k in ("addressLocality", "addressRegion", "streetAddress")
                    if (p := clean_str(addr.get(k))) is not None
                ]
                if parts:
                    location = ", ".join(parts)
                    _stamp_provenance(prov, "location", "json_ld", "address", observed_at, "listing")
                    break

    description, css_used = first_css(listing_root, sel.description, max_len=15000)
    if description:
        _stamp_provenance(prov, "description", "css", css_used or "", observed_at, "listing")
    else:
        for obj in ld_nodes:
            if _type_matches(obj, listing_types):
                cand = clean_str(obj.get("description"))
                if cand:
                    description = cand
                    _stamp_provenance(prov, "description", "json_ld", "description", observed_at, "listing")
                    break
    if not description:
        meta = soup.find("meta", attrs={"name": re.compile("^description$", re.I)})
        if meta:
            cand = clean_str(meta.get("content"))
            if cand:
                description = cand
                _stamp_provenance(prov, "description", "meta", "name=description", observed_at, "inferred")

    agent_phone, ap_sel = _first_tel_in_selectors(listing_root, sel.agent_phone)
    if agent_phone:
        _stamp_provenance(prov, "agent_phone", "css", ap_sel or "", observed_at, "agent")

    agency_phone, agp_sel = _first_tel_in_selectors(listing_root, sel.agency_phone)
    if agency_phone:
        _stamp_provenance(prov, "agency_phone", "css", agp_sel or "", observed_at, "agency")

    contact_phone: Optional[str] = None
    for obj in ld_nodes:
        if _type_matches(obj, listing_types):
            p = normalize_phone(obj.get("telephone"))
            if p:
                contact_phone = p
                _stamp_provenance(prov, "contact_phone", "json_ld", "listing.telephone", observed_at, "listing")
                break

    classified_phones = {p for p in (agent_phone, agency_phone, contact_phone) if p}
    unknown_contact_phone: Optional[str] = None
    for obj in ld_nodes:
        if not _type_matches(obj, listing_types) and "telephone" in obj:
            p = normalize_phone(obj.get("telephone"))
            if p and p not in classified_phones:
                unknown_contact_phone = p
                classified_phones.add(p)
                _stamp_provenance(
                    prov, "unknown_contact_phone", "json_ld", "other.telephone", observed_at, "unverified"
                )
                break
    if not unknown_contact_phone:
        for tel_el in listing_root.select("a[href^='tel:' i]"):
            href = str(tel_el.get("href") or "")
            cand = href[4:] if href.lower().startswith("tel:") else ""
            p = normalize_phone(cand)
            if p and p not in classified_phones:
                unknown_contact_phone = p
                classified_phones.add(p)
                _stamp_provenance(
                    prov, "unknown_contact_phone", "dom", "listing.a[href^='tel:' i]", observed_at, "unverified"
                )
                break

    phone_number = agent_phone or contact_phone or agency_phone or unknown_contact_phone
    if phone_number:
        if agent_phone:
            src_meta = prov.get("agent_phone", {"method": "css", "path": "agent_phone", "attribution": "agent"})
        elif contact_phone:
            src_meta = prov.get("contact_phone", {"method": "json_ld", "path": "contact_phone", "attribution": "listing"})
        elif agency_phone:
            src_meta = prov.get("agency_phone", {"method": "css", "path": "agency_phone", "attribution": "agency"})
        else:
            src_meta = prov.get(
                "unknown_contact_phone", {"method": "dom", "path": "unknown_contact_phone", "attribution": "unverified"}
            )
        _stamp_provenance(
            prov,
            "phone_number",
            src_meta.get("method", "unknown"),
            src_meta.get("path", ""),
            observed_at,
            src_meta.get("attribution", "unverified"),
        )

    price, p_css = first_css(listing_root, sel.price, max_len=80)
    if price:
        _stamp_provenance(prov, "price", "css", p_css or "", observed_at, "listing")
    else:
        pm = PRICE_REGEX.search(listing_text)
        if pm:
            price = clean_str(pm.group(0))
            if price:
                _stamp_provenance(prov, "price", "regex", "listing_container", observed_at, "inferred")

    area, a_area_css = first_css(listing_root, sel.area, max_len=80)
    if area:
        _stamp_provenance(prov, "area", "css", a_area_css or "", observed_at, "listing")
    else:
        area_m = AREA_REGEX.search(listing_text)
        area = clean_str(area_m.group(0)) if area_m else None
        if area:
            _stamp_provenance(prov, "area", "regex", "listing_container", observed_at, "inferred")

    bedrooms, bed_css = first_css(listing_root, sel.bedrooms, max_len=40)
    if bedrooms:
        _stamp_provenance(prov, "bedrooms", "css", bed_css or "", observed_at, "listing")
    else:
        bed_m = re.search(r"\b(\d+)\s*(?:bed(?:room)?s?|br)\b", listing_text, re.IGNORECASE)
        bedrooms = f"{bed_m.group(1)} BR" if bed_m else None
        if bedrooms:
            _stamp_provenance(prov, "bedrooms", "regex", "listing_container", observed_at, "inferred")

    bathrooms, bath_css = first_css(listing_root, sel.bathrooms, max_len=40)
    if bathrooms:
        _stamp_provenance(prov, "bathrooms", "css", bath_css or "", observed_at, "listing")
    else:
        bath_m = re.search(r"\b(\d+)\s*(?:bath(?:room)?s?|ba)\b", listing_text, re.IGNORECASE)
        bathrooms = f"{bath_m.group(1)} BA" if bath_m else None
        if bathrooms:
            _stamp_provenance(prov, "bathrooms", "regex", "listing_container", observed_at, "inferred")

    ref_m = re.search(
        r"\b(?:ref(?:erence)?\s*(?:no\.?|#|id)?[:\s-]*)([A-Za-z0-9_-]{4,24})\b",
        listing_text,
        re.IGNORECASE,
    )
    reference_id = clean_str(ref_m.group(1)) if ref_m else None
    if reference_id:
        _stamp_provenance(prov, "reference_id", "regex", "listing_container", observed_at, "listing")

    agency, a_css = first_css(listing_root, sel.agency, max_len=160)
    if agency:
        _stamp_provenance(prov, "agency", "css", a_css or "", observed_at, "agency")

    observed_missing = _compute_observed_missing(
        title, phone_number, name, location, description
    )
    status: ObservationStatus = "complete" if not observed_missing else "partial"

    return PropertyRecord(
        record_id=record_id,
        canonical_url=canonical_url,
        source_url=source_url,
        final_url=final_url,
        domain=domain,
        status=status,
        title=title,
        phone_number=phone_number,
        name=name,
        location=location,
        description=description,
        agent_phone=agent_phone,
        agency_phone=agency_phone,
        contact_phone=contact_phone,
        unknown_contact_phone=unknown_contact_phone,
        price=price,
        bedrooms=bedrooms,
        bathrooms=bathrooms,
        area=area,
        agency=agency,
        reference_id=reference_id,
        missing_core_fields=observed_missing,
        provenance=prov,
        extra={
            "json_ld_nodes": len(ld_nodes),
            "listing_chars": len(listing_text),
            "observed_missing_fields": observed_missing,
        },
        scraped_at=observed_at,
    )


class CamoufoxPlugin(PlaywrightBrowserPlugin):
    def __init__(self, headless: bool = True, max_open_pages_per_browser: int = 1) -> None:
        super().__init__(max_open_pages_per_browser=max_open_pages_per_browser)
        self._headless = headless

    @override
    async def new_browser(self) -> PlaywrightBrowserController:
        if not self._playwright:
            raise RuntimeError("Playwright instance not initialized.")
        browser = await AsyncNewBrowser(
            self._playwright,
            headless=self._headless,
            humanize=True,
            geoip=True,
            i_know_what_im_doing=True,
        )
        return PlaywrightBrowserController(
            browser=browser,
            max_open_pages_per_browser=self._max_open_pages_per_browser,
            header_generator=None,
        )


async def is_blocked_page(context: PlaywrightCrawlingContext) -> bool:
    title = (await context.page.title()).lower()
    title_markers = (
        "just a moment...",
        "attention required! | cloudflare",
        "access denied",
        "verify you are human",
    )
    if any(m in title for m in title_markers):
        return True

    challenge_selectors = (
        "#px-captcha",
        "#cf-challenge-running",
        ".cf-browser-verification",
        "iframe[src*='challenge']",
        "iframe[src*='captcha']",
    )
    for sel in challenge_selectors:
        try:
            if await context.page.locator(sel).count() > 0:
                return True
        except Exception:
            continue

    body_text = clean_str(await context.page.locator("body").inner_text(timeout=2000)) or ""
    if len(body_text) < 400:
        html = (await context.page.content()).lower()
        short_page_markers = (
            "just a moment...",
            "attention required! | cloudflare",
            "access denied",
            "verify you are human",
            "px-captcha",
        )
        if any(m in html for m in short_page_markers):
            return True

    return False


async def _persist_outcome(
    db: RecordsDB,
    db_lock: asyncio.Lock,
    job_id: str,
    rec: PropertyRecord,
    *,
    is_detail_page: bool,
    attempt_number: int,
    duration_ms: int,
) -> None:
    async with db_lock:
        if is_detail_page:
            await asyncio.to_thread(
                db.upsert_record_and_observe,
                job_id,
                rec,
                attempt_number=attempt_number,
                duration_ms=duration_ms,
            )
        else:
            await asyncio.to_thread(
                db.insert_observation_only,
                job_id,
                rec,
                attempt_number=attempt_number,
                duration_ms=duration_ms,
            )


async def run_job(
    urls: list[str],
    *,
    headless: bool = True,
    max_requests: int = 50,
    max_discovery_seeds: int = 1,
    desired_concurrency: int = 1,
    refresh_after_hours: Optional[float] = None,
    save_raw_html: bool = False,
    raw_html_dir: Path = Path("data/raw_html"),
    db_path: Path = DEFAULT_DB_PATH,
    csv_path: Path = DEFAULT_CSV_PATH,
    observations_csv_path: Optional[Path] = None,
    selectors_file: Optional[Path] = None,
    proxies: list[str] | None = None,
    check_dns: bool = True,
) -> dict[str, Any]:
    if max_requests < 1:
        raise ValueError("max_requests must be >= 1")
    if max_discovery_seeds < 0:
        raise ValueError("max_discovery_seeds must be >= 0")
    if not (1 <= desired_concurrency <= MAX_DESIRED_CONCURRENCY):
        raise ValueError(
            f"desired_concurrency must be between 1 and {MAX_DESIRED_CONCURRENCY}"
        )

    active_selectors = await asyncio.to_thread(load_portal_selectors, selectors_file)

    job_id = uuid.uuid4().hex
    started_iso = datetime.now(timezone.utc).isoformat()
    t0 = time.monotonic()

    db = await asyncio.to_thread(RecordsDB, db_path, refresh_after_hours=refresh_after_hours)
    db_lock = asyncio.Lock()
    domain_locks: dict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
    dns_cache: dict[tuple[str, int], bool] = {}
    dns_cache_lock = threading.Lock()

    eligible_set: set[str] = set()
    eligible_urls: list[str] = []
    enqueued_set: set[str] = set()
    handled_rids: set[str] = set()
    attempt_by_key: dict[str, int] = {}
    start_by_key: dict[str, float] = {}
    handler_invocations = 0
    discovered_links_total = 0
    discovery_seeds_used = 0
    diagnostics_by_page: list[dict[str, Any]] = []

    job_status: JobStatus = "completed"
    job_err_type: Optional[str] = None
    job_err_reason: Optional[str] = None
    obs_stats: dict[str, int] = {
        "complete_count": 0,
        "partial_count": 0,
        "failed_count": 0,
        "blocked_count": 0,
        "redirected_home_count": 0,
        "cross_portal_redirect_count": 0,
    }
    exported = 0
    obs_exported = 0
    summary: dict[str, int] = {}

    try:
        for raw in urls:
            norm = await asyncio.to_thread(
                canonicalize_url,
                raw,
                check_dns=check_dns,
                dns_cache=dns_cache,
                cache_lock=dns_cache_lock,
            )
            if not norm:
                logger.warning("Skipping invalid/disallowed/unsafe URL: %s", raw)
                continue
            canon_url, domain = norm
            if canon_url in eligible_set:
                continue
            if is_likely_property_detail_url(canon_url, domain):
                rid = make_record_id(canon_url)
                async with db_lock:
                    skip = await asyncio.to_thread(db.should_skip, rid)
                if skip:
                    continue
            eligible_set.add(canon_url)
            eligible_urls.append(canon_url)

        scheduled_urls = eligible_urls[:max_requests]
        enqueued_set.update(scheduled_urls)

        async with db_lock:
            await asyncio.to_thread(
                db.start_job,
                job_id,
                submitted_urls=len(urls),
                eligible_requests=len(eligible_urls),
                scheduled_requests=len(scheduled_urls),
                max_requests_limit=max_requests,
                started_at=started_iso,
            )

        if scheduled_urls:
            proxy_cfg = ProxyConfiguration(proxy_urls=proxies) if proxies else None
            crawler = PlaywrightCrawler(
                storage_client=MemoryStorageClient(),
                browser_pool=BrowserPool(plugins=[CamoufoxPlugin(headless=headless)]),
                proxy_configuration=proxy_cfg,
                use_session_pool=True,
                max_session_rotations=5,
                max_request_retries=2,
                max_requests_per_crawl=max_requests,
                navigation_timeout=timedelta(seconds=25),
                concurrency_settings=ConcurrencySettings(
                    min_concurrency=1,
                    max_concurrency=desired_concurrency,
                    desired_concurrency=desired_concurrency,
                ),
            )

            @crawler.router.default_handler
            async def handler(context: PlaywrightCrawlingContext) -> None:
                nonlocal handler_invocations, discovered_links_total, discovery_seeds_used
                req_start = time.monotonic()
                observed_at = datetime.now(timezone.utc).isoformat()
                handler_invocations += 1

                source_url = context.request.url
                source_norm = await asyncio.to_thread(
                    canonicalize_url,
                    source_url,
                    check_dns=check_dns,
                    dns_cache=dns_cache,
                    cache_lock=dns_cache_lock,
                )
                if not source_norm:
                    return
                source_canon, source_domain = source_norm
                sel = active_selectors[source_domain]
                is_detail = is_likely_property_detail_url(source_canon, source_domain)
                key = make_record_id(source_canon)
                start_by_key[key] = req_start

                async with db_lock:
                    if is_detail:
                        handled_rids.add(key)
                        attempt_num = await asyncio.to_thread(
                            db.record_attempt, key, source_canon, source_url, source_domain
                        )
                    else:
                        attempt_num = attempt_by_key.get(key, 0) + 1
                    attempt_by_key[key] = attempt_num

                async with domain_locks[source_domain]:
                    await asyncio.sleep(random.uniform(0.35, 1.1))

                    final_url = context.page.url or source_url
                    final_norm = await asyncio.to_thread(
                        canonicalize_url,
                        final_url,
                        check_dns=True,
                        dns_cache=dns_cache,
                        cache_lock=dns_cache_lock,
                    )
                    if not final_norm:
                        off_rec = PropertyRecord(
                            record_id=key,
                            canonical_url=source_canon,
                            source_url=source_url,
                            final_url=final_url,
                            domain=source_domain,
                            status="failed",
                            missing_core_fields=["title", "phone_number", "name", "location", "description"],
                            error_type="OffDomainOrUnsafeRedirectError",
                            error_reason=f"Redirected to disallowed or unsafe destination: {final_url}",
                            scraped_at=observed_at,
                        )
                        await _persist_outcome(
                            db,
                            db_lock,
                            job_id,
                            off_rec,
                            is_detail_page=is_detail,
                            attempt_number=attempt_num,
                            duration_ms=int((time.monotonic() - req_start) * 1000),
                        )
                        logger.warning("[OFF_DOMAIN] %s -> %s", source_url, final_url)
                        return

                    _, final_domain = final_norm
                    if final_domain != source_domain:
                        cross_rec = PropertyRecord(
                            record_id=key,
                            canonical_url=source_canon,
                            source_url=source_url,
                            final_url=final_url,
                            domain=source_domain,
                            status="cross_portal_redirect",
                            missing_core_fields=["title", "phone_number", "name", "location", "description"],
                            error_type="CrossPortalRedirect",
                            error_reason=f"{source_domain} -> {final_domain} ({final_url})",
                            scraped_at=observed_at,
                        )
                        await _persist_outcome(
                            db,
                            db_lock,
                            job_id,
                            cross_rec,
                            is_detail_page=is_detail,
                            attempt_number=attempt_num,
                            duration_ms=int((time.monotonic() - req_start) * 1000),
                        )
                        logger.warning(
                            "[CROSS_PORTAL] %s (%s) -> %s (%s)",
                            source_url,
                            source_domain,
                            final_url,
                            final_domain,
                        )
                        return

                    if await is_blocked_page(context):
                        if context.session:
                            context.session.retire()
                        blocked_rec = PropertyRecord(
                            record_id=key,
                            canonical_url=source_canon,
                            source_url=source_url,
                            final_url=final_url,
                            domain=source_domain,
                            status="blocked",
                            missing_core_fields=["title", "phone_number", "name", "location", "description"],
                            error_type="BlockedAccessError",
                            error_reason=f"Blocked or challenge page on {final_url}",
                            scraped_at=observed_at,
                        )
                        await _persist_outcome(
                            db,
                            db_lock,
                            job_id,
                            blocked_rec,
                            is_detail_page=is_detail,
                            attempt_number=attempt_num,
                            duration_ms=int((time.monotonic() - req_start) * 1000),
                        )
                        logger.warning("[BLOCKED_PAGE] %s (recorded observation)", final_url)
                        return

                    await context.page.wait_for_selector("h1, body", timeout=10000)
                    await context.page.wait_for_timeout(random.randint(600, 1400))

                    post_wait_url = context.page.url or final_url
                    post_norm = await asyncio.to_thread(
                        canonicalize_url,
                        post_wait_url,
                        check_dns=True,
                        dns_cache=dns_cache,
                        cache_lock=dns_cache_lock,
                    )
                    if not post_norm:
                        unsafe_rec = PropertyRecord(
                            record_id=key,
                            canonical_url=source_canon,
                            source_url=source_url,
                            final_url=post_wait_url,
                            domain=source_domain,
                            status="failed",
                            missing_core_fields=["title", "phone_number", "name", "location", "description"],
                            error_type="UnsafeNavigationError",
                            error_reason=f"Unsafe post-navigation URL: {post_wait_url}",
                            scraped_at=observed_at,
                        )
                        await _persist_outcome(
                            db,
                            db_lock,
                            job_id,
                            unsafe_rec,
                            is_detail_page=is_detail,
                            attempt_number=attempt_num,
                            duration_ms=int((time.monotonic() - req_start) * 1000),
                        )
                        logger.warning("[UNSAFE_POST_URL] %s", post_wait_url)
                        return

                    # Stage 1: Listing discovery for category/search pages.
                    if not is_detail:
                        if discovery_seeds_used >= max_discovery_seeds:
                            logger.info(
                                "[DISCOVERY_CAP] Skipping category discovery for %s (cap=%d)",
                                source_canon,
                                max_discovery_seeds,
                            )
                            return
                        discovery_seeds_used += 1
                        found_urls, diag = await discover_property_urls(
                            context,
                            source_domain,
                            dns_cache,
                            cache_lock=dns_cache_lock,
                        )
                        diagnostics_by_page.append({"page": source_canon, **diag})

                        new_urls: list[str] = []
                        for u in found_urls:
                            if u in enqueued_set:
                                continue
                            u_rid = make_record_id(u)
                            async with db_lock:
                                skip = await asyncio.to_thread(db.should_skip, u_rid)
                            if skip:
                                continue
                            enqueued_set.add(u)
                            new_urls.append(u)

                        discovered_links_total += len(new_urls)
                        logger.info(
                            "[DISCOVERED] %s (%s) -> %d new property URLs (%d total found)",
                            source_canon,
                            source_domain,
                            len(new_urls),
                            len(found_urls),
                        )
                        if new_urls:
                            await context.add_requests(new_urls)
                        return

                    # Stage 2: Individual property detail extraction & persistence.
                    try:
                        if not is_homepage_path(source_url) and is_homepage_path(post_wait_url):
                            redir_rec = PropertyRecord(
                                record_id=key,
                                canonical_url=source_canon,
                                source_url=source_url,
                                final_url=post_wait_url,
                                domain=source_domain,
                                status="redirected_home",
                                missing_core_fields=["title", "phone_number", "name", "location", "description"],
                                error_type="RedirectedHomeError",
                                error_reason=f"Redirected to homepage: {post_wait_url}",
                                scraped_at=observed_at,
                            )
                            await _persist_outcome(
                                db,
                                db_lock,
                                job_id,
                                redir_rec,
                                is_detail_page=True,
                                attempt_number=attempt_num,
                                duration_ms=int((time.monotonic() - req_start) * 1000),
                            )
                            logger.warning("[REDIRECT_HOME] %s -> %s", source_url, post_wait_url)
                            return

                        if (await context.page.locator("a[href^='tel:' i]").count()) == 0:
                            for btn_sel in sel.phone_reveal:
                                try:
                                    btn = context.page.locator(btn_sel).first
                                    if await btn.count() > 0 and await btn.is_visible(timeout=1000):
                                        await btn.scroll_into_view_if_needed(timeout=1200)
                                        await btn.click(timeout=1500)
                                        await context.page.wait_for_timeout(400)
                                        break
                                except Exception:
                                    continue

                        html = await context.page.content()
                        if save_raw_html:
                            await asyncio.to_thread(
                                write_atomic_text,
                                raw_html_dir / f"{source_domain}_{key}_{job_id[:8]}.html",
                                html,
                            )

                        rec = await asyncio.to_thread(
                            extract_from_html,
                            html,
                            source_url,
                            post_wait_url,
                            source_canon,
                            source_domain,
                            key,
                            active_selectors,
                        )
                        await _persist_outcome(
                            db,
                            db_lock,
                            job_id,
                            rec,
                            is_detail_page=True,
                            attempt_number=attempt_num,
                            duration_ms=int((time.monotonic() - req_start) * 1000),
                        )
                        await context.push_data(rec.model_dump(mode="json"))
                        logger.info("[%s] %s -> %s", rec.status.upper(), source_domain, rec.title or "<no-title>")

                    except Exception as exc:
                        err_rec = PropertyRecord(
                            record_id=key,
                            canonical_url=source_canon,
                            source_url=source_url,
                            final_url=post_wait_url,
                            domain=source_domain,
                            status="failed",
                            missing_core_fields=["title", "phone_number", "name", "location", "description"],
                            error_type=type(exc).__name__,
                            error_reason=str(exc),
                            scraped_at=observed_at,
                        )
                        await _persist_outcome(
                            db,
                            db_lock,
                            job_id,
                            err_rec,
                            is_detail_page=True,
                            attempt_number=attempt_num,
                            duration_ms=int((time.monotonic() - req_start) * 1000),
                        )
                        raise

            @crawler.failed_request_handler
            async def failed_handler(context: PlaywrightCrawlingContext, error: Exception) -> None:
                observed_at = datetime.now(timezone.utc).isoformat()
                raw_url = context.request.url
                norm = await asyncio.to_thread(
                    canonicalize_url,
                    raw_url,
                    check_dns=False,
                    dns_cache=dns_cache,
                    cache_lock=dns_cache_lock,
                )
                if not norm:
                    return
                canon_url, domain = norm
                is_detail = is_likely_property_detail_url(canon_url, domain)
                key = make_record_id(canon_url)
                if is_detail:
                    handled_rids.add(key)

                elapsed_ms = (
                    int((time.monotonic() - start_by_key[key]) * 1000)
                    if key in start_by_key
                    else 0
                )
                async with db_lock:
                    if is_detail:
                        attempt_num = attempt_by_key.get(key) or await asyncio.to_thread(
                            db.record_attempt, key, canon_url, raw_url, domain
                        )
                    else:
                        attempt_num = max(attempt_by_key.get(key, 0), 1)

                exhausted_rec = PropertyRecord(
                    record_id=key,
                    canonical_url=canon_url,
                    source_url=raw_url,
                    final_url=getattr(getattr(context, "page", None), "url", None),
                    domain=domain,
                    status="failed",
                    missing_core_fields=["title", "phone_number", "name", "location", "description"],
                    error_type=type(error).__name__,
                    error_reason=f"Request failed / retries exhausted: {error}",
                    scraped_at=observed_at,
                )
                await _persist_outcome(
                    db,
                    db_lock,
                    job_id,
                    exhausted_rec,
                    is_detail_page=is_detail,
                    attempt_number=attempt_num,
                    duration_ms=elapsed_ms,
                )
                logger.warning("[REQUEST_FAILED] %s (is_detail=%s) -> %s", raw_url, is_detail, error)

            await crawler.run(scheduled_urls)
    except Exception as exc:
        job_status = "failed"
        job_err_type = type(exc).__name__
        job_err_reason = str(exc)
        raise
    finally:
        completed_iso = datetime.now(timezone.utc).isoformat()
        duration_ms = int((time.monotonic() - t0) * 1000)
        try:
            async with db_lock:
                obs_stats = await asyncio.to_thread(
                    db.finish_job,
                    job_id,
                    status=job_status,
                    handler_invocations=handler_invocations,
                    unique_urls_handled=len(handled_rids),
                    duration_ms=duration_ms,
                    completed_at=completed_iso,
                    error_type=job_err_type,
                    error_reason=job_err_reason,
                )
                exported = await asyncio.to_thread(db.export_csv_atomic, csv_path)
                obs_exported = (
                    await asyncio.to_thread(
                        db.export_observations_csv_atomic, observations_csv_path, job_id=job_id
                    )
                    if observations_csv_path
                    else 0
                )
                summary = await asyncio.to_thread(db.stats)
        finally:
            await asyncio.to_thread(db.close)

    result = {
        "job_id": job_id,
        "status": job_status,
        "submitted_urls": len(urls),
        "eligible_requests": len(eligible_urls),
        "scheduled_requests": len(scheduled_urls),
        "discovery_seeds_used": discovery_seeds_used,
        "discovered_links_total": discovered_links_total,
        "discovery_diagnostics": diagnostics_by_page,
        "max_requests_limit": max_requests,
        "handler_invocations": handler_invocations,
        "unique_urls_handled": len(handled_rids),
        "duration_ms": duration_ms,
        "exported_rows": exported,
        "db_path": str(db_path),
        "csv_path": str(csv_path),
        **obs_stats,
        **summary,
    }
    if observations_csv_path:
        result["observations_exported_rows"] = obs_exported
        result["observations_csv_path"] = str(observations_csv_path)
    return result


def _get_max_concurrent_jobs() -> int:
    raw = os.getenv("MAX_CONCURRENT_JOBS", "2").strip()
    try:
        val = int(raw)
    except ValueError:
        return 2
    return max(1, min(val, MAX_DESIRED_CONCURRENCY))


def _env_path(var_name: str, default: Path) -> Path:
    raw = os.getenv(var_name, "").strip()
    return Path(raw) if raw else default


app = FastAPI(title="UAE Real Estate Scraper", version="5.14.0-diag")
_api_sem = asyncio.Semaphore(_get_max_concurrent_jobs())


class ApiScrapeRequest(BaseModel):
    urls: list[HttpUrl] = Field(..., min_length=1, max_length=200)
    max_requests: int = Field(default=25, ge=1, le=200)
    max_discovery_seeds: int = Field(default=1, ge=0, le=50)
    desired_concurrency: int = Field(default=1, ge=1, le=MAX_DESIRED_CONCURRENCY)
    refresh_after_hours: Optional[float] = Field(default=None, ge=1.0, le=8760.0)
    db_path: Optional[str] = None
    csv_path: Optional[str] = None
    selectors_file: Optional[str] = None


@app.post("/scrape")
async def api_scrape(req: ApiScrapeRequest) -> dict[str, Any]:
    server_proxies = [p.strip() for p in os.getenv("PROXY_URLS", "").split(",") if p.strip()] or None
    db_target = Path(req.db_path) if req.db_path else _env_path("SCRAPER_DB_PATH", DEFAULT_DB_PATH)
    csv_target = Path(req.csv_path) if req.csv_path else _env_path("SCRAPER_CSV_PATH", DEFAULT_CSV_PATH)
    sel_raw = req.selectors_file or os.getenv("SCRAPER_SELECTORS_FILE", "").strip()
    sel_target = Path(sel_raw) if sel_raw else None

    async with _api_sem:
        try:
            return await run_job(
                [str(u) for u in req.urls],
                headless=os.getenv("HEADLESS", "true").lower() == "true",
                max_requests=req.max_requests,
                max_discovery_seeds=req.max_discovery_seeds,
                desired_concurrency=req.desired_concurrency,
                refresh_after_hours=req.refresh_after_hours,
                save_raw_html=os.getenv("SAVE_RAW_HTML", "false").lower() == "true",
                db_path=db_target,
                csv_path=csv_target,
                selectors_file=sel_target,
                proxies=server_proxies,
                check_dns=True,
            )
        except Exception:
            logger.exception("API scrape error")
            raise HTTPException(status_code=500, detail="Scrape job failed")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--urls-file", type=Path)
    parser.add_argument("--max-requests", "--max-pages", dest="max_requests", type=int, default=20)
    parser.add_argument("--max-discovery-seeds", type=int, default=1)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--refresh-after-hours", type=float, default=None)
    parser.add_argument("--db-path", type=Path, default=_env_path("SCRAPER_DB_PATH", DEFAULT_DB_PATH))
    parser.add_argument("--csv-path", type=Path, default=_env_path("SCRAPER_CSV_PATH", DEFAULT_CSV_PATH))
    parser.add_argument(
        "--selectors-file",
        type=Path,
        default=(
            Path(os.environ["SCRAPER_SELECTORS_FILE"])
            if os.getenv("SCRAPER_SELECTORS_FILE", "").strip()
            else None
        ),
    )
    parser.add_argument("--save-raw-html", action="store_true", dest="save_raw_html")
    parser.add_argument("--export-observations-csv", type=Path, default=None)
    parser.add_argument("--no-dns-check", action="store_false", dest="check_dns")
    parser.add_argument("--no-headless", action="store_false", dest="headless")
    parser.set_defaults(headless=True, save_raw_html=False, check_dns=True)
    args = parser.parse_args()

    if args.urls_file:
        if args.urls_file.exists():
            urls = [
                ln.strip()
                for ln in args.urls_file.read_text(encoding="utf-8").splitlines()
                if ln.strip()
            ]
        else:
            logger.warning("URLs file not found: %s; falling back to default seed URL", args.urls_file)
            urls = ["https://www.dubizzle.com/properties/for-sale/"]
    else:
        urls = ["https://www.dubizzle.com/properties/for-sale/"]

    result = asyncio.run(
        run_job(
            urls,
            headless=args.headless,
            max_requests=args.max_requests,
            max_discovery_seeds=args.max_discovery_seeds,
            desired_concurrency=args.concurrency,
            refresh_after_hours=args.refresh_after_hours,
            save_raw_html=args.save_raw_html,
            db_path=args.db_path,
            csv_path=args.csv_path,
            observations_csv_path=args.export_observations_csv,
            selectors_file=args.selectors_file,
            check_dns=args.check_dns,
        )
    )
    logger.info("Result: %s", result)


if __name__ == "__main__":
    main()