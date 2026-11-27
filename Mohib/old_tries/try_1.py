
from __future__ import annotations
import csv
import hashlib
import ipaddress
import json
import logging
import os
import random
import socket
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlparse

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, ValidationError
from selenium import webdriver
from selenium.common.exceptions import (
    TimeoutException,
    WebDriverException,
    NoSuchElementException,
)
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait


# ============================================================
# CONFIGURATION
# ============================================================

class ScraperConfig(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    headless: bool = True
    page_load_strategy: str = Field(
        default="eager",
        pattern=r"^(normal|eager|none)$",
    )

    page_load_timeout_sec: float = Field(default=25.0, gt=0)
    wait_timeout_sec: float = Field(default=12.0, gt=0)

    min_delay_sec: float = Field(default=1.0, ge=0)
    max_delay_sec: float = Field(default=2.5, ge=0)

    max_retries_per_url: int = Field(default=2, ge=0)
    retry_failed_jobs: bool = False

    # Replace this with the domains you are authorized to scrape.
    allowed_domains: list[str] = Field(
        default_factory=lambda: ["selenium.dev"]
    )

    database_path: Path = Path("data/scraper.db")
    raw_html_dir: Path = Path("data/raw/html")
    jsonl_path: Path = Path("data/raw/records.jsonl")
    csv_path: Path = Path("data/exports/ontology_dataset.csv")
    log_path: Path = Path("logs/scraper.log")

    min_text_length: int = Field(default=30, ge=0)

    @property
    def total_attempts(self) -> int:
        return self.max_retries_per_url + 1


# ============================================================
# DATA MODEL
# ============================================================

class OntologyDatasetRow(BaseModel):
    model_config = ConfigDict(extra="forbid")

    record_id: str
    url: HttpUrl
    final_url: HttpUrl
    domain: str
    ontology_class: str

    title: str
    text: str

    metadata: dict[str, Any] = Field(default_factory=dict)
    scraped_at: str


class ScrapeTarget(BaseModel):
    url: HttpUrl
    ontology_class: str


class ExtractionError(Exception):
    """A permanent data/extraction failure."""


class URLValidationError(Exception):
    """A URL is outside the permitted scraping scope."""


# ============================================================
# LOGGING
# ============================================================

def configure_logging(log_path: Path) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("ontology_scraper")
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if logger.handlers:
        return logger

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s"
    )

    console = logging.StreamHandler()
    console.setFormatter(formatter)

    file_handler = RotatingFileHandler(
        log_path,
        maxBytes=5_000_000,
        backupCount=5,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)

    logger.addHandler(console)
    logger.addHandler(file_handler)

    return logger


# ============================================================
# UTILITIES
# ============================================================

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def make_record_id(url: str, ontology_class: str) -> str:
    value = f"{url.strip()}|{ontology_class.strip().lower()}"
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_name(path.name + ".tmp")

    temp_path.write_text(content, encoding="utf-8")
    os.replace(temp_path, path)


def is_allowed_domain(hostname: str, allowed_domains: list[str]) -> bool:
    hostname = hostname.lower().rstrip(".")

    for domain in allowed_domains:
        domain = domain.lower().strip().rstrip(".")
        if hostname == domain or hostname.endswith("." + domain):
            return True

    return False


def validate_url(url: str, cfg: ScraperConfig) -> None:
    parsed = urlparse(url)

    if parsed.scheme != "https":
        raise URLValidationError("Only HTTPS URLs are permitted")

    if not parsed.hostname:
        raise URLValidationError("URL has no hostname")

    if parsed.username or parsed.password:
        raise URLValidationError("URLs containing credentials are not permitted")

    if not is_allowed_domain(parsed.hostname, cfg.allowed_domains):
        raise URLValidationError(
            f"Domain is not allowlisted: {parsed.hostname}"
        )

    # Reject literal private, local, or reserved IP addresses.
    try:
        address = ipaddress.ip_address(parsed.hostname)
        if not address.is_global:
            raise URLValidationError(
                f"Non-public IP address is not permitted: {address}"
            )
    except ValueError:
        # Hostname rather than a literal IP.
        pass


def validate_resolved_addresses(url: str) -> None:
    """
    Additional DNS check for hostnames.

    This is defense-in-depth, not a complete SSRF/DNS-rebinding defense.
    Use network-level egress restrictions in production.
    """
    hostname = urlparse(url).hostname
    if not hostname:
        raise URLValidationError("Missing hostname")

    try:
        addresses = socket.getaddrinfo(hostname, None)
    except socket.gaierror as exc:
        raise URLValidationError(
            f"Could not resolve hostname: {hostname}"
        ) from exc

    for result in addresses:
        address = ipaddress.ip_address(result[4][0])
        if not address.is_global:
            raise URLValidationError(
                f"Hostname resolves to a non-public IP: {address}"
            )


def validate_final_url(
    final_url: str,
    cfg: ScraperConfig,
) -> None:
    validate_url(final_url, cfg)
    validate_resolved_addresses(final_url)


# ============================================================
# SQLITE DATABASE
# ============================================================

class ScraperDatabase:
    """
    SQLite is the source of truth for job state and scraped records.

    CSV and JSONL are exports generated from this database.
    """

    def __init__(self, database_path: Path):
        self.path = database_path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.initialize()

    def connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.path,
            timeout=30,
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA busy_timeout = 30000")
        return connection

    def initialize(self) -> None:
        with closing(self.connect()) as db:
            db.execute("PRAGMA journal_mode = WAL")

            db.executescript(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    record_id TEXT PRIMARY KEY,
                    url TEXT NOT NULL,
                    ontology_class TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_jobs_status
                ON jobs(status);

                CREATE TABLE IF NOT EXISTS records (
                    record_id TEXT PRIMARY KEY,
                    payload_json TEXT NOT NULL,
                    raw_html_path TEXT,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY(record_id)
                        REFERENCES jobs(record_id)
                );
                """
            )
            db.commit()

    def add_targets(self, targets: Iterable[ScrapeTarget]) -> None:
        now = utc_now()

        with closing(self.connect()) as db:
            for target in targets:
                url = str(target.url)
                record_id = make_record_id(
                    url,
                    target.ontology_class,
                )

                db.execute(
                    """
                    INSERT INTO jobs (
                        record_id, url, ontology_class,
                        status, attempts, created_at, updated_at
                    )
                    VALUES (?, ?, ?, 'pending', 0, ?, ?)
                    ON CONFLICT(record_id) DO NOTHING
                    """,
                    (
                        record_id,
                        url,
                        target.ontology_class,
                        now,
                        now,
                    ),
                )

            db.commit()

    def reset_failed_jobs(self) -> None:
        with closing(self.connect()) as db:
            db.execute(
                """
                UPDATE jobs
                SET status = 'pending',
                    last_error = NULL,
                    updated_at = ?
                WHERE status = 'failed'
                """,
                (utc_now(),),
            )
            db.commit()

    def get_pending_jobs(self) -> list[sqlite3.Row]:
        with closing(self.connect()) as db:
            rows = db.execute(
                """
                SELECT *
                FROM jobs
                WHERE status = 'pending'
                ORDER BY created_at, record_id
                """
            ).fetchall()

        return rows

    def start_attempt(self, record_id: str) -> None:
        with closing(self.connect()) as db:
            db.execute(
                """
                UPDATE jobs
                SET attempts = attempts + 1,
                    updated_at = ?
                WHERE record_id = ?
                """,
                (utc_now(), record_id),
            )
            db.commit()

    def mark_success(
        self,
        row: OntologyDatasetRow,
        raw_html_path: Path | None,
    ) -> None:
        payload = row.model_dump_json()

        with closing(self.connect()) as db:
            db.execute(
                """
                INSERT INTO records (
                    record_id, payload_json, raw_html_path, created_at
                )
                VALUES (?, ?, ?, ?)
                ON CONFLICT(record_id) DO UPDATE SET
                    payload_json = excluded.payload_json,
                    raw_html_path = excluded.raw_html_path
                """,
                (
                    row.record_id,
                    payload,
                    str(raw_html_path) if raw_html_path else None,
                    utc_now(),
                ),
            )

            db.execute(
                """
                UPDATE jobs
                SET status = 'success',
                    last_error = NULL,
                    updated_at = ?
                WHERE record_id = ?
                """,
                (utc_now(), row.record_id),
            )
            db.commit()

    def mark_failed(self, record_id: str, error: str) -> None:
        with closing(self.connect()) as db:
            db.execute(
                """
                UPDATE jobs
                SET status = 'failed',
                    last_error = ?,
                    updated_at = ?
                WHERE record_id = ?
                """,
                (error[:4000], utc_now(), record_id),
            )
            db.commit()

    def get_records(self) -> list[OntologyDatasetRow]:
        with closing(self.connect()) as db:
            rows = db.execute(
                """
                SELECT payload_json
                FROM records
                ORDER BY created_at, record_id
                """
            ).fetchall()

        return [
            OntologyDatasetRow.model_validate_json(row["payload_json"])
            for row in rows
        ]

    def get_stats(self) -> dict[str, int]:
        with closing(self.connect()) as db:
            rows = db.execute(
                """
                SELECT status, COUNT(*) AS total
                FROM jobs
                GROUP BY status
                """
            ).fetchall()

        stats = {
            "pending": 0,
            "success": 0,
            "failed": 0,
        }

        for row in rows:
            stats[row["status"]] = row["total"]

        return stats


# ============================================================
# SELENIUM BROWSER
# ============================================================

def build_chrome_options(cfg: ScraperConfig) -> Options:
    options = Options()
    options.page_load_strategy = cfg.page_load_strategy

    if cfg.headless:
        options.add_argument("--headless=new")

    options.add_argument("--window-size=1920,1080")
    options.add_argument("--disable-gpu")
    options.add_argument("--disable-dev-shm-usage")

    # Do not disable Chrome's sandbox unless your deployment
    # specifically requires it and you understand the trade-off.

    options.add_experimental_option(
        "prefs",
        {
            "profile.managed_default_content_settings.images": 2,
        },
    )

    return options


def create_driver(cfg: ScraperConfig) -> webdriver.Chrome:
    driver = webdriver.Chrome(options=build_chrome_options(cfg))
    driver.set_page_load_timeout(cfg.page_load_timeout_sec)
    driver.set_script_timeout(cfg.page_load_timeout_sec)
    return driver


# ============================================================
# RAW HTML STORAGE
# ============================================================

def save_raw_html(
    raw_html_dir: Path,
    record_id: str,
    html: str,
) -> Path:
    path = raw_html_dir / f"{record_id}.html"
    atomic_write_text(path, html)
    return path


# ============================================================
# EXTRACTION
# ============================================================

def extract_page(
    driver: webdriver.Chrome,
    target: ScrapeTarget,
    record_id: str,
    cfg: ScraperConfig,
    wait_locator: tuple[str, str],
) -> tuple[OntologyDatasetRow, str]:

    requested_url = str(target.url)

    validate_url(requested_url, cfg)
    validate_resolved_addresses(requested_url)

    driver.get(requested_url)

    WebDriverWait(
        driver,
        cfg.wait_timeout_sec,
    ).until(
        EC.presence_of_element_located(wait_locator)
    )

    final_url = driver.current_url
    validate_final_url(final_url, cfg)

    title = (driver.title or "").strip()

    try:
        body = driver.find_element(By.TAG_NAME, "body")
    except NoSuchElementException as exc:
        raise ExtractionError("Page does not contain a body element") from exc

    text = " ".join(body.text.split())

    if len(text) < cfg.min_text_length:
        raise ExtractionError(
            f"Extracted text too short: {len(text)} characters"
        )

    html = driver.page_source

    parsed_final = urlparse(final_url)

    row = OntologyDatasetRow(
        record_id=record_id,
        url=target.url,
        final_url=final_url,
        domain=parsed_final.hostname or "",
        ontology_class=target.ontology_class,
        title=title,
        text=text,
        metadata={
            "requested_url": requested_url,
            "final_url": final_url,
            "wait_locator": [
                wait_locator[0],
                wait_locator[1],
            ],
            "text_length": len(text),
            "html_length": len(html),
        },
        scraped_at=utc_now(),
    )

    return row, html


# ============================================================
# EXPORTS
# ============================================================

def export_jsonl(
    records: list[OntologyDatasetRow],
    output_path: Path,
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    content = "\n".join(
        record.model_dump_json()
        for record in records
    )

    if content:
        content += "\n"

    atomic_write_text(output_path, content)


def export_csv(
    records: list[OntologyDatasetRow],
    output_path: Path,
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    fieldnames = list(OntologyDatasetRow.model_fields.keys())
    temp_path = output_path.with_name(output_path.name + ".tmp")

    with temp_path.open(
        "w",
        encoding="utf-8-sig",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames,
            quoting=csv.QUOTE_ALL,
        )
        writer.writeheader()

        for record in records:
            data = record.model_dump(mode="json")
            data["metadata"] = json.dumps(
                data["metadata"],
                ensure_ascii=False,
            )
            writer.writerow(data)

    os.replace(temp_path, output_path)


def export_all(
    database: ScraperDatabase,
    cfg: ScraperConfig,
    logger: logging.Logger,
) -> None:
    records = database.get_records()

    export_jsonl(records, cfg.jsonl_path)
    export_csv(records, cfg.csv_path)

    logger.info(
        "Exported %d records to JSONL and CSV",
        len(records),
    )


# ============================================================
# RETRY / RECOVERY
# ============================================================

def retry_delay(attempt: int) -> float:
    exponential = min(2 ** attempt, 30)
    return exponential + random.uniform(0.1, 1.0)


def recover_driver(
    driver: webdriver.Chrome | None,
    cfg: ScraperConfig,
    logger: logging.Logger,
) -> webdriver.Chrome:
    if driver is not None:
        try:
            driver.quit()
        except WebDriverException:
            pass

    logger.warning("Restarting Chrome session")
    return create_driver(cfg)


# ============================================================
# MAIN PIPELINE
# ============================================================

def run_scraper(
    targets: Iterable[ScrapeTarget],
    cfg: ScraperConfig,
    wait_locator: tuple[str, str] = (By.TAG_NAME, "body"),
) -> None:

    logger = configure_logging(cfg.log_path)
    database = ScraperDatabase(cfg.database_path)

    target_list = list(targets)

    # Validate and normalize all supplied targets before inserting them.
    valid_targets: list[ScrapeTarget] = []

    for target in target_list:
        try:
            validate_url(str(target.url), cfg)
            valid_targets.append(target)
        except (URLValidationError, ValidationError) as exc:
            logger.error("Rejected target %s: %s", target.url, exc)

    database.add_targets(valid_targets)

    if cfg.retry_failed_jobs:
        database.reset_failed_jobs()

    pending_jobs = database.get_pending_jobs()

    stats = {
        "success": 0,
        "skipped_or_rejected": len(target_list) - len(valid_targets),
        "failed": 0,
        "browser_restarts": 0,
    }

    logger.info(
        "Starting scraper: %d targets, %d pending jobs",
        len(target_list),
        len(pending_jobs),
    )

    driver: webdriver.Chrome | None = None

    try:
        if pending_jobs:
            driver = create_driver(cfg)

        for job in pending_jobs:
            record_id = job["record_id"]

            target = ScrapeTarget(
                url=job["url"],
                ontology_class=job["ontology_class"],
            )

            completed = False

            for attempt in range(1, cfg.total_attempts + 1):
                database.start_attempt(record_id)

                try:
                    if driver is None:
                        driver = create_driver(cfg)

                    row, html = extract_page(
                        driver=driver,
                        target=target,
                        record_id=record_id,
                        cfg=cfg,
                        wait_locator=wait_locator,
                    )

                    raw_path = save_raw_html(
                        cfg.raw_html_dir,
                        record_id,
                        html,
                    )

                    # Database transaction records successful completion.
                    database.mark_success(row, raw_path)

                    stats["success"] += 1
                    completed = True

                    logger.info(
                        "SUCCESS | %s | %s | %d chars",
                        target.url,
                        target.ontology_class,
                        len(row.text),
                    )
                    break

                except (TimeoutException, WebDriverException) as exc:
                    logger.warning(
                        "Transient browser failure | attempt %d/%d | %s | %s",
                        attempt,
                        cfg.total_attempts,
                        target.url,
                        exc,
                    )

                    try:
                        driver = recover_driver(
                            driver,
                            cfg,
                            logger,
                        )
                        stats["browser_restarts"] += 1
                    except WebDriverException as restart_exc:
                        driver = None
                        logger.exception(
                            "Could not restart Chrome: %s",
                            restart_exc,
                        )

                    if attempt < cfg.total_attempts:
                        time.sleep(retry_delay(attempt))

                except (ExtractionError, URLValidationError, ValidationError) as exc:
                    logger.error(
                        "Permanent failure | %s | %s",
                        target.url,
                        exc,
                    )
                    break

                except Exception as exc:
                    # Unexpected exceptions are recorded rather than silently
                    # terminating the whole batch.
                    logger.exception(
                        "Unexpected failure | %s | %s",
                        target.url,
                        exc,
                    )
                    break

            if not completed:
                database.mark_failed(
                    record_id,
                    "Failed after processing attempts; inspect scraper.log",
                )
                stats["failed"] += 1

            time.sleep(
                random.uniform(
                    cfg.min_delay_sec,
                    cfg.max_delay_sec,
                )
            )

    finally:
        if driver is not None:
            try:
                driver.quit()
            except WebDriverException:
                logger.warning("Error while closing Chrome")

        # Exports are rebuilt from the database, preventing duplicate rows
        # when the scraper is restarted.
        export_all(database, cfg, logger)

        logger.info("Run statistics: %s", stats)
        logger.info("Database statistics: %s", database.get_stats())


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    config = ScraperConfig(
        allowed_domains=["selenium.dev"],
        headless=True,
        max_retries_per_url=2,
        retry_failed_jobs=False,
    )

    targets = [
        ScrapeTarget(
            url="https://www.selenium.dev/documentation/webdriver/",
            ontology_class="webdriver_docs",
        ),
    ]

    run_scraper(
        targets=targets,
        cfg=config,
        wait_locator=(By.TAG_NAME, "main"),
    )
