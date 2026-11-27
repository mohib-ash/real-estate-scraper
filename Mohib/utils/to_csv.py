import csv
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse


def clean_val(val: Any) -> str:
    if val is None:
        return ""
    s = " ".join(str(val).split()).strip()
    return "" if s.lower() in {"none", "null", "n/a", "na", "undefined"} else s


def normalize_listing_type(raw: Any) -> str:
    s = clean_val(raw).lower().replace("_", " ")
    if "sale" in s:
        return "For Sale"
    if "rent" in s:
        return "For Rent"
    return clean_val(raw)


def normalize_area_unit(raw: Any) -> str:
    s = clean_val(raw).lower()
    if s in {"m²", "sqm", "sq.m.", "sq.m", "m2"}:
        return "sqm"
    if s in {"sqft", "sq.ft.", "sq.ft", "sq. ft", "ft²"}:
        return "sqft"
    return clean_val(raw)


def json_to_csv(json_path: Path, csv_path: Path) -> int:
    records = json.loads(json_path.read_text(encoding="utf-8"))
    if not isinstance(records, list):
        raise ValueError("Expected top-level JSON array of property objects.")

    headers = [
        "listing_id",
        "domain",
        "listing_url",
        "title",
        "property_type",
        "listing_type",
        "price",
        "currency",
        "bedrooms",
        "bathrooms",
        "area",
        "area_unit",
        "location",
        "city",
        "community",
        "address",
        "description",
        "agent_name",
        "agency_name",
        "phone_number",
        "email",
        "extra_attributes",
        "imported_at",
    ]

    csv_path.parent.mkdir(parents=True, exist_ok=True)
    imported_at = datetime.now(timezone.utc).isoformat()
    rows_written = 0

    with csv_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=headers, quoting=csv.QUOTE_ALL)
        writer.writeheader()

        for item in records:
            url = clean_val(item.get("listing_url"))
            domain = urlparse(url).netloc.removeprefix("www.") if url else ""

            # Flatten the "extra" list of {"name": ..., "value": ...} dicts into "Key: Value | Key2: Value2"
            extra_list = item.get("extra") or []
            extra_parts = []
            if isinstance(extra_list, list):
                for entry in extra_list:
                    if isinstance(entry, dict):
                        k = clean_val(entry.get("name"))
                        v = clean_val(entry.get("value"))
                        if k and v:
                            extra_parts.append(f"{k}: {v}")

            # Filter out URLs mistakenly extracted into the email field
            raw_email = clean_val(item.get("email"))
            email = "" if raw_email.startswith(("http://", "https://")) else raw_email

            writer.writerow(
                {
                    "listing_id": clean_val(item.get("listing_id")),
                    "domain": domain,
                    "listing_url": url,
                    "title": clean_val(item.get("title")),
                    "property_type": clean_val(item.get("property_type")),
                    "listing_type": normalize_listing_type(item.get("listing_type")),
                    "price": clean_val(item.get("price")),
                    "currency": clean_val(item.get("currency")),
                    "bedrooms": clean_val(item.get("bedrooms")),
                    "bathrooms": clean_val(item.get("bathrooms")),
                    "area": clean_val(item.get("area")),
                    "area_unit": normalize_area_unit(item.get("area_unit")),
                    "location": clean_val(item.get("location")),
                    "city": clean_val(item.get("city")),
                    "community": clean_val(item.get("community")),
                    "address": clean_val(item.get("address")),
                    "description": clean_val(item.get("description")),
                    "agent_name": clean_val(item.get("agent_name")),
                    "agency_name": clean_val(item.get("agency_name")),
                    "phone_number": clean_val(item.get("phone_number")),
                    "email": email,
                    "extra_attributes": " | ".join(extra_parts),
                    "imported_at": imported_at,
                }
            )
            rows_written += 1

    return rows_written


if __name__ == "__main__":
    base_dir = Path(__file__).resolve().parent.parent
    json_file = base_dir / "scraped_data" / "properties.json"
    csv_file = base_dir / "scraped_data" / "properties.csv"

    count = json_to_csv(json_file, csv_file)
    print(f"Saved {count} rows to {csv_file}")