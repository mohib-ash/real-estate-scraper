
import json
import re
from pathlib import Path
from urllib.parse import urljoin, urlsplit

from firecrawl import Firecrawl
from utils.config import settings
from utils.schemas import PropertyListing


firecrawl = Firecrawl(api_key=settings.fire_claw_api)
OUTPUT_DIR = Path("scraped_data")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
BASE_URL = "https://emirates.estate"
CATEGORY_URL = f"{BASE_URL}/property/"
PROPERTY_PATTERN = re.compile(
    r"^/property/o\d{6}/?$",
    re.IGNORECASE,
)



def scrape(url: str) -> str | None:
    try:
        result = firecrawl.scrape(
            url,
            formats=["markdown"],
        )
        if not result or not result.markdown:
            return None

        return result.markdown
    except Exception as e:
        print(f"Scraping failed for {url}: {e}")
        return None


def extract_property(url: str) -> PropertyListing | None:
    try:
        result = firecrawl.scrape(
            url,
            formats=[
                {
                    "type": "json",
                    "schema": PropertyListing.model_json_schema(),
                }
            ],
        )
        if not result or not result.model_dump_json():
            return None
        return PropertyListing.model_validate(result.model_dump_json())
    except Exception as e:
        print(f"Extraction failed for {url}: {e}")
        return None

def extract_property_urls(markdown: str) -> list[str]:
    discovered_urls = set()

    # Find Markdown links and absolute URLs.
    link_pattern = re.compile(
        r"https?://[^\s)>\]]+|"
        r"\]\((/[^)\s]+)\)"
    )

    for match in link_pattern.finditer(markdown):
        candidate = match.group(0)

        # Extract the URL from Markdown link syntax.
        if candidate.startswith("]("):
            candidate = candidate[2:-1]

        absolute_url = urljoin(BASE_URL, candidate)
        parsed = urlsplit(absolute_url)

        # Only accept URLs from the target domain.
        if parsed.netloc.lower() not in {
            "emirates.estate",
            "www.emirates.estate",
        }:
            continue

        # Ignore query strings and fragments.
        path = parsed.path
        if PROPERTY_PATTERN.fullmatch(path):
            discovered_urls.add(
                f"{BASE_URL}{path}"
            )
    return sorted(discovered_urls)

def save_markdown(content: str, filename: str) -> Path:
    output_path = OUTPUT_DIR / filename
    output_path.write_text(
        content,
        encoding="utf-8",
    )
    return output_path

def save_urls(
    urls: list[str],
    filename: str = "property_urls.txt",
) -> Path:
    output_path = OUTPUT_DIR / filename
    output_path.write_text(
        "\n".join(urls),
        encoding="utf-8",
    )
    return output_path

def save_properties(
    properties: list[PropertyListing],
    filename: str = "properties.json",
) -> Path:
    output_path = OUTPUT_DIR / filename
    output_path.write_text(
        json.dumps(
            [p.model_dump(mode="json") for p in properties],
            indent=4,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    return output_path


if __name__ == "__main__":
    print("Scraping Emirates Estate catalogue...")

    markdown = scrape(CATEGORY_URL)
    if not markdown:
        print("Could not retrieve catalogue.")
        raise SystemExit(1)

    markdown_path = save_markdown(markdown, "all_properties.md")
    print(f"Markdown saved: {markdown_path.resolve()}")

    property_urls = extract_property_urls(markdown)
    urls_path = save_urls(property_urls)
    print(f"Discovered {len(property_urls)} URLs.")
    print(f"URLs saved: {urls_path.resolve()}")

    properties = []

    for index, property_url in enumerate(property_urls[:10], start=1):
        print(f"\n[{index}/10] Extracting: {property_url}")

        property_data = extract_property(property_url)

        if property_data:
            properties.append(property_data)
            print(f"Successfully extracted: {property_data.listing_id}")
        else:
            print("Extraction failed; skipping.")

    json_path = save_properties(properties)

    print(f"\nCompleted: {len(properties)}/10 properties extracted.")
    print(f"JSON saved: {json_path.resolve()}")
