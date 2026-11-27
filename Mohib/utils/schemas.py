
from pydantic import BaseModel, Field
from typing import Literal


class ExtraAttribute(BaseModel):
    name: str
    value: str | None = None


class PropertyListing(BaseModel):
    # Identification
    listing_id: str | None = None
    title: str | None = None
    listing_url: str | None = None

    # Property information
    property_type: str | None = None
    listing_type: str | None = None  # Sale, Rent, etc.
    price: float | None = None
    currency: str | None = None
    bedrooms: str | None = None
    bedroom_type: str | None = None  # Studio, 1-bedroom, etc.
    bathrooms: str | None = None
    area: float | None = None
    area_unit: str | None = None

    # Location
    location: str | None = None
    city: str | None = None
    community: str | None = None
    address: str | None = None
    latitude: float | None = None
    longitude: float | None = None

    # Description
    description: str | None = None
    raw_source_text: str | None = None

    # Contact / Agent
    agent_name: str | None = None
    agency_name: str | None = None
    phone_number: str | None = None
    email: str | None = None

    # Data quality
    data_quality: Literal["complete", "partial", "uncertain"] = "partial"
    extraction_notes: list[str] = Field(default_factory=list)

    # Additional information
    extra: list[ExtraAttribute] = Field(default_factory=list)
