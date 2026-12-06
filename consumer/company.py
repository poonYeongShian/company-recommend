"""The stored company and the rule for merging an incoming event into it.

Delivery is at-least-once and not ordered, so the rule is: for each field, the latest non-blank value by source
`updatedAt` wins, whatever order the events arrive in. Applying the same event twice, or the same events in a
different order, ends in the same state.

Each field carries its own timestamp. With one timestamp per company, an older event that fills a blank field
would claim the newest timestamp, and a middle-aged event arriving afterwards would be wrongly ignored.
"""

from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Final, Literal

import numpy as np

from consumer.parsing import CompanyEvent

Status = Literal["active", "struck_off"]
_DATA_FIELDS: Final = ("name", "description", "industry", "state")


@dataclass(frozen=True, slots=True)
class Company:
    registration_number: str
    name: str | None = None
    description: str | None = None
    industry: str | None = None
    state: str | None = None
    status: Status = "active"
    field_updated_at: dict[str, datetime] = field(default_factory=dict)  # source timestamp of each field above
    status_updated_at: datetime | None = None  # latest event of any kind, which is what decides `status`
    embedded_text: str | None = None  # the exact text `embedding` was computed from
    embedding: np.ndarray | None = None  # only set when it still has to be written to the database


def merge(existing: Company | None, event: CompanyEvent) -> Company:
    """Return the company after applying `event`. Never lets an older value override a newer one."""
    company = existing or Company(event.registration_number)  # Use the stored company, or start a new record.

    if event.kind == "upserted":  # Only upsert events provide company field values.
        versions = dict(company.field_updated_at)  # Copy timestamps so the original record stays unchanged.
        for name in _DATA_FIELDS:  # Check name, description, industry, and state separately.
            incoming = getattr(event, name)  # Read this field's value from the event.
            if incoming is None:  # blank means "not provided", never "erase"
                continue
            # Accept newer values; equal timestamps use a consistent text comparison.
            if _wins(incoming, event.updated_at, getattr(company, name), versions.get(name)):
                company = replace(company, **{name: incoming})  # Create a copy with this field updated.
                versions[name] = event.updated_at  # Remember the accepted value's source timestamp.
        company = replace(company, field_updated_at=versions)  # Attach the updated field timestamps.

    # Update status only when no status timestamp exists or this event is newer.
    if company.status_updated_at is None or event.updated_at > company.status_updated_at:
        status: Status = "struck_off" if event.kind == "struck_off" else "active"
        company = replace(company, status=status, status_updated_at=event.updated_at)

    return company  # Return the merged record; saving to PostgreSQL happens later.


def _wins(incoming: str, incoming_at: datetime, current: str | None, current_at: datetime | None) -> bool:
    if current is None or current_at is None or incoming_at > current_at:
        return True
    # Same timestamp, different values: pick one deterministically so arrival order cannot matter.
    return incoming_at == current_at and incoming > current


def embedding_text(company: Company) -> str | None:
    """What gets embedded: the business description, or name and industry when the registry sent none."""
    if company.description: #The company's business description, as one string, for example "Coffee shop selling pastries".
        return company.description
    if company.name: #If there is no description, it uses "{name}. {industry}", for example "Acme. Retail".
        return f"{company.name}. {company.industry}" if company.industry else company.name #If there is no name either, it uses the name alone. If there is nothing at all, the company is not embedded.
    return None
