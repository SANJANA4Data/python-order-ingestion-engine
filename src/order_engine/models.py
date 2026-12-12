"""
Typed dataclasses/Pydantic models with strict validation rules for order ingestion.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from enum import Enum
from typing import Optional, Literal
from pydantic import BaseModel, Field, field_validator, model_validator, ConfigDict


class OrderStatus(str, Enum):
    """Valid order statuses with state machine transitions."""
    PENDING = "PENDING"
    CONFIRMED = "CONFIRMED"
    PROCESSING = "PROCESSING"
    SHIPPED = "SHIPPED"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"
    REFUNDED = "REFUNDED"

    @classmethod
    def can_transition(cls, from_status: OrderStatus, to_status: OrderStatus) -> bool:
        """Check if a status transition is valid."""
        return to_status in VALID_TRANSITIONS.get(from_status, set())


# Valid transitions: from -> set of allowed next states
# Defined after class so we can reference OrderStatus
VALID_TRANSITIONS: dict[OrderStatus, set[OrderStatus]] = {
    OrderStatus.PENDING: {OrderStatus.CONFIRMED, OrderStatus.CANCELLED},
    OrderStatus.CONFIRMED: {OrderStatus.PROCESSING, OrderStatus.CANCELLED},
    OrderStatus.PROCESSING: {OrderStatus.SHIPPED, OrderStatus.CANCELLED},
    OrderStatus.SHIPPED: {OrderStatus.DELIVERED, OrderStatus.CANCELLED},
    OrderStatus.DELIVERED: {OrderStatus.REFUNDED},
    OrderStatus.CANCELLED: set(),
    OrderStatus.REFUNDED: set(),
}


class Currency(str, Enum):
    """Supported currencies with ISO 4217 codes."""
    USD = "USD"
    EUR = "EUR"
    GBP = "GBP"
    JPY = "JPY"
    CAD = "CAD"
    AUD = "AUD"

    @classmethod
    def normalize(cls, value: str) -> Currency:
        """Normalize currency string to standard ISO code."""
        normalized = value.strip().upper()
        try:
            return cls(normalized)
        except ValueError:
            # Try common aliases
            aliases = {
                "US$": cls.USD,
                "$": cls.USD,
                "€": cls.EUR,
                "£": cls.GBP,
                "¥": cls.JPY,
            }
            if normalized in aliases:
                return aliases[normalized]
            raise ValueError(f"Unsupported currency: {value}")


# Regex patterns for validation
EMAIL_PATTERN = re.compile(r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$')
SKU_PATTERN = re.compile(r'^[A-Z]{2,4}-\d{4,6}-[A-Z0-9]{2,4}$')
ISO_TIMESTAMP_PATTERN = re.compile(
    r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?$'
)


class OrderEvent(BaseModel):
    """
    Represents a single order status change event.
    Immutable after creation (frozen=True).
    """
    model_config = ConfigDict(frozen=True, extra='forbid')

    event_id: str = Field(..., min_length=1, max_length=64, description="Unique event identifier")
    order_id: str = Field(..., min_length=1, max_length=64, description="Order identifier")
    customer_id: str = Field(..., min_length=1, max_length=64, description="Customer identifier")
    customer_email: str = Field(..., min_length=1, max_length=254, description="Customer email")
    sku: str = Field(..., min_length=1, max_length=32, description="Product SKU")
    quantity: int = Field(..., gt=0, description="Quantity ordered (must be positive)")
    unit_price: Decimal = Field(..., gt=0, description="Unit price (must be positive)")
    currency: Currency = Field(..., description="ISO 4217 currency code")
    status: OrderStatus = Field(..., description="Order status")
    timestamp: datetime = Field(..., description="Event timestamp in UTC")
    metadata: dict = Field(default_factory=dict, description="Additional metadata")

    @field_validator('status', mode='before')
    @classmethod
    def normalize_status(cls, v: str) -> str:
        """Normalize status to uppercase."""
        if isinstance(v, str):
            return v.upper()
        return v

    @field_validator('customer_email')
    @classmethod
    def validate_email(cls, v: str) -> str:
        """Validate email format."""
        if not EMAIL_PATTERN.match(v):
            raise ValueError(f"Invalid email format: {v}")
        return v.lower()

    @field_validator('sku')
    @classmethod
    def validate_sku(cls, v: str) -> str:
        """Validate SKU format (e.g., ELEC-12345-AB)."""
        if not SKU_PATTERN.match(v):
            raise ValueError(f"Invalid SKU format: {v}. Expected format: CAT-12345-ABC")
        return v.upper()

    @field_validator('unit_price', mode='before')
    @classmethod
    def normalize_price(cls, v: str | float | Decimal) -> Decimal:
        """Normalize price to Decimal with 2 decimal places."""
        if isinstance(v, str):
            # Remove currency symbols and commas
            v = re.sub(r'[^\d.-]', '', v)
        decimal_value = Decimal(str(v))
        # Round to 2 decimal places
        return decimal_value.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)

    @field_validator('currency', mode='before')
    @classmethod
    def normalize_currency(cls, v: str) -> Currency:
        """Normalize currency to standard ISO code."""
        return Currency.normalize(v)

    @field_validator('timestamp', mode='before')
    @classmethod
    def parse_timestamp(cls, v: str | datetime) -> datetime:
        """Parse timestamp string to UTC datetime."""
        if isinstance(v, datetime):
            if v.tzinfo is None:
                return v.replace(tzinfo=timezone.utc)
            return v.astimezone(timezone.utc)

        if isinstance(v, str):
            v = v.strip()
            # Try ISO format first
            if ISO_TIMESTAMP_PATTERN.match(v):
                # Handle Z suffix
                if v.endswith('Z'):
                    v = v[:-1] + '+00:00'
                # Handle missing timezone offset colon
                if re.match(r'.*[+-]\d{4}$', v):
                    v = v[:-2] + ':' + v[-2:]
                return datetime.fromisoformat(v).astimezone(timezone.utc)

            # Try common formats
            formats = [
                '%Y-%m-%d %H:%M:%S',
                '%Y-%m-%d %H:%M:%S.%f',
                '%Y/%m/%d %H:%M:%S',
                '%d-%m-%Y %H:%M:%S',
                '%Y-%m-%d',
            ]
            for fmt in formats:
                try:
                    dt = datetime.strptime(v, fmt)
                    return dt.replace(tzinfo=timezone.utc)
                except ValueError:
                    continue

        raise ValueError(f"Unable to parse timestamp: {v}")

    @model_validator(mode='after')
    def validate_cross_fields(self) -> OrderEvent:
        """Cross-field validation."""
        # Validate total amount doesn't exceed reasonable limits
        total = self.unit_price * self.quantity
        if total > Decimal('1000000'):
            raise ValueError(f"Order total {total} exceeds maximum allowed")
        return self

    def compute_hash(self) -> str:
        """Compute deterministic hash for idempotency checking."""
        import hashlib
        data = f"{self.event_id}|{self.order_id}|{self.status.value}|{self.timestamp.isoformat()}"
        return hashlib.sha256(data.encode()).hexdigest()[:16]


class BatchHeader(BaseModel):
    """Batch metadata for tracking ingestion."""
    model_config = ConfigDict(frozen=True, extra='forbid')

    batch_id: str = Field(..., min_length=1, max_length=64)
    source: str = Field(..., min_length=1, max_length=128)
    record_count: int = Field(..., ge=0)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    checksum: str = Field(..., min_length=1, max_length=64)


class DLQRecord(BaseModel):
    """Dead-letter queue record for failed validations."""
    model_config = ConfigDict(frozen=True)

    id: int = Field(default=0)
    event_id: str = Field(..., min_length=1)
    order_id: str = Field(..., min_length=1)
    raw_data: str = Field(..., description="Original raw input data")
    error_code: str = Field(..., min_length=1, max_length=64)
    error_message: str = Field(..., min_length=1)
    failed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    retry_count: int = Field(default=0, ge=0)
    resolved_at: Optional[datetime] = Field(default=None)
    resolution_note: Optional[str] = Field(default=None)


# Type aliases for convenience
OrderEventDict = dict[str, any]
ValidationResult = tuple[bool, Optional[str]]  # (is_valid, error_message)


@dataclass
class IngestionStats:
    """Statistics for a batch ingestion run."""
    total_records: int = 0
    valid_records: int = 0
    invalid_records: int = 0
    duplicate_events: int = 0
    duplicate_batches: int = 0
    dlq_records: int = 0
    processing_time_ms: float = 0.0

    def to_dict(self) -> dict:
        return {
            'total_records': self.total_records,
            'valid_records': self.valid_records,
            'invalid_records': self.invalid_records,
            'duplicate_events': self.duplicate_events,
            'duplicate_batches': self.duplicate_batches,
            'dlq_records': self.dlq_records,
            'processing_time_ms': self.processing_time_ms,
        }