"""
Tests for order validation logic: valid email/SKU formats, positive quantities,
currency normalization, UTC timestamp parsing, and state-machine validation.
"""
import pytest
from decimal import Decimal
from datetime import datetime, timezone, timedelta

from order_engine.models import (
    OrderEvent,
    OrderStatus,
    Currency,
)
from order_engine.pipeline import OrderValidator, BatchProcessor, ValidationContext


def _make_event(**overrides) -> OrderEvent:
    """Build a valid OrderEvent, with optional field overrides."""
    defaults = {
        "event_id": "EVT-TEST-001",
        "order_id": "ORD-TEST-001",
        "customer_id": "CUST-001",
        "customer_email": "test@example.com",
        "sku": "ELEC-10001-AB",
        "quantity": 1,
        "unit_price": "29.99",
        "currency": "USD",
        "status": "PENDING",
        "timestamp": "2024-01-15T10:30:00Z",
    }
    defaults.update(overrides)
    return OrderEvent(**defaults)


class TestEmailValidation:
    """Tests for email format validation."""

    def test_valid_emails(self):
        """Test various valid email formats."""
        valid_emails = [
            "user@example.com",
            "user.name@example.com",
            "user+tag@example.co.uk",
            "user123@sub.domain.example.com",
            "a@b.co",
            "test_email@domain.org",
        ]
        for email in valid_emails:
            event = _make_event(customer_email=email)
            assert event.customer_email == email.lower()

    def test_invalid_emails(self):
        """Test various invalid email formats."""
        invalid_emails = [
            "notanemail",
            "@nodomain.com",
            "noatsign.com",
            "spaces in@email.com",
            "double@@domain.com",
            "trailingdot@domain.com.",
            "user@",
            "@domain",
        ]
        for email in invalid_emails:
            with pytest.raises(ValueError, match="Invalid email format"):
                _make_event(customer_email=email)

    def test_overlong_email_fails_length_constraint(self):
        """Over-long emails fail the max-length constraint."""
        with pytest.raises(ValueError):
            _make_event(customer_email="a" * 300 + "@domain.com")

    def test_empty_email_rejected(self):
        """Empty email fails min-length constraint."""
        with pytest.raises(ValueError):
            _make_event(customer_email="")

    def test_email_case_normalization(self):
        """Test that emails are normalized to lowercase."""
        event = _make_event(customer_email="User@Example.COM")
        assert event.customer_email == "user@example.com"


class TestSKUValidation:
    """Tests for SKU format validation."""

    def test_valid_skus(self):
        """Test valid SKU formats."""
        valid_skus = [
            "ELEC-10001-AB",
            "CLTH-20001-GH",
            "HOME-30001-MN",
            "SPRT-40001-ST",
            "BOOK-50001-YZ",
            "TOOL-999999-XYZ",
        ]
        for sku in valid_skus:
            event = _make_event(sku=sku)
            assert event.sku == sku.upper()

    def test_invalid_skus(self):
        """Test invalid SKU formats."""
        invalid_skus = [
            "INVALID",
            "ELEC-10001",  # missing suffix
            "ELEC-10001-ABCD-EFGH",  # too many parts
            "123-456",  # no letters
            "ELEC-ABCD-EF",  # non-numeric middle
        ]
        for sku in invalid_skus:
            with pytest.raises(ValueError, match="Invalid SKU format"):
                _make_event(sku=sku)

    def test_empty_sku_fails_length_constraint(self):
        """Empty SKUs fail the min-length constraint."""
        with pytest.raises(ValueError):
            _make_event(sku="")

    def test_lowercase_sku_rejected(self):
        """Lowercase SKUs fail the strict pattern (must be uppercase)."""
        with pytest.raises(ValueError, match="Invalid SKU format"):
            _make_event(sku="elec-10001-ab")

    def test_overlong_sku_fails_length_constraint(self):
        """Over-long SKUs fail the max-length constraint."""
        with pytest.raises(ValueError):
            _make_event(sku="TOOLONG-12345678901234567890-ABCD")


class TestQuantityValidation:
    """Tests for quantity validation."""

    def test_positive_quantities(self):
        """Test valid positive quantities."""
        for qty in [1, 2, 5, 10, 100, 1000]:
            event = _make_event(quantity=qty)
            assert event.quantity == qty

    def test_zero_quantity_rejected(self):
        """Test that zero quantity is rejected."""
        with pytest.raises(ValueError):
            _make_event(quantity=0)

    def test_negative_quantity_rejected(self):
        """Test that negative quantities are rejected."""
        for qty in [-1, -5, -10, -100]:
            with pytest.raises(ValueError):
                _make_event(quantity=qty)


class TestPriceValidation:
    """Tests for price validation and normalization."""

    def test_valid_prices(self):
        """Test valid price formats."""
        test_cases = [
            ("29.99", Decimal("29.99")),
            ("100", Decimal("100.00")),
            ("0.01", Decimal("0.01")),
            ("999.99", Decimal("999.99")),
            (Decimal("49.99"), Decimal("49.99")),
            ("$29.99", Decimal("29.99")),
            ("£100.00", Decimal("100.00")),
        ]
        for input_price, expected in test_cases:
            event = _make_event(unit_price=input_price)
            assert event.unit_price == expected, f"Failed for input: {input_price}"

    def test_price_rounding(self):
        """Test price rounding to 2 decimal places."""
        event = _make_event(unit_price="29.999")
        assert event.unit_price == Decimal("30.00")

        event = _make_event(unit_price="29.994")
        assert event.unit_price == Decimal("29.99")

    def test_zero_price_rejected(self):
        """Test that zero price is rejected."""
        with pytest.raises(ValueError):
            _make_event(unit_price="0")

    def test_negative_price_rejected(self):
        """Test that negative prices are rejected."""
        with pytest.raises(ValueError):
            _make_event(unit_price="-10.00")


class TestCurrencyNormalization:
    """Tests for currency normalization."""

    def test_valid_currencies(self):
        """Test valid ISO currency codes."""
        for currency in ["USD", "EUR", "GBP", "JPY", "CAD", "AUD"]:
            event = _make_event(currency=currency)
            assert event.currency == Currency(currency)

    def test_currency_aliases(self):
        """Test currency symbol aliases."""
        aliases = {
            "$": Currency.USD,
            "€": Currency.EUR,
            "£": Currency.GBP,
            "¥": Currency.JPY,
        }
        for alias, expected in aliases.items():
            event = _make_event(currency=alias)
            assert event.currency == expected

    def test_currency_case_insensitive(self):
        """Test currency codes are case insensitive."""
        event = _make_event(currency="usd")
        assert event.currency == Currency.USD

        event = _make_event(currency="Eur")
        assert event.currency == Currency.EUR

    def test_invalid_currency_rejected(self):
        """Test that invalid currencies are rejected."""
        with pytest.raises(ValueError, match="Unsupported currency"):
            _make_event(currency="XYZ")


class TestTimestampParsing:
    """Tests for UTC timestamp parsing."""

    def test_iso_format_with_z(self):
        """Test ISO format with Z suffix."""
        event = _make_event(timestamp="2024-01-15T10:30:00Z")
        assert event.timestamp == datetime(2024, 1, 15, 10, 30, 0, tzinfo=timezone.utc)

    def test_iso_format_with_offset(self):
        """Test ISO format with timezone offset."""
        event = _make_event(timestamp="2024-01-15T10:30:00+05:00")
        assert event.timestamp == datetime(2024, 1, 15, 5, 30, 0, tzinfo=timezone.utc)

    def test_iso_format_without_colon_offset(self):
        """Test ISO format with offset without colon."""
        event = _make_event(timestamp="2024-01-15T10:30:00+0500")
        assert event.timestamp == datetime(2024, 1, 15, 5, 30, 0, tzinfo=timezone.utc)

    def test_iso_format_with_microseconds(self):
        """Test ISO format with microseconds."""
        event = _make_event(timestamp="2024-01-15T10:30:00.123456Z")
        assert event.timestamp == datetime(2024, 1, 15, 10, 30, 0, 123456, tzinfo=timezone.utc)

    def test_common_formats(self):
        """Test other common timestamp formats."""
        formats = [
            ("2024-01-15 10:30:00", datetime(2024, 1, 15, 10, 30, 0, tzinfo=timezone.utc)),
            ("2024-01-15 10:30:00.123", datetime(2024, 1, 15, 10, 30, 0, 123000, tzinfo=timezone.utc)),
            ("2024/01/15 10:30:00", datetime(2024, 1, 15, 10, 30, 0, tzinfo=timezone.utc)),
            ("2024-01-15", datetime(2024, 1, 15, 0, 0, 0, tzinfo=timezone.utc)),
        ]
        for input_ts, expected in formats:
            event = _make_event(timestamp=input_ts)
            assert event.timestamp == expected, f"Failed for: {input_ts}"

    def test_datetime_object_passthrough(self):
        """Test that datetime objects are passed through with UTC."""
        dt = datetime(2024, 1, 15, 10, 30, 0)
        event = _make_event(timestamp=dt)
        assert event.timestamp == dt.replace(tzinfo=timezone.utc)

        dt_aware = datetime(2024, 1, 15, 10, 30, 0, tzinfo=timezone.utc)
        event = _make_event(timestamp=dt_aware)
        assert event.timestamp == dt_aware

    def test_invalid_timestamps_rejected(self):
        """Test that invalid timestamps are rejected."""
        invalid = [
            "not-a-timestamp",
            "2024-13-45 25:70:70",
            "yesterday",
            "2024/13/01",
            "Jan 32, 2024",
        ]
        for ts in invalid:
            with pytest.raises(ValueError):
                _make_event(timestamp=ts)

    def test_empty_timestamp_rejected(self):
        """Empty timestamp fails min-length constraint."""
        with pytest.raises(ValueError):
            _make_event(timestamp="")

    def test_invalid_hour_timestamp_rejected(self):
        """Out-of-range hour is rejected."""
        with pytest.raises(ValueError):
            _make_event(timestamp="2024-01-01T25:00:00Z")


class TestCrossFieldValidation:
    """Tests for cross-field validation."""

    def test_total_amount_limit(self):
        """Test that total amount exceeding limit is rejected."""
        with pytest.raises(ValueError, match="exceeds maximum allowed"):
            _make_event(quantity=10000, unit_price="200")

    def test_valid_total_amount(self):
        """Test valid total amounts."""
        event = _make_event(quantity=10, unit_price="1000")
        assert event.unit_price * event.quantity == Decimal("10000.00")


class TestStateMachineValidation:
    """Tests for order status state machine validation."""

    def setup_method(self):
        """Set up validator with empty context."""
        self.context = ValidationContext(
            order_states={},
            seen_event_hashes=set(),
            seen_batch_checksums=set(),
            seen_event_ids=set(),
        )
        self.validator = OrderValidator(self.context)

    def test_valid_transitions(self):
        """Test all valid status transitions."""
        valid_transitions = [
            (OrderStatus.PENDING, OrderStatus.CONFIRMED),
            (OrderStatus.PENDING, OrderStatus.CANCELLED),
            (OrderStatus.CONFIRMED, OrderStatus.PROCESSING),
            (OrderStatus.CONFIRMED, OrderStatus.CANCELLED),
            (OrderStatus.PROCESSING, OrderStatus.SHIPPED),
            (OrderStatus.PROCESSING, OrderStatus.CANCELLED),
            (OrderStatus.SHIPPED, OrderStatus.DELIVERED),
            (OrderStatus.SHIPPED, OrderStatus.CANCELLED),
            (OrderStatus.DELIVERED, OrderStatus.REFUNDED),
        ]

        for i, (from_status, to_status) in enumerate(valid_transitions):
            self.context.order_states[f"ORD-{i:03d}"] = from_status
            event = _make_event(event_id=f"EVT-V{i:03d}", order_id=f"ORD-{i:03d}", status=to_status)
            is_valid, error_code, error_msg = self.validator.validate(event)
            assert is_valid, f"Valid transition {from_status} -> {to_status} failed: {error_msg}"

    def test_invalid_transitions(self):
        """Test invalid status transitions are rejected."""
        invalid_transitions = [
            (OrderStatus.PENDING, OrderStatus.PROCESSING),  # Skip CONFIRMED
            (OrderStatus.PENDING, OrderStatus.SHIPPED),  # Skip multiple
            (OrderStatus.PENDING, OrderStatus.DELIVERED),  # Skip multiple
            (OrderStatus.PENDING, OrderStatus.REFUNDED),  # Skip multiple
            (OrderStatus.CONFIRMED, OrderStatus.SHIPPED),  # Skip PROCESSING
            (OrderStatus.CONFIRMED, OrderStatus.DELIVERED),  # Skip multiple
            (OrderStatus.CONFIRMED, OrderStatus.REFUNDED),  # Skip multiple
            (OrderStatus.PROCESSING, OrderStatus.DELIVERED),  # Skip SHIPPED
            (OrderStatus.PROCESSING, OrderStatus.REFUNDED),  # Skip multiple
            (OrderStatus.SHIPPED, OrderStatus.REFUNDED),  # Skip DELIVERED
            (OrderStatus.CANCELLED, OrderStatus.CONFIRMED),  # From cancelled
            (OrderStatus.CANCELLED, OrderStatus.PROCESSING),  # From cancelled
            (OrderStatus.CANCELLED, OrderStatus.SHIPPED),  # From cancelled
            (OrderStatus.CANCELLED, OrderStatus.DELIVERED),  # From cancelled
            (OrderStatus.CANCELLED, OrderStatus.REFUNDED),  # From cancelled
            (OrderStatus.REFUNDED, OrderStatus.PENDING),  # From refunded
            (OrderStatus.REFUNDED, OrderStatus.CONFIRMED),  # From refunded
        ]

        for i, (from_status, to_status) in enumerate(invalid_transitions):
            self.context.order_states[f"ORD-{i:03d}"] = from_status
            event = _make_event(event_id=f"EVT-I{i:03d}", order_id=f"ORD-{i:03d}", status=to_status)
            is_valid, error_code, error_msg = self.validator.validate(event)
            assert not is_valid, f"Invalid transition {from_status} -> {to_status} should be rejected"
            assert error_code in ("INVALID_STATUS_TRANSITION", "STATUS_REGRESSION")

    def test_regressions_rejected_with_regression_code(self):
        """Backward transitions get STATUS_REGRESSION specifically."""
        regressions = [
            (OrderStatus.DELIVERED, OrderStatus.SHIPPED),
            (OrderStatus.DELIVERED, OrderStatus.PROCESSING),
            (OrderStatus.DELIVERED, OrderStatus.CONFIRMED),
            (OrderStatus.DELIVERED, OrderStatus.PENDING),
            (OrderStatus.SHIPPED, OrderStatus.PROCESSING),
            (OrderStatus.SHIPPED, OrderStatus.CONFIRMED),
            (OrderStatus.SHIPPED, OrderStatus.PENDING),
            (OrderStatus.PROCESSING, OrderStatus.CONFIRMED),
            (OrderStatus.PROCESSING, OrderStatus.PENDING),
            (OrderStatus.CONFIRMED, OrderStatus.PENDING),
        ]

        for i, (from_status, to_status) in enumerate(regressions):
            self.context.order_states[f"ORD-{i:03d}"] = from_status
            event = _make_event(event_id=f"EVT-R{i:03d}", order_id=f"ORD-{i:03d}", status=to_status)
            is_valid, error_code, _ = self.validator.validate(event)
            assert not is_valid
            assert error_code == "STATUS_REGRESSION"

    def test_first_event_any_status(self):
        """Test that first event for an order can have any status."""
        for i, status in enumerate(OrderStatus):
            event = _make_event(event_id=f"EVT-N{i:03d}", order_id=f"ORD-NEW-{i:03d}", status=status)
            is_valid, error_code, error_msg = self.validator.validate(event)
            assert is_valid, f"First event with {status} should be valid"

    def test_same_status_allowed(self):
        """Test that same status transition is allowed (idempotent updates)."""
        self.context.order_states["ORD-001"] = OrderStatus.CONFIRMED
        event = _make_event(order_id="ORD-001", status=OrderStatus.CONFIRMED)
        is_valid, error_code, error_msg = self.validator.validate(event)
        assert is_valid


class TestEventHashComputation:
    """Tests for event hash computation (idempotency)."""

    def test_deterministic_hash(self):
        """Test that hash is deterministic for same event."""
        event = _make_event()
        hash1 = event.compute_hash()
        hash2 = event.compute_hash()
        assert hash1 == hash2
        assert len(hash1) == 16  # 16 char hex

    def test_different_events_different_hashes(self):
        """Test that different events produce different hashes."""
        event1 = _make_event(event_id="EVT-001", order_id="ORD-001")
        event2 = _make_event(event_id="EVT-002", order_id="ORD-001")
        event3 = _make_event(event_id="EVT-001", order_id="ORD-002")

        assert event1.compute_hash() != event2.compute_hash()
        assert event1.compute_hash() != event3.compute_hash()
        assert event2.compute_hash() != event3.compute_hash()

    def test_different_status_different_hash(self):
        """Status is part of the hash."""
        e1 = _make_event(status="PENDING")
        e2 = _make_event(status="CONFIRMED")
        assert e1.compute_hash() != e2.compute_hash()

    def test_different_timestamp_different_hash(self):
        """Timestamp is part of the hash."""
        e1 = _make_event(timestamp="2024-01-15T10:30:00Z")
        e2 = _make_event(timestamp="2024-01-15T10:31:00Z")
        assert e1.compute_hash() != e2.compute_hash()