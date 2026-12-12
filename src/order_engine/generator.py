"""
Synthetic batch generator for realistic CSV/JSON order feeds with intentional dirty data.

Clean events are built via validated OrderEvent models. Dirty data is produced as
*raw dict rows* (mimicking a real upstream feed) so that the ingestion pipeline's
validation layer — not the generator — is what detects and quarantines it.
"""
from __future__ import annotations

import csv
import hashlib
import json
import random
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

from .models import OrderEvent, OrderStatus, Currency, BatchHeader

# Canonical CSV/JSON column order
FIELDNAMES = [
    "event_id", "order_id", "customer_id", "customer_email",
    "sku", "quantity", "unit_price", "currency", "status",
    "timestamp", "metadata",
]

# Realistic data pools
CUSTOMERS = [
    {"id": f"CUST-{i:05d}", "email": f"customer{i}@example.com", "name": f"Customer {i}"}
    for i in range(1, 101)
]

PRODUCTS = [
    {"sku": "ELEC-10001-AB", "name": "Wireless Headphones", "price_range": (50, 300)},
    {"sku": "ELEC-10002-CD", "name": "Smart Watch", "price_range": (150, 500)},
    {"sku": "ELEC-10003-EF", "name": "Bluetooth Speaker", "price_range": (30, 150)},
    {"sku": "CLTH-20001-GH", "name": "Cotton T-Shirt", "price_range": (15, 40)},
    {"sku": "CLTH-20002-IJ", "name": "Denim Jeans", "price_range": (40, 120)},
    {"sku": "CLTH-20003-KL", "name": "Wool Sweater", "price_range": (50, 150)},
    {"sku": "HOME-30001-MN", "name": "Coffee Maker", "price_range": (60, 200)},
    {"sku": "HOME-30002-OP", "name": "Air Purifier", "price_range": (100, 400)},
    {"sku": "HOME-30003-QR", "name": "Robot Vacuum", "price_range": (200, 800)},
    {"sku": "SPRT-40001-ST", "name": "Yoga Mat", "price_range": (20, 80)},
    {"sku": "SPRT-40002-UV", "name": "Dumbbells Set", "price_range": (50, 200)},
    {"sku": "SPRT-40003-WX", "name": "Resistance Bands", "price_range": (15, 50)},
    {"sku": "BOOK-50001-YZ", "name": "Python Programming", "price_range": (30, 60)},
    {"sku": "BOOK-50002-AA", "name": "Data Science Guide", "price_range": (40, 80)},
    {"sku": "BOOK-50003-BB", "name": "ML Fundamentals", "price_range": (35, 70)},
]

CURRENCIES = list(Currency)

# Status progression for realistic order flows
STATUS_FLOW = [
    OrderStatus.PENDING,
    OrderStatus.CONFIRMED,
    OrderStatus.PROCESSING,
    OrderStatus.SHIPPED,
    OrderStatus.DELIVERED,
]


class DirtyDataGenerator:
    """Injects various types of dirty/invalid raw rows for pipeline testing.

    All methods operate on raw dict rows (values as they would appear in a
    CSV/JSON feed) so that downstream validation — not the generator — catches
    the corruption.
    """

    # ------------------------- row helpers -------------------------

    @staticmethod
    def _event_to_row(event: OrderEvent) -> dict[str, Any]:
        """Convert a validated OrderEvent into a raw feed row."""
        return {
            "event_id": event.event_id,
            "order_id": event.order_id,
            "customer_id": event.customer_id,
            "customer_email": event.customer_email,
            "sku": event.sku,
            "quantity": event.quantity,
            "unit_price": str(event.unit_price),
            "currency": event.currency.value,
            "status": event.status.value,
            "timestamp": event.timestamp.isoformat(),
            "metadata": json.dumps(event.metadata),
        }

    @staticmethod
    def _dirty_event_id(rng: random.Random) -> str:
        return f"EVT-{rng.randint(10**9, 10**10 - 1)}"

    # ------------------------- injections -------------------------

    def inject_duplicate_event_id(self, rows: list[dict], rate: float = 0.1) -> list[dict]:
        """Append rows reusing an existing event_id with altered data."""
        if not rows or rate <= 0:
            return rows
        rng = random.Random(uuid.uuid4().int & 0xFFFF)
        num = max(1, int(len(rows) * rate))
        injected = []
        for _ in range(num):
            original = rng.choice(rows)
            dup = dict(original)
            dup["order_id"] = f"ORD-{rng.randint(100000, 999999)}"
            dup["timestamp"] = (
                datetime.fromisoformat(original["timestamp"]) + timedelta(minutes=rng.randint(1, 60))
            ).isoformat()
            injected.append(dup)
        rows.extend(injected)
        return rows

    def inject_out_of_order_status(self, rows: list[dict], rate: float = 0.15) -> list[dict]:
        """Append rows with invalid status jumps or regressions."""
        if not rows or rate <= 0:
            return rows
        rng = random.Random(uuid.uuid4().int & 0xFFFF)
        num = max(1, int(len(rows) * rate))
        injected = []
        for _ in range(num):
            original = rng.choice(rows)
            corrupted = dict(original)
            corrupted["event_id"] = self._dirty_event_id(rng)
            try:
                idx = STATUS_FLOW.index(OrderStatus(original["status"]))
            except ValueError:
                idx = 0
            if idx < len(STATUS_FLOW) - 2 and rng.random() < 0.7:
                # Skip states forward
                corrupted["status"] = STATUS_FLOW[idx + rng.randint(2, len(STATUS_FLOW) - 1 - idx)].value
            else:
                # Regression to an earlier state
                corrupted["status"] = STATUS_FLOW[rng.randint(0, max(0, idx - 1))].value
            injected.append(corrupted)
        rows.extend(injected)
        return rows

    def inject_negative_quantities(self, rows: list[dict], rate: float = 0.05) -> list[dict]:
        """Append rows with negative or zero quantities."""
        if not rows or rate <= 0:
            return rows
        rng = random.Random(uuid.uuid4().int & 0xFFFF)
        num = max(1, int(len(rows) * rate))
        injected = []
        for _ in range(num):
            original = rng.choice(rows)
            corrupted = dict(original)
            corrupted["event_id"] = self._dirty_event_id(rng)
            corrupted["quantity"] = str(rng.choice([-1, -5, 0, -10]))
            injected.append(corrupted)
        rows.extend(injected)
        return rows

    def inject_missing_customer_refs(self, rows: list[dict], rate: float = 0.08) -> list[dict]:
        """Append rows with empty customer IDs."""
        if not rows or rate <= 0:
            return rows
        rng = random.Random(uuid.uuid4().int & 0xFFFF)
        num = max(1, int(len(rows) * rate))
        injected = []
        for _ in range(num):
            original = rng.choice(rows)
            corrupted = dict(original)
            corrupted["event_id"] = self._dirty_event_id(rng)
            corrupted["customer_id"] = ""
            injected.append(corrupted)
        rows.extend(injected)
        return rows

    def inject_malformed_timestamps(self, rows: list[dict], rate: float = 0.1) -> list[dict]:
        """Append rows with unparseable timestamps."""
        if not rows or rate <= 0:
            return rows
        rng = random.Random(uuid.uuid4().int & 0xFFFF)
        malformed = [
            "not-a-timestamp",
            "2024-13-45 25:70:70",
            "yesterday",
            "2024/13/01",
            "",
            "2024-01-01T25:00:00Z",
            "Jan 32, 2024",
        ]
        num = max(1, int(len(rows) * rate))
        injected = []
        for _ in range(num):
            original = rng.choice(rows)
            corrupted = dict(original)
            corrupted["event_id"] = self._dirty_event_id(rng)
            corrupted["timestamp"] = rng.choice(malformed)
            injected.append(corrupted)
        rows.extend(injected)
        return rows

    def inject_invalid_emails(self, rows: list[dict], rate: float = 0.07) -> list[dict]:
        """Append rows with invalid email formats."""
        if not rows or rate <= 0:
            return rows
        rng = random.Random(uuid.uuid4().int & 0xFFFF)
        invalid = [
            "notanemail",
            "@nodomain.com",
            "noatsign.com",
            "spaces in@email.com",
            "double@@domain.com",
            "trailingdot@domain.com.",
            "",
            "a" * 300 + "@domain.com",
        ]
        num = max(1, int(len(rows) * rate))
        injected = []
        for _ in range(num):
            original = rng.choice(rows)
            corrupted = dict(original)
            corrupted["event_id"] = self._dirty_event_id(rng)
            corrupted["customer_email"] = rng.choice(invalid)
            injected.append(corrupted)
        rows.extend(injected)
        return rows

    def inject_invalid_skus(self, rows: list[dict], rate: float = 0.06) -> list[dict]:
        """Append rows with invalid SKU formats."""
        if not rows or rate <= 0:
            return rows
        rng = random.Random(uuid.uuid4().int & 0xFFFF)
        invalid = [
            "INVALID",
            "elec-10001-ab",
            "ELEC-10001",
            "ELEC-10001-ABCD-EFGH",
            "123-456",
            "TOOLONG-12345678901234567890-ABCD",
            "",
            "ELEC-ABCD-EF",
        ]
        num = max(1, int(len(rows) * rate))
        injected = []
        for _ in range(num):
            original = rng.choice(rows)
            corrupted = dict(original)
            corrupted["event_id"] = self._dirty_event_id(rng)
            corrupted["sku"] = rng.choice(invalid)
            injected.append(corrupted)
        rows.extend(injected)
        return rows

    def inject_negative_prices(self, rows: list[dict], rate: float = 0.04) -> list[dict]:
        """Append rows with negative or zero prices."""
        if not rows or rate <= 0:
            return rows
        rng = random.Random(uuid.uuid4().int & 0xFFFF)
        num = max(1, int(len(rows) * rate))
        injected = []
        for _ in range(num):
            original = rng.choice(rows)
            corrupted = dict(original)
            corrupted["event_id"] = self._dirty_event_id(rng)
            corrupted["unit_price"] = rng.choice(["-10.00", "-0.01", "0", "-100.50"])
            injected.append(corrupted)
        rows.extend(injected)
        return rows

    def inject_malformed_rows(self, rows: list[dict], rate: float = 0.03) -> list[dict]:
        """Append rows missing required columns entirely (PARSE_ERROR fodder)."""
        if not rows or rate <= 0:
            return rows
        rng = random.Random(uuid.uuid4().int & 0xFFFF)
        num = max(1, int(len(rows) * rate))
        injected = []
        for _ in range(num):
            original = rng.choice(rows)
            corrupted = dict(original)
            # Drop several required keys entirely
            for key in ("customer_id", "sku", "quantity"):
                corrupted.pop(key, None)
            injected.append(corrupted)
        rows.extend(injected)
        return rows


class OrderBatchGenerator:
    """Generates realistic order event batches with optional dirty data injection."""

    def __init__(self, seed: int | None = None):
        self.rng = random.Random(seed)
        self._event_counter = 0

    def _generate_event_id(self) -> str:
        self._event_counter += 1
        return f"EVT-{self.rng.randint(100000, 999999)}-{self._event_counter:06d}"

    def _generate_order_id(self) -> str:
        return f"ORD-{self.rng.randint(100000, 999999):06d}"

    def generate_clean_batch(
        self,
        num_orders: int = 100,
        events_per_order: int = 3,
        start_date: datetime | None = None,
    ) -> list[OrderEvent]:
        """Generate a clean batch of order events with realistic status progression."""
        if start_date is None:
            start_date = datetime.now(timezone.utc) - timedelta(days=30)

        events = []
        for _ in range(num_orders):
            customer = self.rng.choice(CUSTOMERS)
            product = self.rng.choice(PRODUCTS)
            currency = self.rng.choice(CURRENCIES)
            order_id = self._generate_order_id()
            base_time = start_date + timedelta(
                days=self.rng.randint(0, 30),
                hours=self.rng.randint(0, 23),
                minutes=self.rng.randint(0, 59),
            )

            num_statuses = self.rng.randint(1, min(events_per_order, len(STATUS_FLOW)))
            statuses = STATUS_FLOW[:num_statuses]

            for i, status in enumerate(statuses):
                event_time = base_time + timedelta(
                    hours=self.rng.randint(0, 48) * i,
                    minutes=self.rng.randint(0, 59),
                )
                event = OrderEvent(
                    event_id=self._generate_event_id(),
                    order_id=order_id,
                    customer_id=customer["id"],
                    customer_email=customer["email"],
                    sku=product["sku"],
                    quantity=self.rng.randint(1, 5),
                    unit_price=Decimal(str(round(
                        self.rng.uniform(*product["price_range"]), 2
                    ))),
                    currency=currency,
                    status=status,
                    timestamp=event_time,
                    metadata={"source": "generator", "sequence": i + 1},
                )
                events.append(event)

        return events

    def generate_dirty_batch(
        self,
        num_orders: int = 100,
        events_per_order: int = 3,
        dirty_rate: float = 0.2,
        start_date: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """Generate a batch of raw rows with intentional dirty data mixed in.

        Returns raw dict rows (NOT OrderEvent objects) so dirty data survives
        to the ingestion pipeline where it is detected and quarantined.
        """
        clean_events = self.generate_clean_batch(num_orders, events_per_order, start_date)
        dirty_gen = DirtyDataGenerator()
        rows = [DirtyDataGenerator._event_to_row(e) for e in clean_events]

        # Apply dirty injections (each appends corrupted copies)
        dirty_gen.inject_duplicate_event_id(rows, dirty_rate * 0.3)
        dirty_gen.inject_out_of_order_status(rows, dirty_rate * 0.4)
        dirty_gen.inject_negative_quantities(rows, dirty_rate * 0.15)
        dirty_gen.inject_missing_customer_refs(rows, dirty_rate * 0.15)
        dirty_gen.inject_malformed_timestamps(rows, dirty_rate * 0.2)
        dirty_gen.inject_invalid_emails(rows, dirty_rate * 0.15)
        dirty_gen.inject_invalid_skus(rows, dirty_rate * 0.15)
        dirty_gen.inject_negative_prices(rows, dirty_rate * 0.1)
        dirty_gen.inject_malformed_rows(rows, dirty_rate * 0.05)

        self.rng.shuffle(rows)
        return rows

    # ------------------------- writers -------------------------

    def write_csv(self, events: list[OrderEvent], filepath: Path) -> None:
        """Write validated events to CSV file."""
        with open(filepath, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
            writer.writeheader()
            for event in events:
                writer.writerow(DirtyDataGenerator._event_to_row(event))

    def write_json(self, events: list[OrderEvent], filepath: Path) -> None:
        """Write validated events to JSON file."""
        data = [DirtyDataGenerator._event_to_row(e) for e in events]
        with open(filepath, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)

    def write_csv_rows(self, rows: list[dict[str, Any]], filepath: Path) -> None:
        """Write raw rows (clean or dirty) to CSV file."""
        with open(filepath, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=FIELDNAMES, extrasaction="ignore")
            writer.writeheader()
            for row in rows:
                writer.writerow(row)

    def write_json_rows(self, rows: list[dict[str, Any]], filepath: Path) -> None:
        """Write raw rows (clean or dirty) to JSON file."""
        with open(filepath, "w", encoding="utf-8") as f:
            json.dump(rows, f, indent=2)

    def write_batch(
        self,
        events: list[OrderEvent],
        filepath: Path,
        format: Literal["csv", "json"] = "csv",
    ) -> BatchHeader:
        """Write validated events to file and return batch header."""
        if format == "csv":
            self.write_csv(events, filepath)
        else:
            self.write_json(events, filepath)
        return self._make_header(events, filepath)

    def write_dirty_batch(
        self,
        rows: list[dict[str, Any]],
        filepath: Path,
        format: Literal["csv", "json"] = "csv",
    ) -> BatchHeader:
        """Write raw (possibly dirty) rows to file and return batch header."""
        if format == "csv":
            self.write_csv_rows(rows, filepath)
        else:
            self.write_json_rows(rows, filepath)
        return self._make_header(rows, filepath)

    def _make_header(self, records: Any, filepath: Path) -> BatchHeader:
        content = filepath.read_bytes()
        checksum = hashlib.sha256(content).hexdigest()[:32]
        return BatchHeader(
            batch_id=f"BATCH-{uuid.uuid4().hex[:12].upper()}",
            source=filepath.name,
            record_count=len(records),
            checksum=checksum,
        )


def generate_sample_data(
    output_dir: Path,
    num_batches: int = 5,
    clean_ratio: float = 0.7,
    events_per_batch: int = 200,
) -> list[BatchHeader]:
    """Generate multiple sample batches for testing."""
    output_dir.mkdir(parents=True, exist_ok=True)
    headers = []

    for i in range(num_batches):
        is_clean = i < int(num_batches * clean_ratio)
        generator = OrderBatchGenerator(seed=42 + i)

        if is_clean:
            events = generator.generate_clean_batch(num_orders=events_per_batch // 3)
            fname = f"batch_{i+1:03d}_clean.csv"
            filepath = output_dir / fname
            header = generator.write_batch(events, filepath, format="csv")
        else:
            rows = generator.generate_dirty_batch(num_orders=events_per_batch // 3)
            fname = f"batch_{i+1:03d}_dirty.csv"
            filepath = output_dir / fname
            header = generator.write_dirty_batch(rows, filepath, format="csv")

        headers.append(header)
        print(f"Generated {fname} with {header.record_count} events")

    return headers


if __name__ == "__main__":
    import sys

    output_path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("./sample_data")
    generate_sample_data(output_path, num_batches=10, events_per_batch=300)