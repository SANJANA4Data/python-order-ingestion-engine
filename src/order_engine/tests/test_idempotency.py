"""
Tests for idempotent batch processing: duplicate batch/event handling,
re-run safety, and database state integrity.
"""
import pytest
import tempfile
import json
from pathlib import Path
from decimal import Decimal
from datetime import datetime, timezone

from order_engine.models import OrderEvent, OrderStatus, Currency, BatchHeader
from order_engine.pipeline import BatchProcessor
from order_engine.generator import OrderBatchGenerator


def _make_event(event_id: str, order_id: str, status: OrderStatus = OrderStatus.PENDING,
                quantity: int = 1, price: str = "29.99",
                timestamp: datetime | None = None) -> OrderEvent:
    """Helper to build a valid OrderEvent."""
    return OrderEvent(
        event_id=event_id,
        order_id=order_id,
        customer_id="CUST-001",
        customer_email="test@example.com",
        sku="ELEC-10001-AB",
        quantity=quantity,
        unit_price=Decimal(price),
        currency=Currency.USD,
        status=status,
        timestamp=timestamp or datetime(2024, 1, 15, 10, 30, 0, tzinfo=timezone.utc),
    )


class TestIdempotentBatchProcessing:
    """Tests for batch-level idempotency."""

    def setup_method(self):
        """Create a temporary database for each test."""
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "test_orders.db"
        self.processor = BatchProcessor(self.db_path)

    def teardown_method(self):
        """Clean up temporary directory."""
        try:
            self.temp_dir.cleanup()
        except Exception:
            pass

    def _create_test_csv(self, events: list[OrderEvent], filename: str) -> Path:
        """Create a CSV file from events."""
        filepath = Path(self.temp_dir.name) / filename
        generator = OrderBatchGenerator()
        generator.write_csv(events, filepath)
        return filepath

    def test_same_batch_file_processed_once(self):
        """Test that processing the same batch file twice doesn't duplicate records."""
        events = [_make_event(f"EVT-{i:03d}", f"ORD-{i:03d}") for i in range(10)]
        filepath = self._create_test_csv(events, "batch_001.csv")

        # First ingestion
        stats1 = self.processor.process_batch(filepath)
        assert stats1.valid_records == 10
        assert stats1.duplicate_batches == 0

        # Second ingestion (same file)
        stats2 = self.processor.process_batch(filepath)
        assert stats2.valid_records == 0
        assert stats2.duplicate_batches == 1

        # Verify database state
        assert self._count_events() == 10
        assert self._count_batches() == 1

    def test_batch_with_same_content_different_name(self):
        """Test that batch with same content but different filename is detected as duplicate."""
        events = [_make_event(f"EVT-{i:03d}", f"ORD-{i:03d}") for i in range(10)]
        filepath1 = self._create_test_csv(events, "batch_a.csv")
        filepath2 = self._create_test_csv(events, "batch_b.csv")

        # Process first batch
        stats1 = self.processor.process_batch(filepath1)
        assert stats1.valid_records == 10

        # Process second batch (same content)
        stats2 = self.processor.process_batch(filepath2)
        assert stats2.valid_records == 0
        assert stats2.duplicate_batches == 1

        # Verify only one batch recorded
        assert self._count_batches() == 1
        assert self._count_events() == 10

    def test_partial_overlap_batches(self):
        """Test batches with partially overlapping events."""
        events1 = [_make_event(f"EVT-{i:03d}", f"ORD-{i:03d}") for i in range(10)]
        events2 = [_make_event(f"EVT-B-{i:03d}", f"ORD-B-{i:03d}") for i in range(5)]
        events2.extend(events1[:3])  # 3 events overlap with first batch

        filepath1 = self._create_test_csv(events1, "batch_1.csv")
        filepath2 = self._create_test_csv(events2, "batch_2.csv")

        stats1 = self.processor.process_batch(filepath1)
        assert stats1.valid_records == 10

        stats2 = self.processor.process_batch(filepath2)
        # 5 new + 3 duplicates = 5 valid, 3 duplicate events
        assert stats2.valid_records == 5
        assert stats2.duplicate_events == 3
        assert stats2.duplicate_batches == 0  # Different checksum

        assert self._count_events() == 15

    def test_batch_reprocessing_after_failure(self):
        """Test that a batch containing invalid records is marked completed and skipped on re-run."""
        events = [_make_event(f"EVT-{i:03d}", f"ORD-{i:03d}") for i in range(5)]
        rows = [type(self.processor)._row_from_event(e) if hasattr(type(self.processor), "_row_from_event") else None
                for e in events]
        # Build a raw CSV including one invalid row (negative quantity) — the
        # model would reject it, so write the CSV manually.
        filepath = Path(self.temp_dir.name) / "batch_mixed.csv"
        header = ("event_id,order_id,customer_id,customer_email,sku,quantity,"
                  "unit_price,currency,status,timestamp,metadata")
        with open(filepath, "w", encoding="utf-8") as f:
            f.write(header + "\n")
            for e in events:
                f.write(f"{e.event_id},{e.order_id},CUST-001,test@example.com,ELEC-10001-AB,"
                        f"{e.quantity},{e.unit_price},USD,{e.status.value},"
                        f"{e.timestamp.isoformat()},{{}}\n")
            f.write("EVT-INVALID-001,ORD-INVALID-001,CUST-001,test@example.com,ELEC-10001-AB,"
                    "-1,29.99,USD,PENDING,2024-01-15T10:30:00+00:00,{}\n")

        # First attempt - should process valid, quarantine invalid
        stats1 = self.processor.process_batch(filepath)
        assert stats1.valid_records == 5
        assert stats1.invalid_records == 1
        assert stats1.dlq_records == 1

        # Second attempt - should skip entirely (batch already completed)
        stats2 = self.processor.process_batch(filepath)
        assert stats2.duplicate_batches == 1
        assert stats2.valid_records == 0

    def _count_events(self) -> int:
        """Count events in database."""
        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("SELECT COUNT(*) FROM order_events")
            return cursor.fetchone()[0]

    def _count_batches(self) -> int:
        """Count batches in database."""
        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("SELECT COUNT(*) FROM batches WHERE status = 'COMPLETED'")
            return cursor.fetchone()[0]


class TestEventLevelIdempotency:
    """Tests for event-level idempotency within and across batches."""

    def setup_method(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "test_orders.db"
        self.processor = BatchProcessor(self.db_path)

    def teardown_method(self):
        try:
            self.temp_dir.cleanup()
        except Exception:
            pass

    def _create_test_csv(self, events: list[OrderEvent], filename: str) -> Path:
        filepath = Path(self.temp_dir.name) / filename
        generator = OrderBatchGenerator()
        generator.write_csv(events, filepath)
        return filepath

    def test_duplicate_event_id_in_same_batch(self):
        """Test duplicate event IDs within same batch are caught."""
        events = [_make_event(f"EVT-{i:03d}", f"ORD-{i:03d}") for i in range(5)]
        # Same event hash content as events[0] but different order_id would change
        # the hash; instead duplicate the exact event (same hash).
        events.append(events[0])

        filepath = self._create_test_csv(events, "batch_dup.csv")
        stats = self.processor.process_batch(filepath)

        assert stats.valid_records == 5
        assert stats.duplicate_events == 1
        assert stats.dlq_records == 1

        assert self._count_events() == 5

    def test_duplicate_event_id_across_batches(self):
        """Test duplicate event IDs across different batches are caught."""
        events1 = [_make_event(f"EVT-{i:03d}", f"ORD-{i:03d}") for i in range(5)]
        events2 = [_make_event(f"EVT-B-{i:03d}", f"ORD-B-{i:03d}") for i in range(3)]
        # Copy of events1[0] in a different batch (same event hash)
        events2.append(events1[0])

        filepath1 = self._create_test_csv(events1, "batch_1.csv")
        filepath2 = self._create_test_csv(events2, "batch_2.csv")

        stats1 = self.processor.process_batch(filepath1)
        assert stats1.valid_records == 5

        stats2 = self.processor.process_batch(filepath2)
        assert stats2.valid_records == 3
        assert stats2.duplicate_events == 1
        assert stats2.dlq_records == 1

        assert self._count_events() == 8

    def test_duplicate_event_hash_detection(self):
        """Test that event hash-based deduplication works."""
        base_time = datetime(2024, 1, 15, 10, 30, 0, tzinfo=timezone.utc)

        event1 = _make_event("EVT-SAME-001", "ORD-001", timestamp=base_time)
        # Same event_id/order/status/timestamp => same hash, different payload
        event2 = OrderEvent(
            event_id="EVT-SAME-001",
            order_id="ORD-001",
            customer_id="CUST-002",  # Different customer
            customer_email="test2@example.com",
            sku="ELEC-10002-CD",  # Different SKU
            quantity=5,  # Different quantity
            unit_price=Decimal("99.99"),
            currency=Currency.EUR,
            status=OrderStatus.PENDING,
            timestamp=base_time,
        )

        # These should have the same hash (based on event_id, order_id, status, timestamp)
        assert event1.compute_hash() == event2.compute_hash()

        filepath1 = self._create_test_csv([event1], "batch_1.csv")
        filepath2 = self._create_test_csv([event2], "batch_2.csv")

        stats1 = self.processor.process_batch(filepath1)
        assert stats1.valid_records == 1

        stats2 = self.processor.process_batch(filepath2)
        assert stats2.valid_records == 0
        assert stats2.duplicate_events == 1

    def _count_events(self) -> int:
        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("SELECT COUNT(*) FROM order_events")
            return cursor.fetchone()[0]


class TestDatabaseStateIntegrity:
    """Tests for database state integrity after various operations."""

    def setup_method(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "test_orders.db"
        self.processor = BatchProcessor(self.db_path)

    def teardown_method(self):
        try:
            self.temp_dir.cleanup()
        except Exception:
            pass

    def _create_test_csv(self, events: list[OrderEvent], filename: str) -> Path:
        filepath = Path(self.temp_dir.name) / filename
        generator = OrderBatchGenerator()
        generator.write_csv(events, filepath)
        return filepath

    def test_order_state_updated_correctly(self):
        """Test that order_state table reflects latest status."""
        events = [
            _make_event("EVT-001", "ORD-001", OrderStatus.PENDING),
            _make_event("EVT-002", "ORD-001", OrderStatus.CONFIRMED),
            _make_event("EVT-003", "ORD-001", OrderStatus.PROCESSING),
            _make_event("EVT-004", "ORD-001", OrderStatus.SHIPPED),
            _make_event("EVT-005", "ORD-001", OrderStatus.DELIVERED),
        ]

        filepath = self._create_test_csv(events, "batch.csv")
        self.processor.process_batch(filepath)

        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT current_status, last_event_id, total_quantity FROM order_state WHERE order_id = ?",
                ("ORD-001",)
            )
            row = cursor.fetchone()
            assert row["current_status"] == "DELIVERED"
            assert row["last_event_id"] == "EVT-005"
            assert row["total_quantity"] == 5

    def test_order_state_totals_accumulate(self):
        """Test that quantities and amounts accumulate correctly."""
        events = [
            _make_event("EVT-001", "ORD-001", OrderStatus.PENDING, quantity=2, price="10.00"),
            _make_event("EVT-002", "ORD-001", OrderStatus.CONFIRMED, quantity=3, price="15.00"),
            _make_event("EVT-003", "ORD-001", OrderStatus.PROCESSING, quantity=1, price="20.00"),
        ]

        filepath = self._create_test_csv(events, "batch.csv")
        self.processor.process_batch(filepath)

        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT total_quantity, total_amount FROM order_state WHERE order_id = ?",
                ("ORD-001",)
            )
            row = cursor.fetchone()
            assert row["total_quantity"] == 6  # 2 + 3 + 1
            assert Decimal(row["total_amount"]) == Decimal("85.00")  # 20 + 45 + 20

    def test_multiple_orders_independent(self):
        """Test that multiple orders maintain independent state."""
        events = [
            _make_event("EVT-001", "ORD-001", OrderStatus.PENDING),
            _make_event("EVT-002", "ORD-002", OrderStatus.PENDING),
            _make_event("EVT-003", "ORD-001", OrderStatus.CONFIRMED),
            _make_event("EVT-004", "ORD-002", OrderStatus.SHIPPED),  # Skip states for ORD-002
        ]

        filepath = self._create_test_csv(events, "batch.csv")
        stats = self.processor.process_batch(filepath)

        # ORD-002 SHIPPED from PENDING is invalid transition
        assert stats.valid_records == 3
        assert stats.invalid_records == 1

        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT order_id, current_status FROM order_state ORDER BY order_id"
            )
            rows = cursor.fetchall()
            assert len(rows) == 2
            # ORD-001 should be CONFIRMED
            assert rows[0]["order_id"] == "ORD-001"
            assert rows[0]["current_status"] == "CONFIRMED"
            # ORD-002 should be PENDING (SHIPPED was rejected)
            assert rows[1]["order_id"] == "ORD-002"
            assert rows[1]["current_status"] == "PENDING"

    def test_processed_events_table_tracking(self):
        """Test that processed_events table tracks all processed events."""
        events = [_make_event(f"EVT-{i:03d}", f"ORD-{i:03d}") for i in range(10)]
        filepath = self._create_test_csv(events, "batch.csv")
        self.processor.process_batch(filepath)

        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute("SELECT COUNT(*) FROM processed_events")
            assert cursor.fetchone()[0] == 10

            cursor = conn.execute("SELECT event_hash, event_id, order_id FROM processed_events")
            rows = cursor.fetchall()
            assert len(rows) == 10
            # All hashes should be unique
            hashes = [r["event_hash"] for r in rows]
            assert len(set(hashes)) == 10

    def test_batches_table_tracking(self):
        """Test that batches table tracks batch processing status."""
        events = [_make_event(f"EVT-{i:03d}", f"ORD-{i:03d}") for i in range(5)]
        filepath = self._create_test_csv(events, "batch.csv")

        # Before processing
        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("SELECT * FROM batches")
            assert cursor.fetchone() is None

        # Process
        self.processor.process_batch(filepath)

        # After processing
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute("SELECT * FROM batches")
            row = cursor.fetchone()
            assert row is not None
            assert row["status"] == "COMPLETED"
            assert row["record_count"] == 5
            assert row["processed_at"] is not None


class TestConcurrentProcessingSafety:
    """Tests for safety under concurrent-like conditions."""

    def setup_method(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "test_orders.db"

    def teardown_method(self):
        try:
            self.temp_dir.cleanup()
        except Exception:
            pass

    def test_multiple_processors_same_db(self):
        """Test that multiple processor instances can work with same DB."""
        processor1 = BatchProcessor(self.db_path)
        processor2 = BatchProcessor(self.db_path)

        events = [_make_event(f"EVT-{i:03d}", f"ORD-{i:03d}") for i in range(5)]
        filepath = Path(self.temp_dir.name) / "batch.csv"
        generator = OrderBatchGenerator()
        generator.write_csv(events, filepath)

        # Process with first processor
        stats1 = processor1.process_batch(filepath)
        assert stats1.valid_records == 5

        # Process with second processor (should detect duplicate)
        stats2 = processor2.process_batch(filepath)
        assert stats2.duplicate_batches == 1

        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("SELECT COUNT(*) FROM order_events")
            assert cursor.fetchone()[0] == 5