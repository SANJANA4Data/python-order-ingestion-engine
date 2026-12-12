"""
Tests for dead-letter queue (DLQ) quarantine, routing, retry logic,
and edge cases like out-of-order events, malformed data, etc.
"""
import pytest
import tempfile
import json
from pathlib import Path
from decimal import Decimal
from datetime import datetime, timezone, timedelta

from order_engine.models import OrderEvent, OrderStatus, Currency, DLQRecord
from order_engine.pipeline import BatchProcessor
from order_engine.generator import OrderBatchGenerator, DirtyDataGenerator

CSV_HEADER = ("event_id,order_id,customer_id,customer_email,sku,quantity,"
              "unit_price,currency,status,timestamp,metadata")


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


class TestDeadLetterQueue:
    """Tests for DLQ functionality."""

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

    def test_invalid_events_routed_to_dlq(self):
        """Test that invalid events (parse/validation failures) are quarantined to DLQ."""
        valid_event = _make_event("EVT-001", "ORD-001")

        filepath = Path(self.temp_dir.name) / "batch.csv"
        with open(filepath, "w", encoding="utf-8") as f:
            f.write(CSV_HEADER + "\n")
            f.write(f"{valid_event.event_id},{valid_event.order_id},CUST-001,test@example.com,"
                    f"ELEC-10001-AB,1,29.99,USD,PENDING,{valid_event.timestamp.isoformat()},{{}}\n")
            # Invalid: negative quantity
            f.write("EVT-002,ORD-002,CUST-001,test@example.com,ELEC-10001-AB,"
                    "-5,29.99,USD,PENDING,2024-01-15T10:30:00+00:00,{}\n")

        stats = self.processor.process_batch(filepath)

        assert stats.valid_records == 1
        assert stats.invalid_records == 1
        assert stats.dlq_records == 1

        # Check DLQ
        dlq_records = self.processor.get_dlq_records()
        assert len(dlq_records) == 1
        assert dlq_records[0].event_id == "EVT-002"
        assert dlq_records[0].error_code == "PARSE_ERROR"

    def test_duplicate_events_routed_to_dlq(self):
        """Test that duplicate events go to DLQ."""
        event = _make_event("EVT-DUP-001", "ORD-001")
        events = [event, event]  # Same event twice

        filepath = self._create_test_csv(events, "batch.csv")
        stats = self.processor.process_batch(filepath)

        assert stats.valid_records == 1
        assert stats.duplicate_events == 1
        assert stats.dlq_records == 1

        dlq_records = self.processor.get_dlq_records()
        assert len(dlq_records) == 1
        assert dlq_records[0].error_code == "DUPLICATE_EVENT"

    def test_invalid_status_transition_to_dlq(self):
        """Test that invalid status transitions are quarantined."""
        event1 = _make_event("EVT-001", "ORD-001", OrderStatus.PENDING)
        event2 = _make_event("EVT-002", "ORD-001", OrderStatus.SHIPPED)  # Skips CONFIRMED/PROCESSING

        filepath = self._create_test_csv([event1, event2], "batch.csv")
        stats = self.processor.process_batch(filepath)

        assert stats.valid_records == 1
        assert stats.invalid_records == 1
        assert stats.dlq_records == 1

        dlq_records = self.processor.get_dlq_records()
        assert dlq_records[0].error_code == "INVALID_STATUS_TRANSITION"

    def test_status_regression_to_dlq(self):
        """Test that status regressions (DELIVERED -> PENDING) are quarantined."""
        event1 = _make_event("EVT-001", "ORD-001", OrderStatus.DELIVERED)
        event2 = _make_event("EVT-002", "ORD-001", OrderStatus.PENDING)  # Regression

        filepath = self._create_test_csv([event1, event2], "batch.csv")
        stats = self.processor.process_batch(filepath)

        assert stats.valid_records == 1
        assert stats.invalid_records == 1
        dlq_records = self.processor.get_dlq_records()
        assert dlq_records[0].error_code == "STATUS_REGRESSION"

    def test_malformed_csv_rows_to_dlq(self):
        """Test that malformed CSV rows are handled gracefully."""
        filepath = Path(self.temp_dir.name) / "malformed.csv"
        with open(filepath, "w") as f:
            f.write(CSV_HEADER + "\n")
            f.write("EVT-001,ORD-001,CUST-001,test@example.com,ELEC-10001-AB,1,29.99,USD,PENDING,2024-01-15T10:30:00Z,{}\n")
            f.write("invalid,row,with,wrong,columns\n")  # Malformed row
            f.write("EVT-003,ORD-003,CUST-003,test3@example.com,ELEC-10003-EF,1,49.99,USD,PENDING,2024-01-15T10:30:00Z,{}\n")

        stats = self.processor.process_batch(filepath)

        assert stats.valid_records == 2
        assert stats.invalid_records == 1
        assert stats.dlq_records == 1

        dlq_records = self.processor.get_dlq_records()
        assert dlq_records[0].error_code == "PARSE_ERROR"

    def test_dlq_records_have_structured_errors(self):
        """Test that DLQ records contain structured error information."""
        filepath = Path(self.temp_dir.name) / "batch.csv"
        with open(filepath, "w") as f:
            f.write(CSV_HEADER + "\n")
            # Invalid: zero quantity
            f.write("EVT-001,ORD-001,CUST-001,test@example.com,ELEC-10001-AB,"
                    "0,29.99,USD,PENDING,2024-01-15T10:30:00+00:00,{}\n")

        self.processor.process_batch(filepath)

        dlq_records = self.processor.get_dlq_records()
        record = dlq_records[0]

        assert record.id > 0
        assert record.event_id == "EVT-001"
        assert record.order_id == "ORD-001"
        assert record.raw_data != ""
        assert record.error_code != ""
        assert record.error_message != ""
        assert record.failed_at is not None
        assert record.retry_count == 0

    def test_dlq_pagination(self):
        """Test DLQ pagination with limit and offset."""
        filepath = Path(self.temp_dir.name) / "batch.csv"
        with open(filepath, "w") as f:
            f.write(CSV_HEADER + "\n")
            for i in range(15):
                f.write(f"EVT-{i:03d},ORD-{i:03d},CUST-001,test@example.com,ELEC-10001-AB,"
                        f"-1,29.99,USD,PENDING,2024-01-15T10:30:00+00:00,{{}}\n")

        self.processor.process_batch(filepath)

        # Get first page
        page1 = self.processor.get_dlq_records(limit=10, offset=0)
        assert len(page1) == 10

        # Get second page
        page2 = self.processor.get_dlq_records(limit=10, offset=10)
        assert len(page2) == 5

        # Verify no overlap
        ids1 = {r.id for r in page1}
        ids2 = {r.id for r in page2}
        assert ids1.isdisjoint(ids2)

    def test_dlq_show_resolved(self):
        """Test filtering resolved vs unresolved DLQ records."""
        filepath = Path(self.temp_dir.name) / "batch.csv"
        with open(filepath, "w") as f:
            f.write(CSV_HEADER + "\n")
            f.write("EVT-001,ORD-001,CUST-001,test@example.com,ELEC-10001-AB,"
                    "-1,29.99,USD,PENDING,2024-01-15T10:30:00+00:00,{}\n")

        self.processor.process_batch(filepath)

        # Should show unresolved by default
        unresolved = self.processor.get_dlq_records(unresolved_only=True)
        assert len(unresolved) == 1

        # Resolve it
        self.processor.resolve_dlq_record(unresolved[0].id, "Test resolution")

        # Should not show resolved by default
        unresolved = self.processor.get_dlq_records(unresolved_only=True)
        assert len(unresolved) == 0

        # Should show when include resolved
        all_records = self.processor.get_dlq_records(unresolved_only=False)
        assert len(all_records) == 1

    def test_dlq_stats(self):
        """Test DLQ statistics."""
        for i in range(3):
            filepath = Path(self.temp_dir.name) / f"batch_{i}.csv"
            with open(filepath, "w") as f:
                f.write(CSV_HEADER + "\n")
                f.write(f"EVT-{i:03d},ORD-{i:03d},CUST-001,test@example.com,ELEC-10001-AB,"
                        f"-1,29.99,USD,PENDING,2024-01-15T10:30:00+00:00,{{}}\n")
            self.processor.process_batch(filepath)

        # Resolve one
        records = self.processor.get_dlq_records()
        self.processor.resolve_dlq_record(records[0].id, "Resolved")

        stats = self.processor.get_dlq_stats()
        assert stats["total"] == 3
        assert stats["unresolved"] == 2
        assert stats["resolved"] == 1


class TestDLQRetryLogic:
    """Tests for DLQ retry functionality."""

    def setup_method(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "test_orders.db"
        self.processor = BatchProcessor(self.db_path)

    def teardown_method(self):
        try:
            self.temp_dir.cleanup()
        except Exception:
            pass

    def _quarantine_one(self) -> int:
        """Ingest one invalid row and return its DLQ id."""
        filepath = Path(self.temp_dir.name) / "batch.csv"
        with open(filepath, "w") as f:
            f.write(CSV_HEADER + "\n")
            f.write("EVT-001,ORD-001,CUST-001,test@example.com,ELEC-10001-AB,"
                    "-1,29.99,USD,PENDING,2024-01-15T10:30:00+00:00,{}\n")
        self.processor.process_batch(filepath)
        return self.processor.get_dlq_records()[0].id

    def test_retry_valid_event_succeeds(self):
        """Test that retrying a corrected event from DLQ succeeds."""
        dlq_id = self._quarantine_one()

        # Manually fix the raw_data to be valid
        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                "UPDATE dead_letter_queue SET raw_data = ? WHERE id = ?",
                (json.dumps({
                    "event_id": "EVT-001",
                    "order_id": "ORD-001",
                    "customer_id": "CUST-001",
                    "customer_email": "test@example.com",
                    "sku": "ELEC-10001-AB",
                    "quantity": 1,
                    "unit_price": "29.99",
                    "currency": "USD",
                    "status": "PENDING",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "metadata": {},
                }), dlq_id)
            )
            conn.commit()

        success, message = self.processor.retry_dlq_record(dlq_id)
        assert success
        assert "Successfully retried" in message

        # Verify event was inserted
        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("SELECT COUNT(*) FROM order_events")
            assert cursor.fetchone()[0] == 1

        # Verify DLQ record resolved
        dlq_records = self.processor.get_dlq_records(unresolved_only=False)
        assert dlq_records[0].resolved_at is not None

    def test_retry_invalid_event_fails(self):
        """Test that retrying an invalid event fails and increments retry count."""
        dlq_id = self._quarantine_one()

        # Retry without fixing - should fail
        success, message = self.processor.retry_dlq_record(dlq_id)
        assert not success
        assert "Retry failed" in message or "Retry error" in message

        # Verify retry count incremented
        dlq_records = self.processor.get_dlq_records()
        assert dlq_records[0].retry_count == 1

    def test_retry_nonexistent_record(self):
        """Test retrying non-existent DLQ record."""
        success, message = self.processor.retry_dlq_record(99999)
        assert not success
        assert "not found" in message


class TestOutOfOrderEvents:
    """Tests for handling out-of-order status updates."""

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

    def test_events_processed_in_file_order(self):
        """Test that events are processed in the order they appear in file."""
        # Events in file: DELIVERED, then PENDING (out of order)
        event1 = _make_event("EVT-001", "ORD-001", OrderStatus.DELIVERED)
        event2 = _make_event("EVT-002", "ORD-001", OrderStatus.PENDING)

        filepath = self._create_test_csv([event1, event2], "batch.csv")
        stats = self.processor.process_batch(filepath)

        # First event (DELIVERED) should succeed (no prior state)
        # Second event (PENDING) should fail (regression from DELIVERED)
        assert stats.valid_records == 1
        assert stats.invalid_records == 1

        # Order state should be DELIVERED (from first event)
        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("SELECT current_status FROM order_state WHERE order_id = ?", ("ORD-001",))
            assert cursor.fetchone()[0] == "DELIVERED"

    def test_out_of_order_across_batches(self):
        """Test out-of-order events across multiple batch files."""
        event1 = _make_event("EVT-001", "ORD-001", OrderStatus.SHIPPED)
        filepath1 = self._create_test_csv([event1], "batch_1.csv")
        self.processor.process_batch(filepath1)

        event2 = _make_event("EVT-002", "ORD-001", OrderStatus.CONFIRMED)  # Regression
        filepath2 = self._create_test_csv([event2], "batch_2.csv")
        stats = self.processor.process_batch(filepath2)

        assert stats.valid_records == 0
        assert stats.invalid_records == 1
        assert stats.dlq_records == 1

        # State should remain SHIPPED
        import sqlite3
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("SELECT current_status FROM order_state WHERE order_id = ?", ("ORD-001",))
            assert cursor.fetchone()[0] == "SHIPPED"

    def test_valid_out_of_order_timestamps_same_status(self):
        """Test that events with earlier timestamps but same status are OK."""
        base_time = datetime(2024, 1, 15, 10, 30, 0, tzinfo=timezone.utc)
        later_time = base_time + timedelta(hours=2)

        event1 = _make_event("EVT-001", "ORD-001", OrderStatus.CONFIRMED, timestamp=later_time)
        event2 = _make_event("EVT-002", "ORD-001", OrderStatus.CONFIRMED, timestamp=base_time)

        filepath = self._create_test_csv([event1, event2], "batch.csv")
        stats = self.processor.process_batch(filepath)

        # Both should succeed (same status is allowed)
        assert stats.valid_records == 2
        assert stats.invalid_records == 0


class TestEdgeCases:
    """Tests for various edge cases."""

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

    def test_empty_batch_file(self):
        """Test processing an empty batch file."""
        filepath = Path(self.temp_dir.name) / "empty.csv"
        with open(filepath, "w") as f:
            f.write(CSV_HEADER + "\n")

        stats = self.processor.process_batch(filepath)
        assert stats.total_records == 0
        assert stats.valid_records == 0

    def test_batch_with_only_header(self):
        """Test CSV with only header row."""
        filepath = Path(self.temp_dir.name) / "header_only.csv"
        with open(filepath, "w") as f:
            f.write(CSV_HEADER + "\n")

        stats = self.processor.process_batch(filepath)
        assert stats.total_records == 0

    def test_large_quantity_values(self):
        """Test handling of large quantity values."""
        event = _make_event("EVT-001", "ORD-001", quantity=100)
        filepath = self._create_test_csv([event], "batch.csv")
        stats = self.processor.process_batch(filepath)
        assert stats.valid_records == 1

    def test_very_long_metadata(self):
        """Test handling of large metadata."""
        event = OrderEvent(
            event_id="EVT-001",
            order_id="ORD-001",
            customer_id="CUST-001",
            customer_email="test@example.com",
            sku="ELEC-10001-AB",
            quantity=1,
            unit_price=Decimal("29.99"),
            currency=Currency.USD,
            status=OrderStatus.PENDING,
            timestamp=datetime(2024, 1, 15, 10, 30, 0, tzinfo=timezone.utc),
            metadata={"key": "x" * 10000},  # Large metadata
        )
        filepath = self._create_test_csv([event], "batch.csv")
        stats = self.processor.process_batch(filepath)
        assert stats.valid_records == 1

    def test_special_characters_in_fields(self):
        """Test handling of special characters in text fields."""
        event = OrderEvent(
            event_id="EVT-001",
            order_id="ORD-001",
            customer_id="CUST-001",
            customer_email="test+tag@example-domain.com",
            sku="ELEC-10001-AB",
            quantity=1,
            unit_price=Decimal("29.99"),
            currency=Currency.USD,
            status=OrderStatus.PENDING,
            timestamp=datetime(2024, 1, 15, 10, 30, 0, tzinfo=timezone.utc),
            metadata={"notes": "Special chars: àéïøü ñ 中文 \U0001f389"},
        )
        filepath = self._create_test_csv([event], "batch.csv")
        stats = self.processor.process_batch(filepath)
        assert stats.valid_records == 1

    def test_all_currencies(self):
        """Test all supported currencies."""
        for currency in Currency:
            event = OrderEvent(
                event_id=f"EVT-{currency.value}",
                order_id=f"ORD-{currency.value}",
                customer_id="CUST-001",
                customer_email="test@example.com",
                sku="ELEC-10001-AB",
                quantity=1,
                unit_price=Decimal("29.99"),
                currency=currency,
                status=OrderStatus.PENDING,
                timestamp=datetime(2024, 1, 15, 10, 30, 0, tzinfo=timezone.utc),
            )
            filepath = self._create_test_csv([event], f"batch_{currency.value}.csv")
            stats = self.processor.process_batch(filepath)
            assert stats.valid_records == 1, f"Failed for currency {currency.value}"

    def test_all_statuses_as_first_event(self):
        """Test that any status can be the first event for an order."""
        for status in OrderStatus:
            event = _make_event(f"EVT-{status.value}", f"ORD-{status.value}", status=status)
            filepath = self._create_test_csv([event], f"batch_{status.value}.csv")
            stats = self.processor.process_batch(filepath)
            assert stats.valid_records == 1, f"Failed for initial status {status.value}"

    def test_json_format_ingestion(self):
        """Test ingesting JSON format files."""
        event = _make_event("EVT-001", "ORD-001")
        filepath = Path(self.temp_dir.name) / "batch.json"
        generator = OrderBatchGenerator()
        generator.write_json([event], filepath)

        stats = self.processor.process_batch(filepath, format="json")
        assert stats.valid_records == 1

    def test_mixed_case_status_in_file(self):
        """Test that status values are case-insensitive in input."""
        filepath = Path(self.temp_dir.name) / "batch.csv"
        with open(filepath, "w") as f:
            f.write(CSV_HEADER + "\n")
            f.write("EVT-001,ORD-001,CUST-001,test@example.com,ELEC-10001-AB,"
                    "1,29.99,USD,pending,2024-01-15T10:30:00Z,{}\n")

        stats = self.processor.process_batch(filepath)
        assert stats.valid_records == 1

    def test_database_stats_comprehensive(self):
        """Test comprehensive statistics reporting."""
        for i in range(3):
            events = [_make_event(f"EVT-{i}-{j:03d}", f"ORD-{i}-{j:03d}") for j in range(5)]
            filepath = self._create_test_csv(events, f"batch_{i}.csv")
            self.processor.process_batch(filepath)

        # Add some invalid
        for i in range(2):
            filepath = Path(self.temp_dir.name) / f"batch_bad_{i}.csv"
            with open(filepath, "w") as f:
                f.write(CSV_HEADER + "\n")
                f.write(f"EVT-BAD-{i},ORD-BAD-{i},CUST-001,test@example.com,ELEC-10001-AB,"
                        f"-1,29.99,USD,PENDING,2024-01-15T10:30:00+00:00,{{}}\n")
            self.processor.process_batch(filepath)

        stats = self.processor.get_ingestion_stats()

        assert stats["batches"]["total_batches"] == 5
        assert stats["batches"]["completed"] == 5
        assert stats["events"]["total"] == 15  # Only valid events
        assert stats["dlq"]["total"] == 2
        assert stats["dlq"]["unresolved"] == 2


class TestDirtyDataGenerator:
    """Tests for the dirty data generator."""

    def test_generator_creates_dirty_rows(self):
        """Test that dirty data generator produces various invalid raw rows."""
        generator = OrderBatchGenerator(seed=42)
        clean_events = generator.generate_clean_batch(num_orders=10, events_per_order=1)
        base_rows = [DirtyDataGenerator._event_to_row(e) for e in clean_events]

        dirty_gen = DirtyDataGenerator()

        checks = [
            dirty_gen.inject_duplicate_event_id(base_rows.copy(), rate=0.5),
            dirty_gen.inject_out_of_order_status(base_rows.copy(), rate=0.5),
            dirty_gen.inject_negative_quantities(base_rows.copy(), rate=0.5),
            dirty_gen.inject_missing_customer_refs(base_rows.copy(), rate=0.5),
            dirty_gen.inject_malformed_timestamps(base_rows.copy(), rate=0.5),
            dirty_gen.inject_invalid_emails(base_rows.copy(), rate=0.5),
            dirty_gen.inject_invalid_skus(base_rows.copy(), rate=0.5),
            dirty_gen.inject_negative_prices(base_rows.copy(), rate=0.5),
            dirty_gen.inject_malformed_rows(base_rows.copy(), rate=0.5),
        ]
        for rows in checks:
            assert len(rows) > len(base_rows)

    def test_dirty_batch_generation(self):
        """Test full dirty batch generation produces raw rows with invalid values."""
        generator = OrderBatchGenerator(seed=42)
        rows = generator.generate_dirty_batch(num_orders=20, events_per_order=2, dirty_rate=1.0)

        # Rows are raw dicts, not OrderEvent objects
        assert all(isinstance(r, dict) for r in rows)
        assert len(rows) > 20  # More rows than clean orders due to injections

        # Should contain at least one dirty quantity among the injected rows
        quantities = [r["quantity"] for r in rows if "quantity" in r]
        assert any(str(q).startswith("-") or q == "0" for q in quantities)

    def test_dirty_batch_file_roundtrip(self):
        """Test writing dirty rows to CSV and parsing them back."""
        generator = OrderBatchGenerator(seed=42)
        rows = generator.generate_dirty_batch(num_orders=10, events_per_order=1, dirty_rate=1.0)

        with tempfile.TemporaryDirectory() as tmp:
            filepath = Path(tmp) / "dirty.csv"
            generator.write_dirty_batch(rows, filepath, format="csv")

            # Re-read raw rows
            import csv as csv_mod
            with open(filepath, newline="", encoding="utf-8") as f:
                reader = csv_mod.DictReader(f)
                parsed = list(reader)
            assert len(parsed) == len(rows)