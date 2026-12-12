"""
Modular ETL/ingestion engine with idempotent batch processing, state-machine validation,
dead-letter queue (DLQ), and SQLite persistence.
"""
from __future__ import annotations

import csv
import hashlib
import json
import logging
import sqlite3
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Generator, Optional

from .models import (
    OrderEvent,
    OrderStatus,
    BatchHeader,
    DLQRecord,
    Currency,
    IngestionStats,
)


logger = logging.getLogger(__name__)


# Database schema
SCHEMA_SQL = """
-- Batch tracking for idempotency
CREATE TABLE IF NOT EXISTS batches (
    batch_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    record_count INTEGER NOT NULL,
    checksum TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    processed_at TIMESTAMP,
    status TEXT NOT NULL DEFAULT 'PENDING'
);

-- Event tracking for idempotency
CREATE TABLE IF NOT EXISTS processed_events (
    event_hash TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    order_id TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    processed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (batch_id) REFERENCES batches(batch_id)
);

-- Valid order events
CREATE TABLE IF NOT EXISTS order_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    order_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    customer_email TEXT NOT NULL,
    sku TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price TEXT NOT NULL,  -- Stored as string to preserve precision
    currency TEXT NOT NULL,
    status TEXT NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    metadata TEXT,
    batch_id TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (batch_id) REFERENCES batches(batch_id)
);

-- Order current state (latest status per order)
CREATE TABLE IF NOT EXISTS order_state (
    order_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    customer_email TEXT NOT NULL,
    current_status TEXT NOT NULL,
    last_event_id TEXT NOT NULL,
    last_timestamp TIMESTAMP NOT NULL,
    total_quantity INTEGER NOT NULL DEFAULT 0,
    total_amount TEXT NOT NULL DEFAULT '0.00',
    currency TEXT NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Dead letter queue
CREATE TABLE IF NOT EXISTS dead_letter_queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL,
    order_id TEXT NOT NULL,
    raw_data TEXT NOT NULL,
    error_code TEXT NOT NULL,
    error_message TEXT NOT NULL,
    failed_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    retry_count INTEGER NOT NULL DEFAULT 0,
    resolved_at TIMESTAMP,
    resolution_note TEXT
);

-- Indexes for performance
CREATE INDEX IF NOT EXISTS idx_order_events_order_id ON order_events(order_id);
CREATE INDEX IF NOT EXISTS idx_order_events_timestamp ON order_events(timestamp);
CREATE INDEX IF NOT EXISTS idx_order_state_status ON order_state(current_status);
CREATE INDEX IF NOT EXISTS idx_dlq_failed_at ON dead_letter_queue(failed_at);
CREATE INDEX IF NOT EXISTS idx_processed_events_event_id ON processed_events(event_id);
"""


@dataclass
class ValidationContext:
    """Context for validation operations."""
    order_states: dict[str, OrderStatus]  # order_id -> current status
    seen_event_hashes: set[str]  # Set of already processed event hashes
    seen_batch_checksums: set[str]  # Set of already processed batch checksums
    seen_event_ids: set[str]  # Set of already processed event IDs


class OrderValidator:
    """Validates order events against business rules."""

    def __init__(self, context: ValidationContext):
        self.context = context

    def validate(self, event: OrderEvent) -> tuple[bool, Optional[str], Optional[str]]:
        """
        Validate a single order event.
        Returns: (is_valid, error_code, error_message)
        """
        # Check duplicate event ID (idempotency: same ID must never be re-ingested)
        if event.event_id in self.context.seen_event_ids:
            return False, "DUPLICATE_EVENT", f"Duplicate event ID: {event.event_id}"

        # Check duplicate event hash (idempotency)
        event_hash = event.compute_hash()
        if event_hash in self.context.seen_event_hashes:
            return False, "DUPLICATE_EVENT", f"Duplicate event hash: {event_hash}"

        # Check order state machine
        current_status = self.context.order_states.get(event.order_id)
        if current_status is not None:
            # Allow same status (idempotent updates)
            if current_status == event.status:
                return True, None, None

            # Check for regression first (backward movement in the flow)
            if self._is_regression(current_status, event.status):
                return False, "STATUS_REGRESSION", \
                       f"Status regression detected: {current_status.value} -> {event.status.value}"

            # Check allowed forward transitions
            if not OrderStatus.can_transition(current_status, event.status):
                return False, "INVALID_STATUS_TRANSITION", \
                       f"Invalid status transition: {current_status.value} -> {event.status.value} for order {event.order_id}"

        # All validations passed
        return True, None, None

    def _is_regression(self, from_status: OrderStatus, to_status: OrderStatus) -> bool:
        """Check if transition represents a regression (going backward in flow)."""
        flow_order = {
            OrderStatus.PENDING: 0,
            OrderStatus.CONFIRMED: 1,
            OrderStatus.PROCESSING: 2,
            OrderStatus.SHIPPED: 3,
            OrderStatus.DELIVERED: 4,
            OrderStatus.CANCELLED: 5,
            OrderStatus.REFUNDED: 6,
        }
        return flow_order[to_status] < flow_order[from_status]


class BatchProcessor:
    """Processes batches of order events with idempotency and DLQ support."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self._init_db()

    def _init_db(self) -> None:
        """Initialize database schema."""
        with self._get_connection() as conn:
            conn.executescript(SCHEMA_SQL)
            conn.commit()

    @contextmanager
    def _get_connection(self) -> Generator[sqlite3.Connection, None, None]:
        """Get database connection with row factory."""
        conn = sqlite3.connect(self.db_path, timeout=5.0)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()

    def _load_validation_context(self) -> ValidationContext:
        """Load current state for validation."""
        with self._get_connection() as conn:
            # Load order states
            order_states: dict[str, OrderStatus] = {}
            cursor = conn.execute("SELECT order_id, current_status FROM order_state")
            for row in cursor:
                order_states[row['order_id']] = OrderStatus(row['current_status'])

            # Load processed event hashes and event IDs
            seen_hashes: set[str] = set()
            seen_ids: set[str] = set()
            cursor = conn.execute("SELECT event_hash, event_id FROM processed_events")
            for row in cursor:
                seen_hashes.add(row['event_hash'])
                seen_ids.add(row['event_id'])

            # Load processed batch checksums
            seen_batches: set[str] = set()
            cursor = conn.execute("SELECT checksum FROM batches WHERE status = 'COMPLETED'")
            for row in cursor:
                seen_batches.add(row['checksum'])

        return ValidationContext(
            order_states=order_states,
            seen_event_hashes=seen_hashes,
            seen_batch_checksums=seen_batches,
            seen_event_ids=seen_ids,
        )

    def _compute_batch_checksum(self, filepath: Path) -> str:
        """Compute SHA256 checksum of batch file."""
        content = filepath.read_bytes()
        return hashlib.sha256(content).hexdigest()[:32]

    def _is_batch_processed(self, checksum: str) -> bool:
        """Check if batch with this checksum was already processed."""
        with self._get_connection() as conn:
            cursor = conn.execute(
                "SELECT 1 FROM batches WHERE checksum = ? AND status = 'COMPLETED'",
                (checksum,)
            )
            return cursor.fetchone() is not None

    def _register_batch_start(self, header: BatchHeader) -> None:
        """Register batch as started."""
        with self._get_connection() as conn:
            conn.execute(
                """INSERT OR REPLACE INTO batches
                   (batch_id, source, record_count, checksum, status)
                   VALUES (?, ?, ?, ?, 'PROCESSING')""",
                (header.batch_id, header.source, header.record_count, header.checksum)
            )
            conn.commit()

    def _register_batch_completed(self, batch_id: str) -> None:
        """Mark batch as completed."""
        with self._get_connection() as conn:
            conn.execute(
                "UPDATE batches SET status = 'COMPLETED', processed_at = ? WHERE batch_id = ?",
                (datetime.now(timezone.utc).isoformat(), batch_id)
            )
            conn.commit()

    def _register_batch_failed(self, batch_id: str) -> None:
        """Mark batch as failed."""
        with self._get_connection() as conn:
            conn.execute(
                "UPDATE batches SET status = 'FAILED', processed_at = ? WHERE batch_id = ?",
                (datetime.now(timezone.utc).isoformat(), batch_id)
            )
            conn.commit()

    def _persist_event(self, event: OrderEvent, batch_id: str, event_hash: str) -> None:
        """Persist valid event to database."""
        with self._get_connection() as conn:
            # Insert event
            conn.execute(
                """INSERT INTO order_events
                   (event_id, order_id, customer_id, customer_email, sku, quantity,
                    unit_price, currency, status, timestamp, metadata, batch_id)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    event.event_id, event.order_id, event.customer_id, event.customer_email,
                    event.sku, event.quantity, str(event.unit_price), event.currency.value,
                    event.status.value, event.timestamp.isoformat(),
                    json.dumps(event.metadata), batch_id
                )
            )

            # Record processed event hash
            conn.execute(
                "INSERT INTO processed_events (event_hash, event_id, order_id, batch_id) VALUES (?, ?, ?, ?)",
                (event_hash, event.event_id, event.order_id, batch_id)
            )

            # Update order state
            self._update_order_state(conn, event)

            conn.commit()

    def _update_order_state(self, conn: sqlite3.Connection, event: OrderEvent) -> None:
        """Update order_state table with latest event."""
        cursor = conn.execute(
            "SELECT total_quantity, total_amount FROM order_state WHERE order_id = ?",
            (event.order_id,)
        )
        row = cursor.fetchone()

        if row:
            total_qty = row['total_quantity'] + event.quantity
            total_amt = Decimal(row['total_amount']) + (event.unit_price * event.quantity)
        else:
            total_qty = event.quantity
            total_amt = event.unit_price * event.quantity

        conn.execute(
            """INSERT OR REPLACE INTO order_state
               (order_id, customer_id, customer_email, current_status, last_event_id,
                last_timestamp, total_quantity, total_amount, currency, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                event.order_id, event.customer_id, event.customer_email,
                event.status.value, event.event_id, event.timestamp.isoformat(),
                total_qty, str(total_amt.quantize(Decimal('0.01'))),
                event.currency.value, datetime.now(timezone.utc).isoformat()
            )
        )

    def _quarantine_to_dlq(
        self,
        event_id: str,
        order_id: str,
        raw_data: str,
        error_code: str,
        error_message: str
    ) -> None:
        """Add failed record to dead letter queue."""
        with self._get_connection() as conn:
            conn.execute(
                """INSERT INTO dead_letter_queue
                   (event_id, order_id, raw_data, error_code, error_message, failed_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (event_id, order_id, raw_data, error_code, error_message,
                 datetime.now(timezone.utc).isoformat())
            )
            conn.commit()

    # ------------------------------------------------------------------
    # Parsers: yield (event | None, raw_json, event_id, order_id,
    #                error_code, error_message)
    # event is None when the row could not be parsed/validated.
    # ------------------------------------------------------------------

    @staticmethod
    def _unknown_id(raw_json: str, prefix: str) -> str:
        return f"{prefix}-UNKNOWN-{uuid.uuid5(uuid.NAMESPACE_OID, raw_json).hex[:8]}"

    def parse_csv(self, filepath: Path):
        """Parse CSV file, yielding per-row parse results."""
        with open(filepath, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            for row in reader:
                raw_json = json.dumps(row)
                event_id = row.get('event_id') or self._unknown_id(raw_json, 'EVT')
                order_id = row.get('order_id') or 'UNKNOWN'
                try:
                    metadata_raw = row.get('metadata') or '{}'
                    metadata = json.loads(metadata_raw) if isinstance(metadata_raw, str) else metadata_raw
                    event = OrderEvent(
                        event_id=row['event_id'],
                        order_id=row['order_id'],
                        customer_id=row['customer_id'],
                        customer_email=row['customer_email'],
                        sku=row['sku'],
                        quantity=int(row['quantity']),
                        unit_price=row['unit_price'],
                        currency=row['currency'],
                        status=row['status'],
                        timestamp=row['timestamp'],
                        metadata=metadata,
                    )
                    yield event, raw_json, event_id, order_id, None, None
                except Exception as e:
                    yield None, raw_json, event_id, order_id, \
                        "PARSE_ERROR", f"Failed to parse CSV row: {e}"

    def parse_json(self, filepath: Path):
        """Parse JSON file, yielding per-record parse results."""
        with open(filepath, 'r', encoding='utf-8') as f:
            data = json.load(f)
        for item in data:
            raw_json = json.dumps(item)
            event_id = item.get('event_id') or self._unknown_id(raw_json, 'EVT')
            order_id = item.get('order_id') or 'UNKNOWN'
            try:
                metadata_raw = item.get('metadata') or {}
                metadata = json.loads(metadata_raw) if isinstance(metadata_raw, str) else metadata_raw
                event = OrderEvent(
                    event_id=item['event_id'],
                    order_id=item['order_id'],
                    customer_id=item['customer_id'],
                    customer_email=item['customer_email'],
                    sku=item['sku'],
                    quantity=int(item['quantity']),
                    unit_price=item['unit_price'],
                    currency=item['currency'],
                    status=item['status'],
                    timestamp=item['timestamp'],
                    metadata=metadata,
                )
                yield event, raw_json, event_id, order_id, None, None
            except Exception as e:
                yield None, raw_json, event_id, order_id, \
                    "PARSE_ERROR", f"Failed to parse JSON row: {e}"

    # ------------------------------------------------------------------

    def process_batch(self, filepath: Path, format: str = 'csv') -> IngestionStats:
        """Process a single batch file."""
        start_time = time.perf_counter()
        stats = IngestionStats()

        # Compute checksum for idempotency
        checksum = self._compute_batch_checksum(filepath)

        # Check if batch already processed
        if self._is_batch_processed(checksum):
            stats.duplicate_batches = 1
            stats.processing_time_ms = (time.perf_counter() - start_time) * 1000
            logger.info(f"Batch {filepath.name} already processed (duplicate), skipping")
            return stats

        # Create batch header (batch_id derived from filename for stability)
        header = BatchHeader(
            batch_id=f"BATCH-{hashlib.sha256(filepath.name.encode()).hexdigest()[:12].upper()}",
            source=filepath.name,
            record_count=0,  # Updated after parsing
            checksum=checksum
        )

        # Load validation context
        context = self._load_validation_context()

        # Register batch start
        self._register_batch_start(header)

        # Parse and validate
        validator = OrderValidator(context)
        parser = self.parse_csv if format == 'csv' else self.parse_json

        record_count = 0
        for event, raw_json, event_id, order_id, parse_code, parse_msg in parser(filepath):
            record_count += 1
            stats.total_records += 1

            if event is None:
                # Parse/validation failure -> DLQ
                self._quarantine_to_dlq(event_id, order_id, raw_json, parse_code, parse_msg)
                stats.invalid_records += 1
                stats.dlq_records += 1
                logger.warning(f"Quarantined unparseable record {event_id}: {parse_code} - {parse_msg}")
                continue

            # Business-rule validation
            is_valid, error_code, error_message = validator.validate(event)

            if is_valid:
                event_hash = event.compute_hash()
                self._persist_event(event, header.batch_id, event_hash)

                # Update context for subsequent events in same batch
                context.seen_event_hashes.add(event_hash)
                context.seen_event_ids.add(event.event_id)
                context.order_states[event.order_id] = event.status

                stats.valid_records += 1
            else:
                self._quarantine_to_dlq(
                    event.event_id, event.order_id, raw_json,
                    error_code, error_message
                )
                stats.invalid_records += 1
                stats.dlq_records += 1

                if error_code == "DUPLICATE_EVENT":
                    stats.duplicate_events += 1

                logger.warning(f"Quarantined event {event.event_id}: {error_code} - {error_message}")

        # Update batch record count and mark completed
        with self._get_connection() as conn:
            conn.execute(
                "UPDATE batches SET record_count = ? WHERE batch_id = ?",
                (record_count, header.batch_id)
            )
            conn.commit()

        self._register_batch_completed(header.batch_id)

        stats.processing_time_ms = (time.perf_counter() - start_time) * 1000
        logger.info(f"Processed batch {filepath.name}: {stats.to_dict()}")
        return stats

    def process_directory(
        self,
        directory: Path,
        pattern: str = "*.csv",
        format: str = 'csv'
    ) -> IngestionStats:
        """Process all matching files in a directory."""
        total_stats = IngestionStats()
        files = sorted(directory.glob(pattern))

        for filepath in files:
            try:
                batch_stats = self.process_batch(filepath, format)
                total_stats.total_records += batch_stats.total_records
                total_stats.valid_records += batch_stats.valid_records
                total_stats.invalid_records += batch_stats.invalid_records
                total_stats.duplicate_events += batch_stats.duplicate_events
                total_stats.duplicate_batches += batch_stats.duplicate_batches
                total_stats.dlq_records += batch_stats.dlq_records
                total_stats.processing_time_ms += batch_stats.processing_time_ms
            except Exception as e:
                logger.error(f"Failed to process {filepath}: {e}")
                total_stats.invalid_records += 1
                total_stats.dlq_records += 1

        return total_stats

    def get_dlq_records(
        self,
        limit: int = 100,
        offset: int = 0,
        unresolved_only: bool = True
    ) -> list[DLQRecord]:
        """Retrieve DLQ records."""
        with self._get_connection() as conn:
            query = "SELECT * FROM dead_letter_queue"
            params: list = []

            if unresolved_only:
                query += " WHERE resolved_at IS NULL"

            query += " ORDER BY failed_at DESC, id DESC LIMIT ? OFFSET ?"
            params.extend([limit, offset])

            cursor = conn.execute(query, params)
            records = []
            for row in cursor:
                failed_at = datetime.fromisoformat(row['failed_at']) if isinstance(row['failed_at'], str) else row['failed_at']
                resolved_at = row['resolved_at']
                if isinstance(resolved_at, str):
                    resolved_at = datetime.fromisoformat(resolved_at)
                records.append(DLQRecord(
                    id=row['id'],
                    event_id=row['event_id'],
                    order_id=row['order_id'],
                    raw_data=row['raw_data'],
                    error_code=row['error_code'],
                    error_message=row['error_message'],
                    failed_at=failed_at,
                    retry_count=row['retry_count'],
                    resolved_at=resolved_at,
                    resolution_note=row['resolution_note'],
                ))
            return records

    def get_dlq_stats(self) -> dict:
        """Get DLQ statistics."""
        with self._get_connection() as conn:
            cursor = conn.execute(
                """SELECT
                    COUNT(*) as total,
                    SUM(CASE WHEN resolved_at IS NULL THEN 1 ELSE 0 END) as unresolved,
                    SUM(CASE WHEN resolved_at IS NOT NULL THEN 1 ELSE 0 END) as resolved,
                    COUNT(DISTINCT error_code) as error_types
                   FROM dead_letter_queue"""
            )
            row = cursor.fetchone()
            result = dict(row) if row else {}
            # Normalize SUM NULLs (empty table) to 0
            for key in ('total', 'unresolved', 'resolved', 'error_types'):
                result[key] = result.get(key) or 0
            return result

    def get_ingestion_stats(self) -> dict:
        """Get overall ingestion statistics."""
        with self._get_connection() as conn:
            stats: dict = {}

            cursor = conn.execute(
                """SELECT
                    COUNT(*) as total_batches,
                    SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END) as completed,
                    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed,
                    SUM(CASE WHEN status = 'PROCESSING' THEN 1 ELSE 0 END) as processing
                   FROM batches"""
            )
            row = cursor.fetchone()
            batches = dict(row) if row else {}
            for key in ('total_batches', 'completed', 'failed', 'processing'):
                batches[key] = batches.get(key) or 0
            stats['batches'] = batches

            cursor = conn.execute("SELECT COUNT(*) as count FROM order_events")
            stats['events'] = {'total': cursor.fetchone()['count']}

            cursor = conn.execute(
                """SELECT current_status, COUNT(*) as count
                   FROM order_state GROUP BY current_status"""
            )
            stats['orders_by_status'] = {row['current_status']: row['count'] for row in cursor}

            stats['dlq'] = self.get_dlq_stats()

            return stats

    def resolve_dlq_record(self, dlq_id: int, resolution_note: str = "") -> bool:
        """Mark a DLQ record as resolved."""
        with self._get_connection() as conn:
            cursor = conn.execute(
                """UPDATE dead_letter_queue
                   SET resolved_at = ?, resolution_note = ?
                   WHERE id = ? AND resolved_at IS NULL""",
                (datetime.now(timezone.utc).isoformat(), resolution_note, dlq_id)
            )
            conn.commit()
            return cursor.rowcount > 0

    def _increment_retry_count(self, dlq_id: int) -> None:
        """Increment the retry counter for a DLQ record."""
        with self._get_connection() as conn:
            conn.execute(
                "UPDATE dead_letter_queue SET retry_count = retry_count + 1 WHERE id = ?",
                (dlq_id,)
            )
            conn.commit()

    def retry_dlq_record(self, dlq_id: int) -> tuple[bool, str]:
        """Attempt to reprocess a DLQ record.

        Structured to avoid holding a connection open while persisting
        (important on Windows, where open handles block file cleanup).
        """
        # 1. Fetch the record (connection opened and closed)
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM dead_letter_queue WHERE id = ?", (dlq_id,)
            ).fetchone()

        if not row:
            return False, "DLQ record not found"

        raw_data = row['raw_data']

        # 2. Try to build a valid event from the raw data
        try:
            data = json.loads(raw_data)
            if isinstance(data.get('metadata'), str):
                data['metadata'] = json.loads(data['metadata'] or '{}')
            event = OrderEvent(**data)
        except Exception as e:
            self._increment_retry_count(dlq_id)
            return False, f"Retry error: {e}"

        # 3. Validate against current state
        context = self._load_validation_context()
        validator = OrderValidator(context)
        is_valid, error_code, error_message = validator.validate(event)

        if not is_valid:
            self._increment_retry_count(dlq_id)
            return False, f"Retry failed: {error_code} - {error_message}"

        # 4. Persist and resolve
        event_hash = event.compute_hash()
        self._persist_event(event, "DLQ-RETRY", event_hash)
        self.resolve_dlq_record(dlq_id, "Retried and succeeded")
        return True, "Successfully retried and ingested"