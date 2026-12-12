# Resilient E-Commerce Order Ingestion & Validation Engine

A production-ready Python 3.11+ engine for ingesting, validating, and persisting e-commerce order events with fault tolerance, idempotency, and comprehensive testing.

## 🏗️ Architecture

```mermaid
graph TB
    subgraph Input["Input Sources"]
        CSV[CSV Files]
        JSON[JSON Files]
        DIR[Directories]
    end

    subgraph CLI["CLI Layer - argparse"]
        CMD["Subcommands: generate, ingest,
        inspect-dlq, retry-dlq, resolve-dlq, stats"]
    end

    subgraph Core["Core Pipeline"]
        PARSE[Format Parser<br/>CSV/JSON]
        VALID["Validator (Pydantic v2)<br/>email / SKU / quantity / price /<br/>currency / UTC timestamp"]
        STATE["State Machine<br/>status regression & transition checks"]
        IDEMP["Idempotency<br/>batch SHA256 + event hash + event ID"]
        DLQ["Dead Letter Queue<br/>structured error codes"]
        PERSIST["SQLite Persistence<br/>parameterized SQL"]
    end

    subgraph Storage["Storage"]
        DB[("SQLite Database")]
        TABLES["Tables:
        - batches
        - processed_events
        - order_events
        - order_state
        - dead_letter_queue"]
    end

    Input --> CMD
    CMD --> PARSE
    PARSE -->|"row parse failure"| DLQ
    PARSE --> VALID
    VALID --> STATE
    STATE --> IDEMP
    IDEMP -->|Valid| PERSIST
    IDEMP -->|"duplicate / regression /<br/>invalid transition"| DLQ
    PERSIST --> DB
    DB --> TABLES
```

## 🎯 Design Decisions

### 1. Idempotency Strategy
- **Batch-level**: SHA256 checksum of entire file content prevents re-processing identical batches (even under different filenames)
- **Event-level**: Deterministic hash (event_id + order_id + status + timestamp) plus explicit event-ID tracking prevents duplicate events across and within batches
- **Database constraints**: UNIQUE index on `event_id` provides defense-in-depth

### 2. Dead Letter Queue (DLQ) Pattern
- **Quarantine first**: Invalid records never block valid ones
- **Structured errors**: Each DLQ record captures error_code (`PARSE_ERROR`, `DUPLICATE_EVENT`, `INVALID_STATUS_TRANSITION`, `STATUS_REGRESSION`), error_message, raw_data, timestamp
- **Retry capability**: Records can be retried after correction; retry counts are tracked
- **Resolution tracking**: Records can be marked resolved with notes

### 3. State Machine Validation
```
PENDING → CONFIRMED → PROCESSING → SHIPPED → DELIVERED → REFUNDED
    ↓           ↓           ↓           ↓
  CANCELLED   CANCELLED   CANCELLED   CANCELLED
```
- Rejects invalid forward transitions (e.g., PENDING → PROCESSING, skipping CONFIRMED): `INVALID_STATUS_TRANSITION`
- Rejects regressions (e.g., DELIVERED → PENDING): `STATUS_REGRESSION`
- Allows same-status updates (idempotent re-statements)
- First event for an order can have any status

### 4. Data Validation (Pydantic v2)
- **Email**: RFC-compliant regex validation
- **SKU**: Format `CAT-12345-ABC` (category-numeric-suffix)
- **Quantity**: Positive integers only
- **Price**: Decimal with 2-place precision, currency symbol stripping
- **Currency**: ISO 4217 codes + common symbol aliases ($, €, £, ¥)
- **Timestamp**: ISO 8601 + common formats, normalized to UTC

### 5. SQLite Persistence
- **Normalized schema** with foreign keys
- **Indexes** on query-heavy columns (order_id, timestamp, status)
- **ACID transactions** for consistency
- **WAL mode** for concurrent reads

## 🚀 Quick Start

### Installation
```bash
cd python-order-ingestion-engine
pip install -e ".[dev]"
```

### Generate Sample Data
```bash
# Generate mixed clean/dirty batches
python-order-ingestion-engine generate --output-dir ./data --num-batches 10

# Generate only clean data
python-order-ingestion-engine generate --output-dir ./data --clean-only --num-batches 5

# Generate only dirty data for testing (dirty_rate controls corruption density)
python-order-ingestion-engine generate --output-dir ./data --dirty-only --num-batches 3 --dirty-rate 0.3
```

### Ingest Orders
```bash
# Single file (auto-detects csv/json from extension)
python-order-ingestion-engine ingest --input ./data/batch_001_clean.csv --database ./orders.db

# Directory of files
python-order-ingestion-engine ingest --input ./data --database ./orders.db --pattern "*.csv"

# Strict mode (exit code 1 if any invalid records)
python-order-ingestion-engine ingest --input ./data --database ./orders.db --strict
```

### Inspect Dead Letter Queue
```bash
# View unresolved records (table format)
python-order-ingestion-engine inspect-dlq --database ./orders.db --limit 20

# View as JSON
python-order-ingestion-engine inspect-dlq --database ./orders.db --format json

# Show statistics only
python-order-ingestion-engine inspect-dlq --database ./orders.db --stats

# Include resolved records
python-order-ingestion-engine inspect-dlq --database ./orders.db --show-resolved
```

### Retry/Resolve DLQ Records
```bash
# Retry a specific record (after correcting raw_data)
python-order-ingestion-engine retry-dlq --database ./orders.db --dlq-id 5

# Mark as resolved
python-order-ingestion-engine resolve-dlq --database ./orders.db --dlq-id 5 --note "Customer contacted, corrected email"
```

### View Statistics
```bash
# Table format
python-order-ingestion-engine stats --database ./orders.db

# JSON format
python-order-ingestion-engine stats --database ./orders.db --format json
```

## 📊 Example Output

### Ingestion Result
```
=== Batch Ingestion Result ===
Total Records:      287
Valid Records:      245
Invalid Records:    42
Duplicate Events:   12
Duplicate Batches:  0
DLQ Records:        42
Processing Time:    156.23 ms
Success Rate:       85.4%
```

### DLQ Inspection
```
ID     Event ID            Order ID        Error Code                  Message
------------------------------------------------------------------------------------------
1      EVT-001             ORD-001         VALIDATION_ERROR            quantity must be greater than 0
2      EVT-002             ORD-002         INVALID_STATUS_TRANSITION   Invalid status transition: PENDING -> SHIPPED
3      EVT-003             ORD-003         DUPLICATE_EVENT             Duplicate event hash: a1b2c3d4
```

### Statistics
```
=== Ingestion Statistics ===

Batches:
  total_batches: 10
  completed: 10
  failed: 0
  processing: 0

Events:
  total: 2450

Orders by Status:
  PENDING: 450
  CONFIRMED: 520
  PROCESSING: 480
  SHIPPED: 500
  DELIVERED: 500

Dead Letter Queue:
  total: 42
  unresolved: 42
  resolved: 0
  error_types: 5
```

## 🧪 Testing

### Run All Tests
```bash
# With coverage
pytest --cov=order_engine --cov-report=term-missing

# Verbose
pytest -v

# Specific test file
pytest src/order_engine/tests/test_validation.py -v
```

### Test Coverage Targets
| Module | Target |
|--------|--------|
| models.py | 100% |
| pipeline.py | 95% |
| generator.py | 90% |
| cli.py | 85% |

### Test Categories
```bash
# Validation tests
pytest src/order_engine/tests/test_validation.py -v

# Idempotency tests
pytest src/order_engine/tests/test_idempotency.py -v

# DLQ and edge cases
pytest src/order_engine/tests/test_dlq_and_edge_cases.py -v
```

## 📁 Project Structure
```
python-order-ingestion-engine/
├── pyproject.toml           # Project config, dependencies, tool config
├── README.md                # This file
├── src/
│   └── order_engine/
│       ├── __init__.py
│       ├── models.py        # Pydantic models, validation rules
│       ├── generator.py     # Synthetic data generator with dirty data
│       ├── pipeline.py      # ETL pipeline, idempotency, DLQ, SQLite
│       ├── cli.py           # Typer CLI with subcommands
│       └── tests/
│           ├── __init__.py
│           ├── test_validation.py       # Field & state machine validation
│           ├── test_idempotency.py      # Batch/event deduplication
│           └── test_dlq_and_edge_cases.py # DLQ, retry, edge cases
```

## 🔧 Configuration

### Environment Variables
```bash
export ORDER_ENGINE_DB_PATH="./orders.db"
export ORDER_ENGINE_LOG_LEVEL="INFO"
export ORDER_ENGINE_JSON_LOGS="false"
```

### Database Schema
Key tables:
- `batches` - Tracks processed batch files (checksum, status)
- `processed_events` - Event hashes for idempotency
- `order_events` - All valid ingested events
- `order_state` - Current state per order (latest status, totals)
- `dead_letter_queue` - Quarantined invalid records

## 📝 Extending the Engine

### Adding New Validation Rules
1. Add field validators in `models.py` OrderEvent class
2. Add cross-field validators with `@model_validator(mode='after')`
3. Add tests in `test_validation.py`

### Adding New Dirty Data Types
1. Add method to `DirtyDataGenerator` in `generator.py`
2. Call it in `generate_dirty_batch()`
3. Add test in `test_dlq_and_edge_cases.py`

### Adding New CLI Commands
1. Add function in `cli.py`
2. Register with subparser in `build_parser()`
3. Add integration test

## 🏃 Performance Considerations

- **Batch processing**: Single transaction per batch
- **Indexes**: On `order_id`, `timestamp`, `current_status`
- **WAL mode**: Enable for concurrent access: `PRAGMA journal_mode=WAL;`
- **Connection pooling**: Reuse connections within batch processing

## 📄 License

MIT License - see LICENSE file for details.