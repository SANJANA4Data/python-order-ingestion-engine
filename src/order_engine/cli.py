"""
Professional CLI using argparse with subcommands and structured logging.
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime
from pathlib import Path
from typing import Optional

from .generator import OrderBatchGenerator, generate_sample_data
from .models import IngestionStats
from .pipeline import BatchProcessor


# Configure structured logging
def setup_logging(level: str = "INFO", json_format: bool = False) -> None:
    """Configure logging with optional JSON format."""
    log_level = getattr(logging, level.upper(), logging.INFO)

    if json_format:
        class JsonFormatter(logging.Formatter):
            def format(self, record: logging.LogRecord) -> str:
                log_obj = {
                    "timestamp": datetime.utcnow().isoformat() + "Z",
                    "level": record.levelname,
                    "logger": record.name,
                    "message": record.getMessage(),
                }
                if record.exc_info:
                    log_obj["exception"] = self.formatException(record.exc_info)
                return json.dumps(log_obj)

        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
    else:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S"
            )
        )

    root_logger = logging.getLogger()
    root_logger.setLevel(log_level)
    root_logger.handlers = [handler]

    # Reduce noise from libraries
    logging.getLogger("urllib3").setLevel(logging.WARNING)


def cmd_generate(args: argparse.Namespace) -> int:
    """Generate sample order data."""
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    generator = OrderBatchGenerator(seed=args.seed)

    if args.clean_only:
        # Generate only clean batches
        for i in range(args.num_batches):
            events = generator.generate_clean_batch(
                num_orders=args.orders_per_batch // 3,
                events_per_order=args.events_per_order
            )
            fname = f"batch_{i+1:03d}_clean.{args.format}"
            filepath = output_dir / fname
            if args.format == 'csv':
                generator.write_csv(events, filepath)
            else:
                generator.write_json(events, filepath)
            print(f"Generated {fname} with {len(events)} events")
    elif args.dirty_only:
        # Generate only dirty batches
        for i in range(args.num_batches):
            events = generator.generate_dirty_batch(
                num_orders=args.orders_per_batch // 3,
                events_per_order=args.events_per_order,
                dirty_rate=args.dirty_rate
            )
            fname = f"batch_{i+1:03d}_dirty.{args.format}"
            filepath = output_dir / fname
            if args.format == 'csv':
                generator.write_csv(events, filepath)
            else:
                generator.write_json(events, filepath)
            print(f"Generated {fname} with {len(events)} events")
    else:
        # Generate mixed batches
        headers = generate_sample_data(
            output_dir,
            num_batches=args.num_batches,
            clean_ratio=args.clean_ratio,
            events_per_batch=args.orders_per_batch
        )
        print(f"\nGenerated {len(headers)} batches in {output_dir}")

    return 0


def cmd_ingest(args: argparse.Namespace) -> int:
    """Ingest order batch files."""
    db_path = Path(args.database)
    processor = BatchProcessor(db_path)

    input_path = Path(args.input)
    total_stats = IngestionStats()

    if input_path.is_file():
        # Single file
        format_type = args.format or ('json' if input_path.suffix == '.json' else 'csv')
        stats = processor.process_batch(input_path, format_type)
        total_stats = stats
        _print_stats(stats, "Batch Ingestion Result")
    elif input_path.is_dir():
        # Directory
        pattern = args.pattern or "*.csv"
        format_type = args.format or 'csv'
        stats = processor.process_directory(input_path, pattern, format_type)
        total_stats = stats
        _print_stats(stats, "Directory Ingestion Result")
    else:
        print(f"Error: Input path does not exist: {input_path}", file=sys.stderr)
        return 1

    # Exit with error code if there were invalid records and strict mode
    if args.strict and total_stats.invalid_records > 0:
        print(f"\nStrict mode: {total_stats.invalid_records} invalid records found", file=sys.stderr)
        return 1

    return 0


def cmd_inspect_dlq(args: argparse.Namespace) -> int:
    """Inspect dead letter queue."""
    db_path = Path(args.database)
    processor = BatchProcessor(db_path)

    if args.stats:
        stats = processor.get_dlq_stats()
        print("Dead Letter Queue Statistics:")
        print(json.dumps(stats, indent=2))
        return 0

    records = processor.get_dlq_records(
        limit=args.limit,
        offset=args.offset,
        unresolved_only=not args.show_resolved
    )

    if args.format == 'json':
        output = []
        for r in records:
            output.append({
                'id': r.id,
                'event_id': r.event_id,
                'order_id': r.order_id,
                'raw_data': r.raw_data,
                'error_code': r.error_code,
                'error_message': r.error_message,
                'failed_at': r.failed_at.isoformat(),
                'retry_count': r.retry_count,
            })
        print(json.dumps(output, indent=2))
    else:
        if not records:
            print("No DLQ records found.")
            return 0

        print(f"{'ID':<6} {'Event ID':<20} {'Order ID':<15} {'Error Code':<25} {'Message'}")
        print("-" * 120)
        for r in records:
            msg = r.error_message[:60] + "..." if len(r.error_message) > 60 else r.error_message
            print(f"{r.id:<6} {r.event_id:<20} {r.order_id:<15} {r.error_code:<25} {msg}")

    return 0


def cmd_retry_dlq(args: argparse.Namespace) -> int:
    """Retry a specific DLQ record."""
    db_path = Path(args.database)
    processor = BatchProcessor(db_path)

    success, message = processor.retry_dlq_record(args.dlq_id)
    if success:
        print(f"Success: {message}")
        return 0
    else:
        print(f"Failed: {message}", file=sys.stderr)
        return 1


def cmd_resolve_dlq(args: argparse.Namespace) -> int:
    """Mark a DLQ record as resolved."""
    db_path = Path(args.database)
    processor = BatchProcessor(db_path)

    success = processor.resolve_dlq_record(args.dlq_id, args.note or "Manually resolved")
    if success:
        print(f"DLQ record {args.dlq_id} marked as resolved")
        return 0
    else:
        print(f"Failed to resolve DLQ record {args.dlq_id}", file=sys.stderr)
        return 1


def cmd_stats(args: argparse.Namespace) -> int:
    """Show ingestion statistics."""
    db_path = Path(args.database)
    processor = BatchProcessor(db_path)

    stats = processor.get_ingestion_stats()

    if args.format == 'json':
        print(json.dumps(stats, indent=2, default=str))
    else:
        print("=== Ingestion Statistics ===\n")

        print("Batches:")
        for k, v in stats.get('batches', {}).items():
            print(f"  {k}: {v}")

        print("\nEvents:")
        for k, v in stats.get('events', {}).items():
            print(f"  {k}: {v}")

        print("\nOrders by Status:")
        for status, count in stats.get('orders_by_status', {}).items():
            print(f"  {status}: {count}")

        print("\nDead Letter Queue:")
        for k, v in stats.get('dlq', {}).items():
            print(f"  {k}: {v}")

    return 0


def _print_stats(stats: IngestionStats, title: str) -> None:
    """Pretty print ingestion statistics."""
    print(f"\n=== {title} ===")
    print(f"Total Records:      {stats.total_records}")
    print(f"Valid Records:      {stats.valid_records}")
    print(f"Invalid Records:    {stats.invalid_records}")
    print(f"Duplicate Events:   {stats.duplicate_events}")
    print(f"Duplicate Batches:  {stats.duplicate_batches}")
    print(f"DLQ Records:        {stats.dlq_records}")
    print(f"Processing Time:    {stats.processing_time_ms:.2f} ms")

    if stats.total_records > 0:
        success_rate = (stats.valid_records / stats.total_records) * 100
        print(f"Success Rate:       {success_rate:.1f}%")


def build_parser() -> argparse.ArgumentParser:
    """Build the argument parser with all subcommands."""
    parser = argparse.ArgumentParser(
        prog="python-order-ingestion-engine",
        description="Resilient E-Commerce Order Ingestion & Validation Engine",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Generate sample data
  python-order-ingestion-engine generate --output-dir ./data --num-batches 10

  # Ingest a single file
  python-order-ingestion-engine ingest --input ./data/batch_001_clean.csv --database ./orders.db

  # Ingest a directory
  python-order-ingestion-engine ingest --input ./data --database ./orders.db --pattern "*.csv"

  # Check DLQ
  python-order-ingestion-engine inspect-dlq --database ./orders.db --limit 20

  # Show statistics
  python-order-ingestion-engine stats --database ./orders.db

  # Retry a DLQ record
  python-order-ingestion-engine retry-dlq --database ./orders.db --dlq-id 5
"""
    )

    # Global options
    parser.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="Set logging level"
    )
    parser.add_argument(
        "--json-logs",
        action="store_true",
        help="Output logs in JSON format"
    )

    def add_database_arg(p: argparse.ArgumentParser) -> None:
        """Add the shared --database option to a subparser."""
        p.add_argument(
            "--database", "-d",
            default="./orders.db",
            help="SQLite database path (default: ./orders.db)"
        )

    subparsers = parser.add_subparsers(dest="command", required=True, help="Available commands")

    # generate command
    gen_parser = subparsers.add_parser("generate", help="Generate synthetic order batches")
    gen_parser.add_argument("--output-dir", "-o", default="./sample_data", help="Output directory")
    gen_parser.add_argument("--num-batches", "-n", type=int, default=5, help="Number of batches to generate")
    gen_parser.add_argument("--orders-per-batch", type=int, default=300, help="Orders per batch")
    gen_parser.add_argument("--events-per-order", type=int, default=3, help="Events per order")
    gen_parser.add_argument("--format", choices=["csv", "json"], default="csv", help="Output format")
    gen_parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    gen_parser.add_argument("--clean-only", action="store_true", help="Generate only clean data")
    gen_parser.add_argument("--dirty-only", action="store_true", help="Generate only dirty data")
    gen_parser.add_argument("--clean-ratio", type=float, default=0.7, help="Ratio of clean batches (0-1)")
    gen_parser.add_argument("--dirty-rate", type=float, default=0.2, help="Dirty data injection rate (0-1)")
    gen_parser.set_defaults(func=cmd_generate)

    # ingest command
    ingest_parser = subparsers.add_parser("ingest", help="Ingest order batch files")
    add_database_arg(ingest_parser)
    ingest_parser.add_argument("--input", "-i", required=True, help="Input file or directory")
    ingest_parser.add_argument("--format", choices=["csv", "json"], help="Input format (auto-detected from extension)")
    ingest_parser.add_argument("--pattern", default="*.csv", help="File pattern for directory ingest")
    ingest_parser.add_argument("--strict", action="store_true", help="Exit with error if invalid records found")
    ingest_parser.set_defaults(func=cmd_ingest)

    # inspect-dlq command
    dlq_parser = subparsers.add_parser("inspect-dlq", help="Inspect dead letter queue")
    add_database_arg(dlq_parser)
    dlq_parser.add_argument("--limit", type=int, default=100, help="Maximum records to show")
    dlq_parser.add_argument("--offset", type=int, default=0, help="Offset for pagination")
    dlq_parser.add_argument("--show-resolved", action="store_true", help="Include resolved records")
    dlq_parser.add_argument("--stats", action="store_true", help="Show only statistics")
    dlq_parser.add_argument("--format", choices=["table", "json"], default="table", help="Output format")
    dlq_parser.set_defaults(func=cmd_inspect_dlq)

    # retry-dlq command
    retry_parser = subparsers.add_parser("retry-dlq", help="Retry a DLQ record")
    add_database_arg(retry_parser)
    retry_parser.add_argument("--dlq-id", type=int, required=True, help="DLQ record ID to retry")
    retry_parser.set_defaults(func=cmd_retry_dlq)

    # resolve-dlq command
    resolve_parser = subparsers.add_parser("resolve-dlq", help="Mark DLQ record as resolved")
    add_database_arg(resolve_parser)
    resolve_parser.add_argument("--dlq-id", type=int, required=True, help="DLQ record ID to resolve")
    resolve_parser.add_argument("--note", help="Resolution note")
    resolve_parser.set_defaults(func=cmd_resolve_dlq)

    # stats command
    stats_parser = subparsers.add_parser("stats", help="Show ingestion statistics")
    add_database_arg(stats_parser)
    stats_parser.add_argument("--format", choices=["table", "json"], default="table", help="Output format")
    stats_parser.set_defaults(func=cmd_stats)

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    """Main CLI entry point."""
    parser = build_parser()
    args = parser.parse_args(argv)

    # Setup logging
    setup_logging(args.log_level, args.json_logs)

    # Execute command
    try:
        return args.func(args)
    except KeyboardInterrupt:
        print("\nInterrupted", file=sys.stderr)
        return 130
    except Exception as e:
        logging.exception("Command failed")
        print(f"Error: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())