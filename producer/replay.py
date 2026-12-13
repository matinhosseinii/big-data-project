"""Preview Ethereum transactions from Parquet or replay them to Kafka."""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from collections.abc import Iterator
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq


TRANSACTION_COLUMNS = (
    "hash",
    "block_number",
    "block_timestamp",
    "from_address",
    "to_address",
    "value",
    "gas",
    "gas_price",
)


def read_transactions(
    input_path: str | Path,
    *,
    batch_size: int = 1_024,
    sort_by_time: bool = False,
) -> Iterator[dict[str, Any]]:
    """Yield JSON-ready transactions, optionally ordered by timestamp."""
    parquet_file = pq.ParquetFile(input_path)

    if sort_by_time:
        table = parquet_file.read(columns=list(TRANSACTION_COLUMNS))
        table = table.append_column(
            "_original_row_index",
            pa.array(range(table.num_rows), type=pa.uint64()),
        )
        table = table.sort_by([
            ("block_timestamp", "ascending"),
            ("_original_row_index", "ascending"),
        ]).drop(["_original_row_index"])
        batches = table.to_batches(max_chunksize=batch_size)
    else:
        batches = parquet_file.iter_batches(
            batch_size=batch_size,
            columns=list(TRANSACTION_COLUMNS),
        )

    for batch in batches:
        for row in batch.to_pylist():
            block_timestamp = row["block_timestamp"]
            if not isinstance(block_timestamp, datetime):
                raise TypeError("block_timestamp must be a datetime value")

            yield {
                "hash": row["hash"],
                "block_number": row["block_number"],
                "block_timestamp": block_timestamp.isoformat(),
                "from_address": row["from_address"],
                "to_address": row["to_address"],
                "value": row["value"],
                "gas": row["gas"],
                "gas_price": row["gas_price"],
                "ingestion_time": datetime.now(timezone.utc).isoformat(),
            }


def serialize_transaction(transaction: dict[str, Any]) -> str:
    """Serialize one JSON-ready transaction with the standard JSON module."""
    return json.dumps(transaction)


def _non_negative_integer(value: str) -> int:
    parsed = int(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError("must be zero or greater")
    return parsed


def _positive_rate(value: str) -> float:
    rate = float(value)
    if not math.isfinite(rate) or rate <= 0:
        raise argparse.ArgumentTypeError("must be a finite positive rate")
    return rate


def publish_transactions(args: argparse.Namespace) -> int:
    from confluent_kafka import KafkaException, Producer

    producer = Producer({
        "bootstrap.servers": args.bootstrap_servers,
        "message.timeout.ms": 10_000,
    })
    delivered = 0

    def on_delivery(error, _message) -> None:
        nonlocal delivered
        if error is None:
            delivered += 1

    transactions = read_transactions(args.input, sort_by_time=args.sort_by_time)
    started = time.monotonic()
    try:
        for index in range(args.limit):
            producer.poll(0)
            delay = started + index / args.rate - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            transaction = next(transactions, None)
            if transaction is None:
                break
            payload = serialize_transaction(transaction).encode("utf-8")
            try:
                producer.produce(args.topic, value=payload, on_delivery=on_delivery)
            except (BufferError, KafkaException):
                # This send cannot contribute a successful delivery.
                continue
    finally:
        transactions.close()
        producer.flush(10)

    elapsed = time.monotonic() - started
    failed_or_undelivered = args.limit - delivered
    actual_rate = delivered / elapsed if elapsed > 0 else 0.0
    print(f"Target rate: {args.rate:g} messages/s")
    print(f"Requested message limit: {args.limit}")
    print(f"Successfully delivered: {delivered}")
    print(f"Failed or undelivered: {failed_or_undelivered}")
    print(f"Total elapsed time: {elapsed:.3f} seconds")
    print(f"Actual delivery rate: {actual_rate:.3f} messages/s")
    return int(failed_or_undelivered > 0)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Preview or publish Ethereum transactions from Parquet."
    )
    parser.add_argument(
        "--input",
        required=True,
        type=Path,
        help="path to the Parquet dataset",
    )
    parser.add_argument(
        "--limit",
        type=_non_negative_integer,
        help="maximum number of messages (preview default: 3)",
    )
    parser.add_argument("--preview", action="store_true", help="print JSON locally")
    parser.add_argument(
        "--sort-by-time",
        action="store_true",
        help="replay transactions in chronological order",
    )
    parser.add_argument("--rate", type=_positive_rate, help="target messages per second")
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    parser.add_argument("--topic", default="raw-tx-stream")
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    if args.preview:
        limit = 3 if args.limit is None else args.limit
        transactions = read_transactions(args.input, sort_by_time=args.sort_by_time)
        for transaction in islice(transactions, limit):
            print(serialize_transaction(transaction))
        return 0
    if args.limit is None or args.rate is None:
        parser.error("Kafka publishing requires --limit and --rate")
    return publish_transactions(args)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(f"Replay error: {type(error).__name__}: {error}", file=sys.stderr)
        raise SystemExit(1) from None
