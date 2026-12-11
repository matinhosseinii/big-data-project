"""Read Ethereum transactions from Parquet and preview them as JSON."""

from __future__ import annotations

import argparse
import json
from collections.abc import Iterator
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path
from typing import Any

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
) -> Iterator[dict[str, Any]]:
    """Yield JSON-ready transactions in their original Parquet row order."""
    parquet_file = pq.ParquetFile(input_path)

    for batch in parquet_file.iter_batches(
        batch_size=batch_size,
        columns=list(TRANSACTION_COLUMNS),
    ):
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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Preview Ethereum transactions from a Parquet dataset as JSON."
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
        default=3,
        help="maximum number of messages to print (default: 3)",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()

    for transaction in islice(read_transactions(args.input), args.limit):
        print(serialize_transaction(transaction))


if __name__ == "__main__":
    main()
