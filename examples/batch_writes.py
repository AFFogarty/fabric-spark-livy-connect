"""Write a small local dataset to an explicitly chosen Fabric Delta table."""

import argparse
import os
from pathlib import Path

from dotenv import load_dotenv

from fabric.spark.livy.connect import FabricSparkSession


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", required=True, help="Remote table to create or modify.")
    parser.add_argument(
        "--mode", choices=("append", "overwrite", "error", "ignore"),
        default="error",
    )
    args = parser.parse_args()
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    with FabricSparkSession(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli",
        max_local_rows=10_000,
        max_local_bytes=1_048_576,
    ) as spark:
        rows = spark.createDataFrame(
            [(1, "Books"), (2, "Electronics")], "id BIGINT, category STRING",
        )
        rows.write.format("delta").mode(args.mode).saveAsTable(args.table)
        print(f"Write operation completed: table={args.table!r}, mode={args.mode!r}.")


if __name__ == "__main__":
    main()
