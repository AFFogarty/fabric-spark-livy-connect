"""Customer summary using the adapter's supported Spark Connect DataFrame operations."""

import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql.connect import functions as F

from fabric.spark.livy.connect import FabricSparkSession as SparkSession

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

spark = SparkSession(
    workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
    lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
    environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
    authentication="azure-cli",
    livy_session_reuse=True,
)


def run_customer_summary(session):
    return (
        session.table("sf1.store_sales")
        .filter(F.col("ss_customer_sk").isNotNull() & (F.col("ss_sales_price") > 100))
        .groupBy(F.col("ss_customer_sk"))
        .agg(
            F.sum("ss_sales_price").alias("total_amount"),
            F.count("*").alias("order_count"),
        )
        .filter(F.col("total_amount") > 1000)
        .orderBy(F.col("total_amount").desc())
    )


def main() -> None:
    with spark:
        result = run_customer_summary(spark)
        result.show(truncate=False)


if __name__ == "__main__":
    main()
