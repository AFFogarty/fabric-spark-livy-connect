"""Generated and local-data examples sharing one reusable Spark session."""

import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql.connect import functions as F

from fabric.spark.livy.connect import FabricSparkSession as SparkSession

load_dotenv(Path(__file__).resolve().parents[1] / ".env")


def main() -> None:
    with SparkSession(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli",
        livy_session_reuse=True,
    ) as spark:

        # Example 1
        numbers = spark.range(1, 11)
        result = numbers.withColumn("squared", F.col("id") * F.col("id"))
        result.show()

        # Example 2
        sales = [
            ("books", 25.00),
            ("games", 60.00),
            ("books", 15.00),
            ("games", 40.00),
            ("music", 12.00),
        ]
        sales_df = spark.createDataFrame(sales, ["category", "amount"])
        sales_summary = sales_df.groupBy("category").agg(
            F.sum("amount").alias("total_amount"),
            F.count("*").alias("order_count")
        )
        sales_summary.show()


if __name__ == "__main__":
    main()
