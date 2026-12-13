"""Read-only batch analytics without local-data upload or table prerequisites."""

import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.connect.window import Window

from fabric.spark.livy.connect import FabricSparkSession


def run_analytics(spark: SparkSession) -> None:
    numbers = spark.range(1, 11).withColumn("squared", F.col("id") * F.col("id"))
    numbers.show()
    numbers.printSchema()
    print("Count:", numbers.count())
    print("First rows:", numbers.orderBy("id").take(3))
    print("Arrow rows:", numbers.toArrow().num_rows)
    print(numbers.limit(3).toPandas())

    categories = spark.sql("""
        SELECT * FROM VALUES (0, 'even'), (1, 'odd') AS categories(remainder, category)
    """)
    tagged = numbers.withColumn("remainder", F.col("id") % 2).join(
        categories, "remainder", "inner",
    )
    summary = tagged.groupBy("category").agg(
        F.sum("squared").alias("total_squared"),
        F.count("*").alias("number_count"),
    ).orderBy("category")
    summary.show()

    window = Window.partitionBy("category").orderBy("id").rowsBetween(
        Window.unboundedPreceding, Window.currentRow,
    )
    tagged.withColumn("running_total", F.sum("squared").over(window)).orderBy("id").show()
    numbers.select("id").union(numbers.select("id")).distinct().orderBy("id").show()


def main() -> None:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    with FabricSparkSession(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli",
        livy_session_reuse=True,
    ) as spark:
        run_analytics(spark)


if __name__ == "__main__":
    main()
