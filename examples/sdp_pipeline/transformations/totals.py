"""Declarative definitions: load through run_pipeline or spark-pipelines, not directly."""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.active()


@dp.materialized_view(name="dbo.sdp_example_totals")
def totals() -> DataFrame:
    return spark.table("dbo.sdp_example_seed").agg(
        F.count("*").alias("items"), F.sum("quantity").alias("quantity"),
    )
