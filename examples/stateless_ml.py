"""Stateless remote ML on generated data; no training, uploads or model persistence."""

import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.ml.feature import Binarizer, RegexTokenizer, StopWordsRemover, Tokenizer
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect import FabricSparkSession


def run_stateless_ml(spark: SparkSession) -> None:
    text = spark.sql(
        "SELECT * FROM VALUES (1, 'The quick brown fox'), "
        "(2, 'A small Spark example') AS sample(id, text)"
    )
    tokens = Tokenizer(inputCol="text", outputCol="tokens").transform(text)
    StopWordsRemover(inputCol="tokens", outputCol="filtered").transform(tokens).orderBy("id").show()
    RegexTokenizer(
        inputCol="text", outputCol="tokens", pattern=r"\W+", minTokenLength=2,
    ).transform(text).orderBy("id").show()

    numbers = spark.range(4).selectExpr("cast(id as double) as value")
    Binarizer(inputCol="value", outputCol="above_one", threshold=1.0).transform(
        numbers,
    ).orderBy("value").show()


def main() -> None:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    with FabricSparkSession(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli",
    ) as spark:
        run_stateless_ml(spark)


if __name__ == "__main__":
    main()
