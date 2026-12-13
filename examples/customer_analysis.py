import os
from pathlib import Path

from dotenv import load_dotenv

from fabric.spark.livy.connect import FabricSparkSession as SparkSession

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

spark = SparkSession(
    workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
    lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
    environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
    authentication="azure-cli",
    livy_session_reuse=True,
)

def run_table_query(spark):
    """Read an existing table/view named sf1.store_sales in the current namespace."""
    return spark.sql("SELECT * FROM sf1.store_sales")

def run_customer_summary(spark):
    query = """
    SELECT
        ss_customer_sk,
        SUM(ss_sales_price) AS total_amount,
        COUNT(*) AS order_count
    FROM sf1.store_sales
    WHERE ss_customer_sk IS NOT NULL AND ss_sales_price > 100
    GROUP BY ss_customer_sk
    HAVING SUM(ss_sales_price) > 1000
    ORDER BY total_amount DESC
    """
    return spark.sql(query)

def main() -> None:
    with spark:
        run_table_query(spark).show(n=5, truncate=False)
        result = run_customer_summary(spark)
        result.show(truncate=False)

if __name__ == "__main__":
    main()