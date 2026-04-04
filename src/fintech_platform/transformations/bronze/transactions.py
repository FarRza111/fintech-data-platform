from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="bronze_transactions",
    cluster_by=["transaction_id", "account_id"],
    comment="Raw financial transactions from raw.fintech.transactions. Highest volume table — 50k rows, grows continuously.",
)
def bronze_transactions():
    src_catalog = spark.conf.get("pipelines.source_catalog")
    src_schema  = spark.conf.get("pipelines.source_schema")
    src_table   = f"{src_catalog}.{src_schema}.transactions"

    return (
        spark.readStream.table(src_table)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit(src_table))
    )
