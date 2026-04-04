from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="bronze_accounts",
    cluster_by=["account_id", "customer_id"],
    comment="Raw account records from raw.fintech.accounts. Includes checking, savings, credit, and investment accounts.",
)
def bronze_accounts():
    src_catalog = spark.conf.get("pipelines.source_catalog")
    src_schema  = spark.conf.get("pipelines.source_schema")
    src_table   = f"{src_catalog}.{src_schema}.accounts"

    return (
        spark.readStream.table(src_table)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit(src_table))
    )
