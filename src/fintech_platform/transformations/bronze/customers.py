from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="bronze_customers",
    cluster_by=["customer_id"],
    comment="Raw customer profiles landed from raw.fintech.customers. No transformations — source of truth for all customer data.",
)
def bronze_customers():
    src_catalog = spark.conf.get("pipelines.source_catalog")
    src_schema  = spark.conf.get("pipelines.source_schema")
    src_table   = f"{src_catalog}.{src_schema}.customers"

    return (
        spark.readStream.table(src_table)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit(src_table))
    )
