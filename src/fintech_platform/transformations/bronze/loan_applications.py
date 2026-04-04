from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="bronze_loan_applications",
    cluster_by=["application_id", "customer_id"],
    comment="Raw loan application records from raw.fintech.loan_applications. Covers personal, mortgage, auto, student, business, and credit line products.",
)
def bronze_loan_applications():
    src_catalog = spark.conf.get("pipelines.source_catalog")
    src_schema  = spark.conf.get("pipelines.source_schema")
    src_table   = f"{src_catalog}.{src_schema}.loan_applications"

    return (
        spark.readStream.table(src_table)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit(src_table))
    )
