from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="bronze_fraud_signals",
    cluster_by=["transaction_id", "signal_type"],
    comment="Raw fraud model output signals from raw.fintech.fraud_signals. One transaction can have multiple signals.",
)
def bronze_fraud_signals():
    src_catalog = spark.conf.get("pipelines.source_catalog")
    src_schema  = spark.conf.get("pipelines.source_schema")
    src_table   = f"{src_catalog}.{src_schema}.fraud_signals"

    return (
        spark.readStream.table(src_table)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit(src_table))
    )
