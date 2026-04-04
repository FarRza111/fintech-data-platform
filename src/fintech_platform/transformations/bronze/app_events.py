from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="bronze_app_events",
    cluster_by=["customer_id", "event_type"],
    comment="Raw mobile/web app clickstream events from raw.fintech.app_events. Semi-structured — properties_json requires parsing at Silver.",
)
def bronze_app_events():
    src_catalog = spark.conf.get("pipelines.source_catalog")
    src_schema  = spark.conf.get("pipelines.source_schema")
    src_table   = f"{src_catalog}.{src_schema}.app_events"

    return (
        spark.readStream.table(src_table)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit(src_table))
    )
