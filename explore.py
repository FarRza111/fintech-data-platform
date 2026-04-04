from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.profile("farrrza").serverless(True).getOrCreate()

# Verify raw source tables
df = spark.table("raw.fintech.transactions")
print(f"Transactions: {df.count():,} rows")
df.show(5)

df.printSchema()