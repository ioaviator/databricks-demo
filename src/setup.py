CATALOG = "workspace"
SCHEMA = "retail_pulse"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.landing")
print("Schema, volume and landing folder are ready.")
