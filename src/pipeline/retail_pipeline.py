from pyspark import pipelines as dp
from pyspark.sql import functions as F
# Auto Loader (cloudFiles) source reading files landed in a Unity Catalog volume.
# Adjust "cloudFiles.format" to your file type: json, csv, parquet, avro, text, binaryFile, etc.

@dp.table(
    name="bronze_data",
    comment="Incrementally ingested raw files from /Volumes/workspace/retail_pulse/landing/",
)
def bronze_data():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load("/Volumes/workspace/retail_pulse/landing")
        .withColumn('source_file', F.col('_metadata.file_path'))
        .withColumn('ingested_at', F.current_timestamp() )
    )


@dp.table(
    name="silver_data",
    comment="Silver layer: year/month extracted from timestamp and number binned into size categories",
)
def silver_data():
    return (
        spark.readStream.table("bronze_data")
        .withColumn("year", F.year(F.col("timestamp")))
        .withColumn("month", F.month(F.col("timestamp")))
        .withColumn(
            "number_category",
            F.when(F.col("value").between(1, 30), "small")
            .when(F.col("value").between(31, 60), "big")
            .when(F.col("value").between(61, 100), "large")
            .otherwise(F.lit(None).cast("string")),
        )
    )


@dp.materialized_view(
    name="gold_summary",
    comment="Gold layer: metrics grouped by year, month, and number_category",
)
def gold_summary():
    return (
        spark.read.table("silver_data")
        .groupBy("year", "month", "number_category")
        .agg(
            F.count("*").alias("record_count"),
            F.round(F.avg("value"), 2).alias("avg_value"),
            F.min("value").alias("min_value"),
            F.max("value").alias("max_value"),
        )
    )