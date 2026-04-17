from pyspark import pipelines as dp
import pyspark.sql.functions as F

s3 = "s3://goodcabs-project-dm-01/data-store/trips"

@dp.table( 
    name="transportation.bronze.trips",
    comment="Streaming ingestion of raw orders data with Auto Loader",
    table_properties={
        "quality": "bronze",
        "layer": "bronze",
        "source_format": "csv",
        "delta.enableChangeDataFeed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
def orders_bronze():
    df = (
        spark.readStream.format("cloudFiles") #this makes sure that new added files will be included in df
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue") #makes sure that if schema changes nothing fails and rescue basically will create a rescue column where if will fill the data if there is a change is schema otherwise null
        .option("cloudFiles.maxFilesPerTrigger", 100)  #batch of 100 files gets created using this
        .load(s3)
    )

    df=df.withColumnRenamed("distance_travelled(km)","distance_travelled_km")

    df = df.withColumn("file_name", F.col("_metadata.file_path")).withColumn("ingest_datetime", F.current_timestamp())

    return df