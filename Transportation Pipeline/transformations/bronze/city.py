from pyspark import pipelines as dp
from pyspark.sql.functions import *

s3 = "s3://goodcabs-project-dm-01/data-store/city"

@dp.materialized_view( #normal view runs the code for the dataframe again and again when u access it but materialized_view stores the data for a longer duration unless it is altered and doesnot need to run the code everytime
    name="transportation.bronze.city",
    comment="City Data Raw Processing",
    table_properties={
        "quality":"bronze",
        "layer":"bronze",
        "source_format":"csv",
        "delta.enableChangeDataFeed":"true", #tracks row level changes in deltalake
        "delta.autoOptimize.optimizeWrite":"true", #shuffles the data into small partitions so there is no need to manually write functions like repartition or coalesce
        "delta.autoOptimize.autoCompact":"true" #after shuffling and processing is done for the final output autoCompact merges those small files together
    }
)
def city_bronze():
    df=spark.read.format("csv").option("header", "true").option("inferSchema", "true").option("delimiter", ",").option("mergeSchema", "true").option("mode", "PERMISSIVE").option("columnNameofCorruptRecord", "corrupt_record").load(s3)
#lets say your schema dosent match for all the tables u have in s3 while merging then in that case it will leave those fields as blanks so u use columnNameofCorruptRecord aalong with it but it can be used independent as well

    df=df.withColumn("file_name",col("_metadata.file_path")).withColumn("ingest_datetime",current_timestamp())

    return df