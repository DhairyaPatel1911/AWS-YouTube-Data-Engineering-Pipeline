import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, IntegerType


args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "SOURCE_BUCKET",
        "DEST_BUCKET"
    ]
)


sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)

job.init(
    args["JOB_NAME"],
    args
)


# =========================================================
# PATHS
# =========================================================

source_path = (
    f"s3://{args['SOURCE_BUCKET']}/"
    "youtube/raw-statistics/"
)

destination_path = (
    f"s3://{args['DEST_BUCKET']}/"
    "youtube/videos/"
)


print(f"Source: {source_path}")
print(f"Destination: {destination_path}")


# =========================================================
# READ CSV
# =========================================================

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(source_path)
)


print("Original schema:")
df.printSchema()

print(f"Input row count: {df.count()}")


# =========================================================
# STANDARDIZE COLUMN NAMES
# =========================================================

for column in df.columns:

    cleaned_column = (
        column.strip()
        .lower()
        .replace(" ", "_")
    )

    df = df.withColumnRenamed(
        column,
        cleaned_column
    )


# =========================================================
# GET SOURCE FILE PATH
# =========================================================

df = df.withColumn(
    "_source_file",
    F.input_file_name()
)


# =========================================================
# EXTRACT REGION
# =========================================================

df = df.withColumn(
    "region",
    F.lower(
        F.regexp_extract(
            F.col("_source_file"),
            r"region=([^/]+)",
            1
        )
    )
)


# =========================================================
# CLEAN STRING VALUES
# =========================================================

string_columns_to_trim = [
    "video_id",
    "title",
    "channel_title"
]

for column in string_columns_to_trim:

    if column in df.columns:

        df = df.withColumn(
            column,
            F.trim(F.col(column))
        )


# =========================================================
# NUMERIC TYPE CONVERSIONS
# =========================================================

long_columns = [
    "views",
    "likes",
    "dislikes",
    "comment_count"
]

for column in long_columns:

    if column in df.columns:

        df = df.withColumn(
            column,
            F.col(column).cast(LongType())
        )


if "category_id" in df.columns:

    df = df.withColumn(
        "category_id",
        F.col("category_id").cast(IntegerType())
    )


# =========================================================
# DATE CONVERSIONS
# =========================================================

if "trending_date" in df.columns:

    df = df.withColumn(
        "trending_date",
        F.to_date(
            F.col("trending_date"),
            "yy.dd.MM"
        )
    )


if "publish_time" in df.columns:

    df = df.withColumn(
        "publish_time",
        F.to_timestamp(
            F.col("publish_time")
        )
    )


# =========================================================
# BOOLEAN CONVERSIONS
# =========================================================

boolean_columns = [
    "comments_disabled",
    "ratings_disabled",
    "video_error_or_removed"
]

for column in boolean_columns:

    if column in df.columns:

        df = df.withColumn(
            column,
            F.when(
                F.lower(F.col(column).cast("string")) == "true",
                True
            )
            .when(
                F.lower(F.col(column).cast("string")) == "false",
                False
            )
            .otherwise(None)
        )


# =========================================================
# BASIC QUALITY CLEANING
# =========================================================

# video_id should exist
if "video_id" in df.columns:

    df = df.filter(
        F.col("video_id").isNotNull()
        &
        (F.length(F.col("video_id")) > 0)
    )


# category_id should exist
if "category_id" in df.columns:

    df = df.filter(
        F.col("category_id").isNotNull()
    )


# Avoid negative metrics
for column in [
    "views",
    "likes",
    "dislikes",
    "comment_count"
]:

    if column in df.columns:

        df = df.filter(
            F.col(column).isNull()
            |
            (F.col(column) >= 0)
        )


# Remove completely duplicate rows
df = df.dropDuplicates()


# =========================================================
# REMOVE HELPER COLUMN
# =========================================================

df = df.drop("_source_file")


print("Cleaned schema:")
df.printSchema()

print(f"Output row count: {df.count()}")


# =========================================================
# WRITE PARQUET TO SILVER
# =========================================================

(
    df.write
    .mode("overwrite")
    .partitionBy("region")
    .parquet(destination_path)
)


print(
    "Successfully wrote Silver Parquet dataset to "
    f"{destination_path}"
)


job.commit()