
import sys

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.sql import functions as F
from pyspark.sql.window import Window


# --------------------------------------------------
# 1. INITIALIZE GLUE JOB
# --------------------------------------------------

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# --------------------------------------------------
# 2. CONFIGURATION
# --------------------------------------------------

SILVER_DB = "youtube_silver_db"

GOLD_BUCKET = "yt-datapipeline-gold-ca-dev"

GOLD_BASE_PATH = (
    f"s3://{GOLD_BUCKET}/youtube/"
)


# --------------------------------------------------
# 3. READ SILVER TABLES FROM GLUE CATALOG
# --------------------------------------------------

def read_silver_table(table_name):

    print(f"Reading Silver table: {table_name}")

    dynamic_frame = glueContext.create_dynamic_frame.from_catalog(
        database=SILVER_DB,
        table_name=table_name
    )

    return dynamic_frame.toDF()


videos = read_silver_table("videos")

api_videos = read_silver_table("api_videos")

categories = read_silver_table("categories")


# --------------------------------------------------
# 4. STANDARDIZE CATEGORY REFERENCE DATA
# --------------------------------------------------

categories = (
    categories
    .select(
        F.col("region").cast("string").alias("region"),
        F.col("category_id").cast("long").alias("category_id"),
        F.when(
            F.trim(F.col("category_title")) == "",
            F.lit("Unknown")
        ).otherwise(
            F.trim(F.col("category_title"))
        ).alias("category_title")
    )
    .dropDuplicates(["region", "category_id"])
)


# --------------------------------------------------
# 5. PREPARE HISTORICAL VIDEO DATA
# --------------------------------------------------

videos = (
    videos
    .withColumn("region", F.col("region").cast("string"))
    .withColumn("category_id", F.col("category_id").cast("long"))
    .filter(
        F.col("video_id").isNotNull()
        & F.col("region").isNotNull()
        & F.col("trending_date").isNotNull()
    )
    .dropDuplicates(["video_id", "region", "trending_date"])
)


# Join historical videos with category reference data

historical = (
    videos
    .join(
        categories,
        on=["region", "category_id"],
        how="left"
    )
    .withColumn(
        "category_title",
        F.coalesce(F.col("category_title"), F.lit("Unknown"))
    )
)


# --------------------------------------------------
# 6. COMMON AGGREGATION FUNCTIONS
# --------------------------------------------------

def video_metrics(include_dislikes=False):

    metrics = [
        F.countDistinct("video_id").alias("video_count"),

        F.sum("views").alias("total_views"),
        F.avg("views").alias("avg_views"),

        F.sum("likes").alias("total_likes"),
        F.avg("likes").alias("avg_likes"),

        F.sum("comment_count").alias("total_comments"),
        F.avg("comment_count").alias("avg_comments")
    ]

    if include_dislikes:

        metrics.extend([
            F.sum("dislikes").alias("total_dislikes"),
            F.avg("dislikes").alias("avg_dislikes")
        ])

    return metrics


# --------------------------------------------------
# 7. HISTORICAL CATEGORY TRENDS
# --------------------------------------------------

historical_category = (
    historical
    .groupBy(
        "region",
        "trending_date",
        "category_id",
        "category_title"
    )
    .agg(*video_metrics(include_dislikes=True))
)

print("Created historical category trends")


# --------------------------------------------------
# 8. GET LATEST HISTORICAL RECORD PER VIDEO
# --------------------------------------------------

window_spec = (
    Window
    .partitionBy("region", "video_id")
    .orderBy(F.col("trending_date").desc())
)

latest_historical = (
    historical
    .withColumn(
        "row_number",
        F.row_number().over(window_spec)
    )
    .filter(F.col("row_number") == 1)
    .drop("row_number")
)


# --------------------------------------------------
# 9. HISTORICAL CHANNEL PERFORMANCE
# --------------------------------------------------

historical_channel = (
    latest_historical
    .withColumn(
        "channel_title",
        F.coalesce(F.col("channel_title"), F.lit("Unknown"))
    )
    .groupBy(
        "region",
        "channel_title"
    )
    .agg(
        *video_metrics(include_dislikes=True),
        F.max("trending_date").alias("latest_trending_date")
    )
)

print("Created historical channel performance")


# --------------------------------------------------
# 10. HISTORICAL REGIONAL PERFORMANCE
# --------------------------------------------------

historical_regional = (
    latest_historical
    .groupBy("region")
    .agg(
        *video_metrics(include_dislikes=True),
        F.max("trending_date").alias("latest_trending_date")
    )
)

print("Created historical regional performance")


# --------------------------------------------------
# 11. PREPARE API VIDEO DATA
# --------------------------------------------------

api_videos = (
    api_videos
    .withColumn("region", F.col("region").cast("string"))
    .withColumn("category_id", F.col("category_id").cast("long"))
    .filter(
        F.col("video_id").isNotNull()
        & F.col("region").isNotNull()
        & F.col("ingestion_date").isNotNull()
    )
    .dropDuplicates([
        "video_id",
        "region",
        "ingestion_date"
    ])
)


# Join API videos with category reference data

api_enriched = (
    api_videos
    .join(
        categories,
        on=["region", "category_id"],
        how="left"
    )
    .withColumn(
        "category_title",
        F.coalesce(F.col("category_title"), F.lit("Unknown"))
    )
)


# --------------------------------------------------
# 12. API CATEGORY PERFORMANCE
# --------------------------------------------------

api_category = (
    api_enriched
    .groupBy(
        "region",
        "ingestion_date",
        "category_id",
        "category_title"
    )
    .agg(*video_metrics())
)

print("Created API category performance")


# --------------------------------------------------
# 13. API CHANNEL PERFORMANCE
# --------------------------------------------------

api_channel = (
    api_enriched
    .withColumn(
        "channel_title",
        F.coalesce(F.col("channel_title"), F.lit("Unknown"))
    )
    .groupBy(
        "region",
        "ingestion_date",
        "channel_id",
        "channel_title"
    )
    .agg(*video_metrics())
)

print("Created API channel performance")


# --------------------------------------------------
# 14. API REGIONAL PERFORMANCE
# --------------------------------------------------

api_regional = (
    api_enriched
    .groupBy(
        "region",
        "ingestion_date"
    )
    .agg(*video_metrics())
)

print("Created API regional performance")

# --------------------------------------------------
# 15. STANDARDIZE ANALYTICS DATASETS
# --------------------------------------------------

from functools import reduce

COMMON_SCHEMA = {
    "analysis_type": "string",
    "region": "string",
    "analysis_date": "string",
    "category_id": "long",
    "category_title": "string",
    "channel_id": "string",
    "channel_title": "string",
    "video_count": "long",
    "total_views": "long",
    "avg_views": "double",
    "total_likes": "long",
    "avg_likes": "double",
    "total_comments": "long",
    "avg_comments": "double",
    "total_dislikes": "long",
    "avg_dislikes": "double"
}


def standardize_analytics(
    dataframe,
    analysis_type,
    date_column
):

    df = dataframe.withColumn(
        "analysis_type",
        F.lit(analysis_type)
    )

    df = df.withColumn(
        "analysis_date",
        F.col(date_column).cast("string")
        if date_column in df.columns
        else F.lit(None).cast("string")
    )

    for column, data_type in COMMON_SCHEMA.items():

        if column not in df.columns:

            df = df.withColumn(
                column,
                F.lit(None).cast(data_type)
            )

        else:

            df = df.withColumn(
                column,
                F.col(column).cast(data_type)
            )

    return df.select(*COMMON_SCHEMA.keys())


# --------------------------------------------------
# 16. COMBINE HISTORICAL ANALYTICS
# --------------------------------------------------

historical_datasets = [

    standardize_analytics(
        historical_category,
        "category",
        "trending_date"
    ),

    standardize_analytics(
        historical_channel,
        "channel",
        "latest_trending_date"
    ),

    standardize_analytics(
        historical_regional,
        "regional",
        "latest_trending_date"
    )
]

historical_gold = reduce(
    lambda df1, df2: df1.unionByName(df2),
    historical_datasets
)

print("Combined historical analytics")


# --------------------------------------------------
# 17. COMBINE API ANALYTICS
# --------------------------------------------------

api_datasets = [

    standardize_analytics(
        api_category,
        "category",
        "ingestion_date"
    ),

    standardize_analytics(
        api_channel,
        "channel",
        "ingestion_date"
    ),

    standardize_analytics(
        api_regional,
        "regional",
        "ingestion_date"
    )
]

api_gold = reduce(
    lambda df1, df2: df1.unionByName(df2),
    api_datasets
)

print("Combined API analytics")


# --------------------------------------------------
# 18. WRITE TWO GOLD DATASETS
# --------------------------------------------------

def write_gold_dataset(dataframe, output_path):

    (
        dataframe
        .write
        .mode("overwrite")
        .format("parquet")
        .partitionBy("region")
        .save(output_path)
    )

    print(f"Successfully written: {output_path}")


write_gold_dataset(
    historical_gold,
    GOLD_BASE_PATH + "historical-analytics/"
)

write_gold_dataset(
    api_gold,
    GOLD_BASE_PATH + "api-analytics/"
)


# --------------------------------------------------
# 19. COMMIT GLUE JOB
# --------------------------------------------------

print("YouTube Silver-to-Gold ETL completed successfully.")

job.commit()

