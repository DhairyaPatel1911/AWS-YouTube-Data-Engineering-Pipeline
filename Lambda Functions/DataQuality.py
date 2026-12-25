import json
import os

import awswrangler as wr
import pandas as pd


SILVER_BUCKET = os.environ.get(
    "SILVER_BUCKET",
    "yt-datapipeline-silver-ca-dev"
)

VALID_REGIONS = {
    "ca",
    "de",
    "fr",
    "gb",
    "in",
    "jp",
    "kr",
    "mx",
    "ru",
    "us"
}


def lambda_handler(event, context):

    print("Starting Silver layer data quality checks")

    results = {
        "videos": validate_videos(),
        "categories": validate_categories(),
        "api_videos": validate_api_videos()
    }

    failures = []

    for dataset_name, result in results.items():

        if result["status"] == "FAILED":

            failures.append({
                "dataset": dataset_name,
                "failures": result["failures"]
            })

    response = {
        "status": "FAILED" if failures else "PASSED",
        "datasets": results
    }

    print(
        json.dumps(
            response,
            indent=2,
            default=str
        )
    )

    # Useful later for Step Functions Catch
    if failures:
        raise ValueError(
            json.dumps(
                response,
                default=str
            )
        )

    return response


# ==========================================================
# VIDEOS
# CSV -> PARQUET
# ==========================================================

def validate_videos():

    path = (
        f"s3://{SILVER_BUCKET}/"
        "youtube/videos/"
    )

    print(f"Validating videos: {path}")

    failures = []

    try:

        df = wr.s3.read_parquet(
            path=path,
            dataset=True
        )

    except Exception as error:

        return failed_read_result(
            "videos",
            error
        )

    print(f"Videos rows: {len(df)}")
    print(f"Videos columns: {df.columns.tolist()}")

    if df.empty:

        failures.append(
            "Videos dataset is empty."
        )

        return quality_result(
            df,
            failures
        )

    required_columns = [
        "video_id",
        "trending_date",
        "title",
        "channel_title",
        "category_id",
        "publish_time",
        "views",
        "likes",
        "comment_count",
        "region"
    ]

    missing_columns = find_missing_columns(
        df,
        required_columns
    )

    if missing_columns:

        failures.append(
            f"Missing required columns: {missing_columns}"
        )

        return quality_result(
            df,
            failures
        )

    # --------------------------------------
    # video_id cannot be null / blank
    # --------------------------------------

    invalid_video_ids = (
        df["video_id"]
        .fillna("")
        .astype(str)
        .str.strip()
        .eq("")
        .sum()
    )

    if invalid_video_ids > 0:

        failures.append(
            f"{invalid_video_ids} invalid video_id values found."
        )

    # --------------------------------------
    # category_id completeness
    # --------------------------------------

    category_null_rate = (
        df["category_id"]
        .isna()
        .mean()
    )

    if category_null_rate > 0.01:

        failures.append(
            "category_id null rate exceeds 1%. "
            f"Actual={category_null_rate:.2%}"
        )

    # --------------------------------------
    # Region
    # --------------------------------------

    validate_regions(
        df,
        failures
    )

    # --------------------------------------
    # Non-negative metrics
    # --------------------------------------

    validate_non_negative(
        df,
        [
            "views",
            "likes",
            "dislikes",
            "comment_count"
        ],
        failures
    )

    # --------------------------------------
    # Dates
    # --------------------------------------

    validate_datetime_column(
        df,
        "publish_time",
        failures,
        max_invalid_rate=0.01,
        utc=True
    )

    validate_datetime_column(
        df,
        "trending_date",
        failures,
        max_invalid_rate=0.01
    )

    # --------------------------------------
    # Duplicates
    #
    # Same video may trend on multiple dates,
    # so this is the logical observation key.
    # --------------------------------------

    duplicate_rate = (
        df.duplicated(
            subset=[
                "video_id",
                "region",
                "trending_date"
            ]
        )
        .mean()
    )

    if duplicate_rate > 0.01:

        failures.append(
            "Videos duplicate rate exceeds 1%. "
            f"Actual={duplicate_rate:.2%}"
        )

    return quality_result(
        df,
        failures
    )


# ==========================================================
# CATEGORIES
# JSON REFERENCE -> PARQUET
# ==========================================================

def validate_categories():

    path = (
        f"s3://{SILVER_BUCKET}/"
        "youtube/categories/"
    )

    print(f"Validating categories: {path}")

    failures = []

    try:

        df = wr.s3.read_parquet(
            path=path,
            dataset=True
        )

    except Exception as error:

        return failed_read_result(
            "categories",
            error
        )

    print(f"Category rows: {len(df)}")
    print(f"Category columns: {df.columns.tolist()}")

    if df.empty:

        failures.append(
            "Categories dataset is empty."
        )

        return quality_result(
            df,
            failures
        )

    required_columns = [
        "category_id",
        "category_title",
        "region"
    ]

    missing_columns = find_missing_columns(
        df,
        required_columns
    )

    if missing_columns:

        failures.append(
            f"Missing required columns: {missing_columns}"
        )

        return quality_result(
            df,
            failures
        )

    # --------------------------------------
    # category_id
    # --------------------------------------

    category_null_count = (
        df["category_id"]
        .isna()
        .sum()
    )

    if category_null_count > 0:

        failures.append(
            f"{category_null_count} null category_id values found."
        )

    # --------------------------------------
    # category_title
    # --------------------------------------

    blank_titles = (
        df["category_title"]
        .fillna("")
        .astype(str)
        .str.strip()
        .eq("")
        .sum()
    )

    if blank_titles > 0:

        failures.append(
            f"{blank_titles} blank category_title values found."
        )

    # --------------------------------------
    # Region
    # --------------------------------------

    validate_regions(
        df,
        failures
    )

    # --------------------------------------
    # category_id should be unique per region
    # --------------------------------------

    duplicate_count = (
        df.duplicated(
            subset=[
                "region",
                "category_id"
            ]
        )
        .sum()
    )

    if duplicate_count > 0:

        failures.append(
            f"{duplicate_count} duplicate "
            "region/category_id records found."
        )

    return quality_result(
        df,
        failures
    )


# ==========================================================
# API VIDEOS
# YOUTUBE API -> PARQUET
# ==========================================================

def validate_api_videos():

    path = (
        f"s3://{SILVER_BUCKET}/"
        "youtube/api-videos/"
    )

    print(f"Validating API videos: {path}")

    failures = []

    try:

        df = wr.s3.read_parquet(
            path=path,
            dataset=True
        )

    except Exception as error:

        return failed_read_result(
            "api-videos",
            error
        )

    print(f"API rows: {len(df)}")
    print(f"API columns: {df.columns.tolist()}")

    if df.empty:

        failures.append(
            "API videos dataset is empty."
        )

        return quality_result(
            df,
            failures
        )

    required_columns = [
        "video_id",
        "title",
        "channel_id",
        "channel_title",
        "category_id",
        "publish_time",
        "views",
        "region",
        "ingestion_date"
    ]

    missing_columns = find_missing_columns(
        df,
        required_columns
    )

    if missing_columns:

        failures.append(
            f"Missing required columns: {missing_columns}"
        )

        return quality_result(
            df,
            failures
        )

    # --------------------------------------
    # video_id
    # --------------------------------------

    invalid_video_ids = (
        df["video_id"]
        .fillna("")
        .astype(str)
        .str.strip()
        .eq("")
        .sum()
    )

    if invalid_video_ids > 0:

        failures.append(
            f"{invalid_video_ids} invalid API video_id values found."
        )

    # --------------------------------------
    # Category completeness
    # --------------------------------------

    category_null_rate = (
        df["category_id"]
        .isna()
        .mean()
    )

    if category_null_rate > 0.01:

        failures.append(
            "API category_id null rate exceeds 1%. "
            f"Actual={category_null_rate:.2%}"
        )

    # --------------------------------------
    # Region
    # --------------------------------------

    validate_regions(
        df,
        failures
    )

    # --------------------------------------
    # Numeric metrics
    # --------------------------------------

    validate_non_negative(
        df,
        [
            "views",
            "likes",
            "comment_count"
        ],
        failures
    )

    # --------------------------------------
    # Publish time
    # --------------------------------------

    validate_datetime_column(
        df,
        "publish_time",
        failures,
        max_invalid_rate=0.01,
        utc=True
    )

    # --------------------------------------
    # Ingestion date
    # --------------------------------------

    validate_datetime_column(
        df,
        "ingestion_date",
        failures,
        max_invalid_rate=0.0
    )

    # --------------------------------------
    # Duplicate API observations
    #
    # A video can appear in different regions or
    # ingestion batches, so use all three fields.
    # --------------------------------------

    duplicate_rate = (
        df.duplicated(
            subset=[
                "video_id",
                "region",
                "ingestion_date"
            ]
        )
        .mean()
    )

    if duplicate_rate > 0.01:

        failures.append(
            "API video duplicate rate exceeds 1%. "
            f"Actual={duplicate_rate:.2%}"
        )

    return quality_result(
        df,
        failures
    )


# ==========================================================
# COMMON VALIDATION FUNCTIONS
# ==========================================================

def find_missing_columns(
    df,
    required_columns
):

    return [
        column
        for column in required_columns
        if column not in df.columns
    ]


def validate_regions(
    df,
    failures
):

    if "region" not in df.columns:
        return

    regions = set(
        df["region"]
        .dropna()
        .astype(str)
        .str.lower()
        .unique()
    )

    invalid_regions = (
        regions
        - VALID_REGIONS
    )

    if invalid_regions:

        failures.append(
            "Invalid regions found: "
            f"{sorted(invalid_regions)}"
        )

    null_region_count = (
        df["region"]
        .isna()
        .sum()
    )

    if null_region_count > 0:

        failures.append(
            f"{null_region_count} rows have null region."
        )


def validate_non_negative(
    df,
    columns,
    failures
):

    for column in columns:

        if column not in df.columns:
            continue

        numeric_values = pd.to_numeric(
            df[column],
            errors="coerce"
        )

        negative_count = (
            numeric_values < 0
        ).sum()

        if negative_count > 0:

            failures.append(
                f"{column} contains "
                f"{negative_count} negative values."
            )


def validate_datetime_column(
    df,
    column,
    failures,
    max_invalid_rate=0.01,
    utc=False
):

    if column not in df.columns:
        return

    converted = pd.to_datetime(
        df[column],
        errors="coerce",
        utc=utc
    )

    invalid_rate = (
        converted
        .isna()
        .mean()
    )

    if invalid_rate > max_invalid_rate:

        failures.append(
            f"{column} invalid rate exceeds "
            f"{max_invalid_rate:.0%}. "
            f"Actual={invalid_rate:.2%}"
        )


def quality_result(
    df,
    failures
):

    return {
        "status": (
            "FAILED"
            if failures
            else "PASSED"
        ),
        "row_count": len(df),
        "failure_count": len(failures),
        "failures": failures
    }


def failed_read_result(
    dataset,
    error
):

    return {
        "status": "FAILED",
        "row_count": 0,
        "failure_count": 1,
        "failures": [
            f"Unable to read {dataset}: {str(error)}"
        ]
    }