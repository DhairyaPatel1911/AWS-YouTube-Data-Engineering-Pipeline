import json
import os
import urllib.parse

import boto3
import pandas as pd
import awswrangler as wr


s3 = boto3.client("s3")

SILVER_BUCKET = os.environ.get(
    "SILVER_BUCKET",
    "yt-datapipeline-silver-ca-dev"
)


def lambda_handler(event, context):

    results = []

    for record in event["Records"]:

        source_bucket = record["s3"]["bucket"]["name"]

        source_key = urllib.parse.unquote_plus(
            record["s3"]["object"]["key"]
        )

        print(f"Processing: s3://{source_bucket}/{source_key}")

        # Only process JSON files
        if not source_key.lower().endswith(".json"):
            print(f"Skipping non-JSON file: {source_key}")
            continue

        try:

            # -----------------------------------
            # CATEGORY / REFERENCE JSON
            # -----------------------------------

            if "youtube/raw-statistics-reference/" in source_key:

                result = process_category_json(
                    bucket=source_bucket,
                    key=source_key
                )

            # -----------------------------------
            # YOUTUBE API JSON
            # -----------------------------------

            elif "youtube/api/" in source_key:

                result = process_api_json(
                    bucket=source_bucket,
                    key=source_key
                )

            else:

                print(
                    f"JSON file does not match a supported "
                    f"Bronze path: {source_key}"
                )

                continue

            results.append(result)

        except Exception as error:

            print(
                f"Failed processing {source_key}: {str(error)}"
            )

            raise

    return {
        "statusCode": 200,
        "processed_count": len(results),
        "results": results
    }


# ==========================================================
# CATEGORY JSON
# ==========================================================

def process_category_json(bucket, key):

    print("Detected category/reference JSON")

    region = extract_region(key)

    data = read_json_from_s3(
        bucket=bucket,
        key=key
    )

    rows = []

    for item in data.get("items", []):

        snippet = item.get(
            "snippet",
            {}
        )

        rows.append({
            "category_id": item.get("id"),
            "category_title": snippet.get("title"),
            "assignable": snippet.get("assignable"),
            "channel_id": snippet.get("channelId"),
        })

    df = pd.DataFrame(rows)

    if df.empty:
        raise ValueError(
            f"No category records found in {key}"
        )

    # -----------------------------------
    # Data type cleanup
    # -----------------------------------

    df["category_id"] = pd.to_numeric(
        df["category_id"],
        errors="coerce"
    )

    if "assignable" in df.columns:

        df["assignable"] = df[
            "assignable"
        ].astype("boolean")

    # -----------------------------------
    # Silver destination
    # -----------------------------------

    destination_path = (
        f"s3://{SILVER_BUCKET}/"
        f"youtube/categories/"
        f"region={region}/"
    )

    print(
        f"Writing category data to: "
        f"{destination_path}"
    )

    wr.s3.to_parquet(
        df=df,
        path=destination_path,
        dataset=True,
        mode="overwrite",
        index=False
    )

    return {
        "type": "category",
        "source": f"s3://{bucket}/{key}",
        "destination": destination_path,
        "region": region,
        "rows": len(df)
    }


# ==========================================================
# YOUTUBE API JSON
# ==========================================================

def process_api_json(bucket, key):

    print("Detected YouTube API JSON")

    region = extract_region(key)

    ingestion_date = extract_ingestion_date(
        key
    )

    data = read_json_from_s3(
        bucket=bucket,
        key=key
    )

    rows = []

    for item in data.get("items", []):

        snippet = item.get(
            "snippet",
            {}
        )

        statistics = item.get(
            "statistics",
            {}
        )

        rows.append({

            "video_id": item.get("id"),

            "title": snippet.get(
                "title"
            ),

            "channel_id": snippet.get(
                "channelId"
            ),

            "channel_title": snippet.get(
                "channelTitle"
            ),

            "category_id": snippet.get(
                "categoryId"
            ),

            "publish_time": snippet.get(
                "publishedAt"
            ),

            "views": statistics.get(
                "viewCount"
            ),

            "likes": statistics.get(
                "likeCount"
            ),

            "comment_count": statistics.get(
                "commentCount"
            ),
        })

    df = pd.DataFrame(rows)

    if df.empty:
        raise ValueError(
            f"No video records found in {key}"
        )

    # -----------------------------------
    # Numeric conversions
    # -----------------------------------

    numeric_columns = [
        "category_id",
        "views",
        "likes",
        "comment_count"
    ]

    for column in numeric_columns:

        if column not in df.columns:
            df[column] = pd.NA

        df[column] = (
            pd.to_numeric(
                df[column],
                errors="coerce"
            )
            .astype("Int64")
        )

    # -----------------------------------
    # Timestamp conversion
    # -----------------------------------

    df["publish_time"] = pd.to_datetime(
        df["publish_time"],
        errors="coerce",
        utc=True
    )

    # -----------------------------------
    # Remove duplicates
    # -----------------------------------

    df = df.drop_duplicates(
        subset=["video_id"]
    )

    # -----------------------------------
    # Silver destination
    # -----------------------------------

    destination_path = (
        f"s3://{SILVER_BUCKET}/"
        f"youtube/api-videos/"
        f"region={region}/"
        f"ingestion_date={ingestion_date}/"
    )

    print(
        f"Writing API video data to: "
        f"{destination_path}"
    )

    wr.s3.to_parquet(
        df=df,
        path=destination_path,
        dataset=True,
        mode="append",
        index=False
    )

    return {
        "type": "api_video",
        "source": f"s3://{bucket}/{key}",
        "destination": destination_path,
        "region": region,
        "ingestion_date": ingestion_date,
        "rows": len(df)
    }


# ==========================================================
# SHARED FUNCTIONS
# ==========================================================

def read_json_from_s3(bucket, key):

    response = s3.get_object(
        Bucket=bucket,
        Key=key
    )

    body = response[
        "Body"
    ].read().decode(
        "utf-8"
    )

    return json.loads(body)


def extract_region(key):

    if "region=" not in key:

        raise ValueError(
            f"Region not found in S3 key: {key}"
        )

    region = (
        key.split("region=")[1]
        .split("/")[0]
        .lower()
    )

    return region


def extract_ingestion_date(key):

    if "ingestion_date=" not in key:
        return None

    return (
        key.split("ingestion_date=")[1]
        .split("/")[0]
    )