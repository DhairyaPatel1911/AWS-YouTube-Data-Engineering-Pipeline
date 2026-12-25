import json
import boto3
import urllib.request
import urllib.parse
import os
from datetime import datetime, timezone


s3 = boto3.client("s3")

BRONZE_BUCKET = os.environ.get(
    "BRONZE_BUCKET",
    "yt-datapipeline-bronze-ca-dev"
)

YOUTUBE_API_KEY = os.environ["YOUTUBE_API_KEY"]


REGIONS = [
    "CA",
    "DE",
    "FR",
    "GB",
    "IN",
    "JP",
    "KR",
    "MX",
    "RU",
    "US"
]

TARGET_COUNT = 50
MAX_RESULTS_PER_REQUEST = 50


def lambda_handler(event, context):

    results = []

    for region in REGIONS:

        print(f"Processing region: {region}")

        videos = get_videos_for_region(
            region=region,
            target_count=TARGET_COUNT
        )

        if not videos:
            print(f"No videos returned for {region}")
            continue

        s3_location = save_to_s3(
            region=region,
            videos=videos
        )

        results.append({
            "region": region,
            "video_count": len(videos),
            "s3_location": s3_location
        })

    return {
        "statusCode": 200,
        "regions_processed": len(results),
        "results": results
    }


def get_videos_for_region(region, target_count):

    all_videos = []

    next_page_token = None

    while len(all_videos) < target_count:

        remaining = target_count - len(all_videos)

        max_results = min(
            MAX_RESULTS_PER_REQUEST,
            remaining
        )

        params = {
            "part": "snippet,statistics",
            "chart": "mostPopular",
            "regionCode": region,
            "maxResults": max_results,
            "key": YOUTUBE_API_KEY
        }

        if next_page_token:
            params["pageToken"] = next_page_token

        query_string = urllib.parse.urlencode(
            params
        )

        url = (
            "https://www.googleapis.com/"
            "youtube/v3/videos?"
            + query_string
        )

        print(
            f"Requesting {max_results} videos "
            f"for region {region}"
        )

        try:

            with urllib.request.urlopen(
                url,
                timeout=30
            ) as response:

                data = json.loads(
                    response
                    .read()
                    .decode("utf-8")
                )

        except Exception as error:

            print(
                f"API error for {region}: {error}"
            )

            break

        items = data.get("items", [])

        if not items:
            print(
                f"No additional videos available "
                f"for {region}"
            )
            break

        all_videos.extend(items)

        print(
            f"{region}: collected "
            f"{len(all_videos)} videos"
        )

        next_page_token = data.get(
            "nextPageToken"
        )

        if not next_page_token:
            print(
                f"No nextPageToken for {region}. "
                f"Stopping at {len(all_videos)}."
            )
            break

    return all_videos[:target_count]


def save_to_s3(region, videos):

    now = datetime.now(
        timezone.utc
    )

    ingestion_date = now.strftime(
        "%Y-%m-%d"
    )

    timestamp = now.strftime(
        "%Y%m%dT%H%M%SZ"
    )

    key = (
        "youtube/api/"
        f"region={region.lower()}/"
        f"ingestion_date={ingestion_date}/"
        f"youtube_trending_{timestamp}.json"
    )

    payload = {
        "region": region,
        "ingestion_timestamp": now.isoformat(),
        "video_count": len(videos),
        "items": videos
    }

    s3.put_object(
        Bucket=BRONZE_BUCKET,
        Key=key,
        Body=json.dumps(payload),
        ContentType="application/json"
    )

    return (
        f"s3://{BRONZE_BUCKET}/{key}"
    )