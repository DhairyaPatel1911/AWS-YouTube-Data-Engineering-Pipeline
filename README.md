# AWS-YouTube-Data-Engineering-Pipeline
End-to-end AWS data engineering pipeline using Python, AWS Lambda, S3, Glue, Athena and QuickSight, implementing Medallion Architecture for YouTube data ingestion, transformation, validation and analytics.

## Project Overview

An end-to-end cloud-based data engineering pipeline
built on AWS using Medallion Architecture.

The pipeline ingests historical YouTube datasets and
YouTube Data API responses, transforms raw data into
validated Parquet datasets, and produces analytical
tables for business intelligence dashboards.

## Architecture

![Architecture](Architecture/YoutubeDataPipeline.png)

The pipeline follows three layers:

- Bronze: Raw data ingestion and storage.
- Silver: Data cleaning, validation and transformation.
- Gold: Aggregated, analytics-ready datasets.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data ingestion and transformation |
| YouTube Data API | API data collection |
| AWS Lambda | Serverless ingestion and processing |
| Amazon S3 | Data lake storage |
| AWS Glue | ETL and data cataloging |
| PySpark | Aggregation and transformation |
| Amazon Athena | SQL analytics |
| Amazon QuickSight | Business intelligence |
| AWS IAM | Resource access management |
| Parquet | Columnar storage format |

## Data Pipeline

### Bronze Layer
- Ingest historical CSV and JSON datasets.
- Collect YouTube video statistics through API calls.
- Store raw files in region-based S3 partitions.

### Silver Layer
- Convert CSV and JSON to Parquet.
- Standardize data types and schemas.
- Handle duplicate records.
- Validate missing values and invalid metrics.
- Partition data by region and ingestion date
  where applicable.

### Gold Layer
- Transform Silver datasets using AWS Glue and PySpark.
- Generate category, channel and regional aggregations.
- Create unified historical and API analytics tables.
- Register datasets in the AWS Glue Data Catalog.

## Data Quality

Validation checks include:
- Missing video IDs
- Duplicate records
- Invalid timestamps
- Negative engagement metrics
- Missing or invalid regions
- Schema consistency

## Analytics

The pipeline supports:
- Category performance analysis
- Top-performing YouTube channels
- Regional performance comparison
- Views, likes and comments analysis
- Historical trending performance

## Dashboards

### Historical YouTube Analytics

![Historical Dashboard](Dashboards/Historical_Analysis_Dashboard.jpg)

### YouTube API Analytics

![API Dashboard](Dashboards/API_Analysis_Dashboard.jpg)

## Project Results

| Metric | Result |
|---|---:|
| Historical video-region records (latest snapshot) | 207,148 |
| Historical views (latest snapshot) | 109.7 billion |
| API analytics video records | 500 |
| API analytics views | 557.2 million |
| Regions represented | 10 |
| Gold analytics tables | 2 |
| QuickSight dashboards | 2 |

Historical results are based on the collected dataset.
Video counts are aggregated across regions and may
include the same video in multiple regions.

## Repository Structure

- `lambda/` - Ingestion, transformation and validation
- `glue/` - PySpark ETL scripts
- `athena/` - SQL analytics and validation queries
- `architecture/` - Architecture diagram
- `dashboards/` - QuickSight dashboard screenshots
- `iam/` - Example IAM policies
- `docs/` - Technical documentation

## Future Improvements

- Automate pipeline orchestration with Step Functions.
- Automate QuickSight SPICE refreshes.
- Add CloudWatch monitoring and alerting.
- Implement infrastructure as code using Terraform.
- Introduce automated data quality reporting.
