# AWS Logistics Lakehouse

An end-to-end AWS data lakehouse project that models logistics and trailer movement data through Bronze, Silver, and Gold layers.

## Architecture

1. **Bronze:** Raw CSV and Parquet data stored in Amazon S3.
2. **Silver:** Cleaned and partitioned data processed with AWS Glue and Athena.
3. **Gold:** Daily aggregates and business-level reporting tables.
4. **Automation:** AWS Lambda and EventBridge schedule daily jobs.
5. **BI:** `logistics_dashboard.pbix` provides a Power BI reporting view.

## Tech stack

- AWS S3, Glue, Athena, Lambda, and EventBridge
- Python
- Parquet and CSV
- Power BI

## Project structure

- `logistics_dashboard.pbix` - Power BI dashboard
- `readme.md` - Original project notes

## Getting started

Open `logistics_dashboard.pbix` in Microsoft Power BI Desktop to review the dashboard, or connect your AWS Athena/Glue outputs to the report.

> This repository contains portfolio/demo assets and may require AWS credentials and sample data to reproduce the full pipeline.