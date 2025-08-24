# 🚚 AWS Logistics Lakehouse Project

This is an **end-to-end AWS Data Lakehouse** project I built for learning and portfolio.  
It simulates trailer movement events and shows how to ingest, process, and visualize data.

## ⚡ Pipeline
1. **Bronze** → Raw CSV/Parquet in S3 (generated with Python)
2. **Silver** → Cleaned & partitioned in Parquet (Athena + Glue)
3. **Gold** → Daily rollups (aggregates)
4. **Automation** → AWS Lambda + EventBridge (daily jobs)
5. **BI** → Power BI dashboard

## 📂 Project Structure
