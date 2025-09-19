# E-commerce Recommendation Data Lake

Scaffold for an e-commerce data lake focused on preparing datasets for recommendation models:
- Airflow DAG (S3 sensor -> Glue job -> Data Quality -> publish curated parquet)
- Glue job template (PySpark) to prepare interaction features
- Data quality utilities (Pandas)
- Unit tests (pytest)
- CI workflow (GitHub Actions)

**Adjust** connection IDs, S3 paths, Glue job names and job args to match your environment.
