# Deployment Notes (Project 2)

- Create S3 prefixes: raw/events/, curated/recommender/, analytics/
- Create Glue job `reco-prepare-job` with script `glue_jobs/glue_prepare_recommenders.py`
- Provide RAW_PATH and OUTPUT_PATH as Glue job arguments or via Airflow operator job_args
- Create IAM roles scoped to the S3 prefixes and KMS keys if required
- Consider lifecycle rules on raw zone and different retention for curated/analytics
