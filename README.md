# Large-Scale Data Pipeline with PySpark
NYC 311 service requests: CSV + JSON -> cleaning and quality checks -> Parquet partitioned by year and month -> Spark SQL analysis.

## Run (Databricks Free Edition)
1. Import `pipeline.py` into the workspace.
2. Run the first two cells to create the volume `workspace.default.pipeline`.
3. Upload `requests.csv` and `requests.json` to that volume.
4. Run all.

Data: NYC Open Data, "311 Service Requests from 2020 to Present" (dataset erm2-nwe9).

## Checks
Rows, nulls and repeated keys are printed after reading and cleaning. Rejected rows go to `output/bad_records`. The run fails if the clean data is empty or has duplicate keys.
