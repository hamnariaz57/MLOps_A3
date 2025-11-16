# MLOps Assignment 3 — NASA APOD Data Pipeline

This repository contains an Airflow-based ETL pipeline that:
- Extracts NASA APOD JSON data
- Transforms into a clean CSV
- Loads the new row into Postgres
- Adds the CSV to DVC and creates .dvc metadata
- Commits the .dvc file to GitHub (if credentials are provided)

See `dags/apod_etl_dag.py` for the DAG implementation and `sql/create_apod_table.sql` for DB schema.

Quick start:
1. Copy `.env.example` to `.env` and fill values.
2. Build and run:
   ```
   docker-compose build
   docker-compose up -d
   ```
3. Initialize DB schema (use psql or inside postgres container).
4. Open Airflow at http://localhost:8080 and trigger `apod_etl_dag`.
