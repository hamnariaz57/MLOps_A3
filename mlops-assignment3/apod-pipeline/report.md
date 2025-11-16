## Assignment Report — NASA APOD ETL Pipeline

**Objective**
Build a reproducible Airflow ETL DAG that extracts APOD data, transforms it, stores it in Postgres and CSV, versions the CSV with DVC, and commits DVC metadata to GitHub.

**Implementation Summary**
- Extraction: `requests` to NASA APOD endpoint (DEMO_KEY or user key).
- Transformation: selected fields written to `data/apod_data.csv`.
- Loading: insert new record into Postgres `apod` table using `psycopg2`.
- DVC: `dvc add data/apod_data.csv` creates `data/apod_data.csv.dvc`.
- Git: `.dvc` files are staged and committed; push requires `GIT_TOKEN` and `GIT_REPO`.

**Files to submit**
- `dags/apod_etl_dag.py`
- `Dockerfile`
- `docker-compose.yml`
- `requirements.txt`
- `sql/create_apod_table.sql`
- `.env.example`
- `report.md`
