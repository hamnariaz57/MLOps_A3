from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import requests
import pandas as pd
import os
import psycopg2

DATA_DIR = '/opt/airflow/data'
CSV_PATH = os.path.join(DATA_DIR, 'apod_data.csv')

default_args = {'owner': 'airflow'}

def extract(**context):
    api_key = os.environ.get('NASA_API_KEY') or 'DEMO_KEY'
    url = f'https://api.nasa.gov/planetary/apod?api_key={api_key}'
    r = requests.get(url, timeout=30)
    r.raise_for_status()
    context['ti'].xcom_push(key='raw_json', value=r.json())

def transform(**context):
    raw = context['ti'].xcom_pull(key='raw_json')
    record = {
        'date': raw.get('date'),
        'title': raw.get('title'),
        'url': raw.get('url'),
        'explanation': raw.get('explanation'),
        'media_type': raw.get('media_type')
    }
    df = pd.DataFrame([record])
    os.makedirs(DATA_DIR, exist_ok=True)
    if os.path.exists(CSV_PATH):
        old = pd.read_csv(CSV_PATH, parse_dates=['date'])
        combined = pd.concat([old, df])
        combined.drop_duplicates(subset=['date'], inplace=True)
        combined.to_csv(CSV_PATH, index=False)
    else:
        df.to_csv(CSV_PATH, index=False)
    context['ti'].xcom_push(key='csv_path', value=CSV_PATH)

def load_to_postgres(**context):
    csv_path = context['ti'].xcom_pull(key='csv_path')
    df = pd.read_csv(csv_path)
    row = df.iloc[-1]
    conn = psycopg2.connect(host='postgres', dbname='apod_db', user='airflow', password='airflow')
    cur = conn.cursor()
    insert_sql = '''INSERT INTO apod (apod_date, title, url, explanation, media_type)
                   VALUES (%s,%s,%s,%s,%s)
                   ON CONFLICT (apod_date) DO NOTHING;'''
    cur.execute(insert_sql, (row['date'], row['title'], row['url'], row['explanation'], row.get('media_type')))
    conn.commit()
    cur.close()
    conn.close()

def dvc_add(**context):
    csv_path = context['ti'].xcom_pull(key='csv_path')
    os.chdir('/opt/airflow')
    if not os.path.exists('.dvc'):
        os.system('dvc init --no-scm')
    cmd = f'dvc add {csv_path}'
    rc = os.system(cmd)
    if rc != 0:
        raise RuntimeError('dvc add failed')

def git_commit(**context):
    os.chdir('/opt/airflow')
    files = [f for f in os.listdir('data') if f.endswith('.dvc')]
    if not files:
        files = ['data/apod_data.csv.dvc']
    user = os.environ.get('GIT_USER','airflow-bot')
    email = os.environ.get('GIT_EMAIL','airflow@example.com')
    token = os.environ.get('GIT_TOKEN')
    repo = os.environ.get('GIT_REPO')
    os.system(f'git config user.name "{user}"')
    os.system(f'git config user.email "{email}"')
    os.system('git add ' + ' '.join(files))
    os.system('git commit -m "Add dvc metadata for apod_data.csv [airflow pipeline]" || true')
    if token and repo:
        if 'https://' in repo:
            repo_with_token = repo.replace('https://', f'https://{token}@')
            os.system('git remote remove origin || true')
            os.system(f'git remote add origin {repo_with_token}')
            os.system('git push origin main || true')

with DAG(dag_id='apod_etl_dag', start_date=days_ago(1), schedule_interval='@daily', default_args=default_args, catchup=False) as dag:
    t1 = PythonOperator(task_id='extract', python_callable=extract, provide_context=True)
    t2 = PythonOperator(task_id='transform', python_callable=transform, provide_context=True)
    t3 = PythonOperator(task_id='load', python_callable=load_to_postgres, provide_context=True)
    t4 = PythonOperator(task_id='dvc_add', python_callable=dvc_add, provide_context=True)
    t5 = PythonOperator(task_id='git_commit', python_callable=git_commit, provide_context=True)

    t1 >> t2 >> t3 >> t4 >> t5
