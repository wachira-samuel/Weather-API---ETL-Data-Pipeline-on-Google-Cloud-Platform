from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.models import Variable
import requests, json, pandas as pd
from google.cloud import bigquery, storage

default_args = {
    "owner": "airflow",
    "retries": 1,
}

def extract_weather(**kwargs):
    api_key = Variable.get("weather_api_key")
    city = "Nairobi"
    url = "https://api.openweathermap.org/data/2.5/weather"
    response = requests.get(url, params={"q": city, "appid": api_key, "units": "metric"}, timeout=30)
    response.raise_for_status()
    data = response.json()
    kwargs["ti"].xcom_push(key="raw_weather", value=json.dumps(data))

def transform_weather(**kwargs):
    raw = json.loads(kwargs["ti"].xcom_pull(key="raw_weather", task_ids="extract_weather"))
    df = pd.DataFrame([{
        "city": raw["name"],
        "temperature": raw["main"]["temp"],
        "humidity": raw["main"]["humidity"],
        "description": raw["weather"][0]["description"],
        "timestamp": pd.Timestamp.utcnow().isoformat()
    }])
    kwargs["ti"].xcom_push(key="transformed_weather", value=df.to_json())

def load_to_bigquery(**kwargs):
    data = json.loads(kwargs["ti"].xcom_pull(key="transformed_weather", task_ids="transform_weather"))
    df = pd.DataFrame(data)
    client = bigquery.Client()
    table_id = Variable.get("bq_table_id")  # e.g. "my_project.weather_dataset.weather_table"
    client.load_table_from_dataframe(df, table_id).result()

def load_to_gcs(**kwargs):
    data = kwargs["ti"].xcom_pull(key="transformed_weather", task_ids="transform_weather")
    client = storage.Client()
    bucket = client.bucket(Variable.get("gcs_bucket_name"))
    blob = bucket.blob(f"weather/{pd.Timestamp.utcnow().date()}.json")
    blob.upload_from_string(data, content_type="application/json")

with DAG(
    dag_id="weather_etl_taskflow",
    default_args=default_args,
    schedule_interval="@hourly",
    start_date=days_ago(1),
    catchup=False,
    tags=["weather", "etl", "gcp"],
) as dag:

    extract = PythonOperator(task_id="extract_weather", python_callable=extract_weather)
    transform = PythonOperator(task_id="transform_weather", python_callable=transform_weather)
    bq_load = PythonOperator(task_id="load_to_bigquery", python_callable=load_to_bigquery)
    gcs_load = PythonOperator(task_id="load_to_gcs", python_callable=load_to_gcs)

    extract >> transform >> [bq_load, gcs_load]