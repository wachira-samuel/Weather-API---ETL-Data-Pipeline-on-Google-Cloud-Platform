# Weather-API-ETL Data Pipeline on Google Cloud Platform
This repository showcase my implementation of an end-to-end ETL pipeline, leveraging Google Cloud Platform(GCP) to manage and analyze weather data. The pipeline is orchestrated using Apache Airflow, which automates and monitors each stage of the workflow from data extraction to loading into cloud storage and BigQuery. 

## Project Architecture:
<img width="1180" height="800" alt="Screenshot 2024-04-14 at 4 49 27 PM" src="https://github.com/user-attachments/assets/fb3865fe-115c-416e-860f-96ea6c3972c9" />


## Skills Demonstrated

  - **API interaction**: Automated data extraction from OpenWeather API.
  - **Data manipulation**: utilized Python and Pandas to clean and transform data.
  - **Cloud services**: Deployed automated ETL workflows to extract, process and store data on production using GCP services like Cloud Functions, Cloud Scheduler, Big query and Cloud Storage.
  - **Pipeline Orchestrtaion**: Designed and managed DAGS(Directed Acyclic Graphs) in Apache Airflow to schedule, monitor and retry ETL tasks automatically.
 - **Data Visualization**: Created an interactive dashboard using Looker Studio.

![image](https://github.com/michailchionidis/gcp-etl-pipeline/assets/104796421/0e3ec579-2ded-4067-8266-a08bb7de4ab5)

## Technologies Used

  - Python 3.11,Pandas
  - Google Cloud Platform (GCP)
  - BigQuery, Google Cloud Storage, CLoud Function, Cloud Scheduler
  - Apache Airflow
  - Looker Studio

## Project Files
- `main.py`: Contains the full code for data extraction, transformation and loading.
- `settings.py`: used to confgure API, GCP service and dataset.
- `requirements.txt`: List all the dependencies necessary to run `main.py`.
- `dags/weather_etl_taskflow.py`:Apache Airflow Dag definiton that orchestrates the ETL pipeline tasks.
  
## Setup and Installation
### Prerequisites
- An acount with OpenWeather to access the WeatherAPI.
- A free trial account on Google Cloud Platform to use cloud services.
- Apache Airflow installed locally or on cloud VM (Python 3.8+ required)

### Configuration

1. **Clone the repository**
  ```git clone https://github.com/wachira-samuel/Weather-API---ETL-Data-Pipeline-on-Google-Cloud-Platform.git ```

2. **Cretae a virtual environment** 
``` python3 -m venv data_venv```

3. **Activate your virtual environment**
 ```data_venv/bin/activate ```
 
4. **Install required Python Libraries**
   ```pip install -r requirements.txt```
   
5. **Set up `settings.py`**
 - Set your OpenWeather API.
 - Configure service account files for Cloud Storage and BigQuery access.
 - Set your GCP project ID and dataset ID.
     
### Running the Project
To execute the ETL pipeline, follow these steps:
1. **API Data Extraction**: Set up your API key and the service account files in `settings.py`.
2. **Data Transformation and Storage**: Run `main.py` to process the extracted data. You should have an active GCP account to store data in Cloud Storage and BigQuery.
3. **Automation**: Deploy your script on Cloud Functions and create a Cloud Scheduler job to automate the ETL process.

## Orchestrtaion with Apache Airflow
The ETL pipeline is orchestrated end-to-end using Apache Airflow, replacing manual scripts execution with fully automated, monitored and fault-tolerant workflow.

## Why Apache Airflow?
While Cloud Scheduler handles simple time-based triggers, Apache Airflow provides:
 1. Task dependency management — tasks only run when their upstream dependencies succeed.
 2. Automatic retries — failed tasks are retried based on configurable policies.
 3. Centralized monitoring — a visual UI to inspect DAG runs, task states, and logs.
 4. Scalability — easily extend the pipeline with new tasks without changing existing logic.

## DAG Structure
The `weather_etl_taskflow` DAG contains for tasks that tun sequentially:

    extract_weather → transform_weather → load_to_bigquery
                                    → load_to_gcs
 1. `extract_weather`   - Calls the OpenWeatherApi and retrieves raw weather data
 2. `transform_weather` - Cleans and transforms the raw data using Pandas
 3. `load_to_bigquery`  - Loads the transformed data into the BigQuery table
 4. `load_to_gcs`       - Stores the transformed data as a file in the Google Cloud Storage.

## AIRFLOW DAG- `dags/weather_etl_taskflow_py`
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


## Airflow Setup
1. Install Apache Airflow
   ``` pip install apache-airflow apache-airflow-providers-google```
2. Initialize the Airflow database
   ```airflow db init```
3. Set Airflow Variables via the UI `Admin -> variables` or CLI:

       airflow variables set weather_api_key "your_openweather_api_key"
   
       airflow variables set bq_table_id "your_project.dataset.table"
   
       airflow variables set gcs_bucket_name "your_gcs_bucket"
4. Copy the DAG file into your Airflow DAGs folder

       cp dags/weather_etl_taskflow.py ~/airflow/dags/
5. Start the Airflow Sceduler and webserver

        airflow scheduler 
        airflow webserver --port 8080
6. Access the Airflow UI at `http://localhost:8080`, enable the `weather_etl_taskflow` DAG and trigger a manual run to verify all tasks pass.

<img width="932" height="471" alt="airflow" src="https://github.com/user-attachments/assets/2dfe4973-91ce-4d6d-b29e-d869ce7648fb" />


## Contributions
Contributions to this projet are welcome. Kindly fork this repository and submit a pull request with your proposed changes.

## License
This project is licensed under the Mozilla Public License 2.0


