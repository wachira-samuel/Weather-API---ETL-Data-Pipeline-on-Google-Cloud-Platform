# Weather-API-ETL Data Pipeline on Google Cloud Platform
This repository showcase my implementation of an end-to-end ETL pipeline, leveraging Google Cloud Platform(GCP) to manage and analyze weather data. This project emphasizes my capabilities in using cloud technologies and data engineering practices to handle real-world data workflows effectively.

## Project Architecture:
<img width="1180" height="800" alt="Screenshot 2024-04-14 at 4 49 27 PM" src="https://github.com/user-attachments/assets/fb3865fe-115c-416e-860f-96ea6c3972c9" />


## Skills Demonstrated

  - **API interaction**: Automated data extraction from OpenWeather API.
  - **Data manipulation**: utilized Python and Pandas to clean and transform data.
  - **Cloud services**: Deployed automated ETL workflows to extract, process and store data on production using GCP services like Cloud Functions, Cloud Scheduler, Big query and Cloud Storage.
 - **Data Visualization**: Created an interactive dashboard using Looker Studio.

![image](https://github.com/michailchionidis/gcp-etl-pipeline/assets/104796421/0e3ec579-2ded-4067-8266-a08bb7de4ab5)

## Technologies Used

  - Python 3.11,Pandas
  - Google Cloud Platform (GCP)
  - BigQuery, Google Cloud Storage, CLoud Function, Cloud Scheduler
  - Looker Studio

## Project Files
- `main.py`: Contains the full code for data extraction, transformation and loading.
- `settings.py`: used to confgure API, GCP service and dataset.
- `requirements.txt`: List all the dependencies necessary to run `main.py`.
  
## Setup and Installation
### Prerequisites
- An acount with OpenWeather to access the WeatherAPI.
- A free trial account on Google Cloud Platform to use cloud services.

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
     
### Running the Project
To execute the ETL pipeline, follow these steps:
1. **API Data Extraction**: Set up your API key and the service account files in `settings.py`.
2. **Data Transformation and Storage**: Run `main.py` to process the extracted data. You should have an active GCP account to store data in Cloud Storage and BigQuery.
3. **Automation**: Deploy your script on Cloud Functions and create Cloud Scheduler job to fully automate and schedule the ETL process.


## Contributions
Contributions to this projet are welcome. Kindly fork this repository and submit a pull request with your proposed changes.

## License
This project is licensed under the Mozilla Public License 2.0


