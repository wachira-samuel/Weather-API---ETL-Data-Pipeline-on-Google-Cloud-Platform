import requests
import pandas as pd
import os
from google.cloud import storage
import datetime
import json
from google.cloud import bigquery
import settings

#Fetch data from the specified API URL and returns the JSON response
def fetch_api_data(url:str) -> dict:
    response = requests.get(url)
    response.raise_for_status()
    
    return response.json()

#Fetch the current and forecast weather data for multiple locations
def get_weather_data (locations:dict, api_key:str) -> dict:
    base_url= "https://api.openweathermap.org/data/2.5/"
    weather_data={"current":{},"forecast":{}}
    
    for location_name, location in locations.items():
        try:
            current_url=f"{base_url}weather?lat={location['lat']}&lon={location['lon']}&appid={api_key}&units=metric"
            forecast_url=f"{base_url}forecast?lat={location['lat']}&lon={location['lon']}&appid={api_key}&units=metric"
            
            weather_data["current"][location_name]= fetch_api_data(current_url)
            weather_data["forecast"][location_name]=fetch_api_data(forecast_url)
        except requests.exceptions.RequestException as e:
            print(f"error fetching data for location{location_name}:{e}")
    return weather_data

#Transform weather API data into a Pandas  DataFrame suitable for Big Query
def transform_current_weather_data(data_dict:dict) -> pd.DataFrame:
    if isinstance(data_dict['weather'],list):
        data_dict['weather'] = data_dict['weather'][0]
        
    flattened_data = {}
    for key, value in data_dict.items():
        if isinstance(value,dict):
            for sub_key, sub_value in value.items():
                flattened_data[f"{key}_{sub_key}"] = sub_value
        else:
            flattened_data[key] = value
            
    #Convert DataFrame and handle datetime if necessary
    data_df = pd.DataFrame([flattened_data])
    if 'dt' in data_df.columns:
        data_df['dt_txt'] = pd.to_datetime(data_df['dt'], unit='s')
        data_df['dt_txt'] = data_df['dt_txt'].dt.strftime('%Y-%m-%d %H:%M:%S')
        
    return data_df

#Convert a nested dictionary conatining weather data from the Weather API to a pandas Dataframe
def convert_weather_api_dict_to_dataframe(data_dict: dict) -> pd.DataFrame:
    extracted_data = {}
    
    for key, value in data_dict.items():
        if isinstance(value, dict):
            for sub_key, sub_value in value.items():
                extracted_data[f"{key}_{sub_key}"] = sub_value
        else:
            extracted_data[key] = value
    return pd.DataFrame([extracted_data])

#Transform the forecasted weather from weather API to Pandas Dataframe
def transform_forecasted_weather_data(data_dict :dict) ->pd.DataFrame:
    city_dict =data_dict['city']
    city_df = convert_weather_api_dict_to_dataframe(city_dict)
    
    forecasts_dict = data_dict['list']
    forecast_df = pd.DataFrame() 
    for forecast_item in forecasts_dict:
        forecast_item['weather'] = forecast_item['weather'][0]
        forecast_item_df = convert_weather_api_dict_to_dataframe(forecast_item)
        forecast_df = pd.concat([forecast_df,forecast_item_df], ignore_index=True)
        
    return forecast_df.merge(city_df, how='cross')



#Upload JSON object to Google Cloud Storage.
def upload_json_to_gcs(json_data: dict, bucket_name:str, folder_path: str) ->None:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] ="cloud-storage-admin-service-account.json"
    
    client =storage.Client()
    
    #Create a new buckt if it doesn't exit
    try:
        bucket = client.get_bucket(bucket_name)
    except:
        bucket = client.create_bucket(bucket_name)
        
    time_stamp =datetime.datetime.now().strftime("%Y-%m-%d-%H-%M-%S")
    
    filename = f"{time_stamp}.json"
    object_path =os.path.join(folder_path,filename)
    
    blob =bucket.blob(object_path)
    blob.upload_from_string(json.dumps(json_data).encode("utf-8"), content_type="application/json")
    
    print(f"Uploaded {filename} to {bucket_name}/{object_path}")
    

#Upload a pandas DataFrame to a BigQuery Table
def upload_df_to_bigquery( dataframe : pd.DataFrame ,project_id: str, dataset_id: str, table_name:str):
    if settings.is_local_environment:
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = settings.cloud_storage_service_account

    client =bigquery.Client()
    
    dataset_ref =f"{project_id}.{dataset_id}"
    dataset= bigquery.Dataset(dataset_ref)
    dataset.location ="US"
    try:
        dataset = client.create_dataset(dataset, timeout =30)
        print("Created dataset {}.{}".format(client.project, dataset.dataset_id))
    except:
        print("Dataset already exists")
    
    table_id = f"{dataset_ref}.{table_name}"
    
    try:
        job = client.load_table_from_dataframe(dataframe, table_id)
        job.result()
        print("Saved data into BigQuery")
        
    except Exception as e:
        print(dataframe.dtypes)
        print(table_id)
        print(e)
        


def main(request: dict) -> str:
    try:
        request_body = request.get_json()
    except:
        request_body = json.loads(request)

    api_key=settings.api_key

#create dictionary with the cordinates of 5 locations
    locations_dict ={
        'Thessaloniki, GR': {'lat': '40.6403', 'lon': '22.9439'},
    'Paris, FR': {'lat': '48.85341', 'lon': '2.3488'},
    'London, GB': {'lat': '51.50853', 'lon': '-0.12574'},
    'Dubai, AE': {'lat': '25.276987', 'lon': '55.296249'},
    'Los Angeles, US': {'lat': '34.0522', 'lon': '-118.2437'},
    }
    
    weather_data =get_weather_data(locations_dict, api_key)
    current_weather = pd.DataFrame()
    for key, value in weather_data['current'].items():
     current_weather= pd.concat([current_weather, transform_current_weather_data(value)])    
    
    forecast_weather = pd.DataFrame() 
    for key, value in weather_data['forecast'].items():
     forecast_weather = pd.concat([forecast_weather, transform_forecasted_weather_data(value)])
    
    
#Store the current and forecasted weather data
    bucket_name = "your global unique bucket name"
    for key, value in weather_data['current'].items():
        folder_path_current = f'current_weather/{key}'
        json_data = value
        folder_path_current = folder_path_current 
        upload_json_to_gcs(json_data, bucket_name, folder_path_current)

    for key, value in weather_data['forecast'].items():
        folder_path_current = f'forecasted_weather/{key}'
        json_data = value
        folder_path_current = folder_path_current 
        upload_json_to_gcs(json_data, bucket_name, folder_path_current)
    
    upload_df_to_bigquery(dataframe=current_weather, project_id=settings.project_id, dataset_id=settings.dataset_id, table_name = 'current_weather')
    upload_df_to_bigquery(dataframe=forecast_weather, project_id=settings.project_id, dataset_id=settings.dataset_id, table_name = 'forecasted_weather') 
    
    return '200, Success'


if __name__ == "__main__":
    
    data = {} 
    payload = json.dumps(data)
    print(main(payload))