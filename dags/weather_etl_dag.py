# Place this file in your ./dags directory
from airflow.decorators import dag, task
from datetime import datetime
import requests
import pandas as pd
import logging

# Airflow Provider Hook (Airflow's way to interact with external systems)
from airflow.hooks.base import BaseHook 

# Setup logging (This directs output to the Airflow task logs)
log = logging.getLogger(__name__)

@dag(
    # Runs once every hour at the top of the hour (in cron syntax)
    schedule='0 * * * *', 
    start_date=datetime(2024, 1, 1), # Use a past date so the scheduler can immediately run it
    catchup=False,
    tags=['beginner', 'etl', 'weather'],
)
def bay_area_weather_etl():
    """
    An ETL pipeline to fetch Bay Area weather and log it.
    """
    # The TaskFlow API (using @task) automatically handles XComs 
    # (data passing between tasks)

    @task
    def extract_weather_data():
        """Extracts weather data from OpenWeatherMap API."""
        
        # 1. Retrieve the connection details securely
        try:
            conn = BaseHook.get_connection('openweather_api_conn')
            api_key = conn.password # The API key is stored in the password field
            base_url = conn.host
        except Exception as e:
            log.error(f"Could not retrieve connection 'openweather_api_conn'. Error: {e}")
            raise # Fail the task if the connection is missing

        # Example: Coordinates for San Jose, CA (Bay Area)
        lat = 37.3382
        lon = -121.8863
        
        # Construct the full API URL
        url = f"{base_url}/data/2.5/weather?lat={lat}&lon={lon}&appid={api_key}&units=imperial"
        
        # Log the call attempt (without showing the key)
        log.info(f"Attempting to call API for coordinates ({lat}, {lon})...")
        
        response = requests.get(url)
        response.raise_for_status() # Raises exception for 4xx/5xx errors
        
        raw_data = response.json()
        log.info(f"Successfully extracted raw data for {raw_data['name']}.")
        
        return raw_data

    @task
    def transform_data(raw_data: dict):
        """Transforms the raw JSON data into a clean structure."""
        
        # Simple extraction and cleaning
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        temperature = raw_data['main']['temp']
        humidity = raw_data['main']['humidity']
        description = raw_data['weather'][0]['description']
        city_name = raw_data['name']
        
        clean_record = {
            'timestamp': timestamp,
            'location': city_name,
            'temp_f': temperature,
            'humidity_percent': humidity,
            'weather_description': description
        }

        log.info(f"Transformed data: {clean_record}")
        return clean_record

    @task
    def load_data(clean_record: dict):
        """Loads the transformed data into a log file/CSV."""
        
        # Create a DataFrame from the single record
        df_new = pd.DataFrame([clean_record])
        # This path is inside the Docker container, mapped to your local ./logs folder
        file_path = '/opt/airflow/logs/bay_area_weather_log.csv' 
        
        try:
            # Check if file exists to decide whether to write header (read the file)
            df_existing = pd.read_csv(file_path)
            
            # Combine the existing data with the new data
            df_combined = pd.concat([df_existing, df_new], ignore_index=True)
            
            # Write the combined data back (no header since it existed)
            df_combined.to_csv(file_path, index=False)
            log.info(f"Appended data to existing log file: {file_path}")
        except FileNotFoundError:
            # File doesn't exist, create it with header
            df_new.to_csv(file_path, index=False)
            log.info(f"Created new log file at {file_path}")

    # ----------------------------------------
    # Define Task Dependencies (The DAG Graph)
    # ----------------------------------------
    
    # TaskFlow API dependency definition: 
    # output of the first task becomes the input of the second, and so on.
    extracted_data = extract_weather_data()
    transformed_data = transform_data(raw_data=extracted_data)
    load_data(clean_record=transformed_data)
    
# Instantiate the DAG
bay_area_weather_etl()