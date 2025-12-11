# Import block
import requests
from datetime import datetime, timedelta
from airflow.models import DAG
from airflow.providers.standard.operators.python import PythonOperator

# Files variable
file_url = "https://cf-courses-data.s3.us.cloud-object-storage.appdomain.cloud/IBM-DB0250EN-SkillsNetwork/labs/Apache%20Airflow/Build%20a%20DAG%20using%20Airflow/web-server-access-log.txt"
input_file = "input_file.txt"
extracted_file = "extracted_file.txt"
visitorids = []
loaded_file = "capitalized.txt"

def download():
  """
  Downloads the file into input_file.txt
  """
  print('Inside Downloading')
  try:
    # Get the file from the url
    response = requests.get(url=file_url)
    response.raise_for_status()

    # Write the file into a .txt file
    with open(input_file, "w") as infile:
      infile.write(response.text)

  except requests.exceptions.RequestException as e:
    print(f"Error during downloading: {e}")
  
def extract():
  """
  Extracts timestamp and visitorid from the downloading file into a .txt file
  """
  print('Inside Extraction')

  try:
    # Read the input_file
    with open(input_file, "r") as infile, open(extracted_file, "w") as outfile:
      for line in infile:
        fields = line.split("#")
        timestamp = fields[0]
        visitorid = fields[3]
        # Write the extracted_file
        outfile.write(timestamp + "#" + visitorid + "\n")
  except Exception as e:
    print(f"Error during extraction: {e}")

def transform():
  """
  Capitalizes the visitorids in a list
  """
  print('Inside Transform')
  try:
    # Read extracted_file
    with open(extracted_file, "r") as infile:
      for line in infile:
        fields = line.split("#")
        visitorid = fields[1]

        #append value into list visitorids
        visitorids.append(visitorid.upper())
  except Exception as e:
    print(f"Error during data transformation: {e}")

def load():
  """
  Loads the visitorids into capitalized.txt
  """
  print("Inside Load")
  try:
    # Write data into loaded_file
    with open(loaded_file, "w") as outfile:
      for visitorid in visitorids:
        outfile.write(visitorid)
  except Exception as e:
    print(f"Error during data loading: {e}")

def check():
  """
  Checks capitalized.txt exists and prints it
  """
  try:
    # Read loaded_file
    with open(loaded_file, "r") as infile:
      for line in infile:
        print(line)
  except Exception as e:
    print(f"Error during data checking: {e}")


# operator args
default_args = {
  'owner': 'ThePythoner',
  'start_date': datetime(2025, 12, 11),
  'email': ['thepythoner.net@gmail.com'],
  'retries': 1,
  'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
  'ETL_Server_Access_Log_Processing',
  default_args=default_args,
  description='Server Access Log DAG',
  schedule=timedelta(days=1),
)

# Define the task named execute_download to call the download function
execute_download = PythonOperator(
  task_id='download',
  python_callable=download,
  dag=dag,
)

# Define the task named execute_extract to call the `extract` function
execute_extract = PythonOperator(
    task_id='extract',
    python_callable=extract,
    dag=dag,
)

# Define the task named execute_transform to call the `transform` function
execute_transform = PythonOperator(
    task_id='transform',
    python_callable=transform,
    dag=dag,
)

# Define the task named execute_load to call the `load` function
execute_load = PythonOperator(
    task_id='load',
    python_callable=load,
    dag=dag,
)

# Define the task named execute_check to call the `check` function
execute_check = PythonOperator(
    task_id='check',
    python_callable=check,
    dag=dag,
)

# Set the dependencies between the taks
execute_download >> execute_extract >> execute_transform >> execute_load >> execute_check