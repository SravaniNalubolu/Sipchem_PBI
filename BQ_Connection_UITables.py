import os
from google.cloud import bigquery
import pandas as pd
#from db_dtypes import *

# Set the path to your service account key file
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "/home/eyr0011/sgc-dev-mro-50bd218db279.json"

# Initialize BigQuery Client
client = bigquery.Client()

project_id = "sgc-dev-mro"
dataset_id = "UI"


dataset_ref = client.dataset("your_dataset", project=project_id)
dataset = client.get_dataset(dataset_id)

print(f"Dataset location: {dataset.location}")
dataset_ref = client.dataset(dataset_id, project=project_id)
tables = client.list_tables(dataset_ref)

print("Project Name : " ,client.project)

print("Dataset: UI")

for table in tables:
    print(table.table_id)