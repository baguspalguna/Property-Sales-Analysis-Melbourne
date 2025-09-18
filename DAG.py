'''
Owner  : Bagus Dwira Palguna

Dataset : Property sales:Melbourne City, dari Kaggle

Objective (Fictional):

Currently, I am a Data Analyst at a real estate company in Melbourne.
The company has public data related to property sales in Melbourne.

I will create a Dashboard Report that highlights the characteristics of properties that sell quickly versus those that do not. 
The characteristics include house specifications, suburban location, distance to the city, agency, and more.

Additionally, the report will provide sales recommendations that can serve as guidance for the marketing and sales teams to optimize property sales. 
In the future, for the development team, the insights can offer a perspective on the ideal house specifications to build.

Users: Marketing division, Sales division

Steps involved:

1. Create a database table >>> Insert raw data into PostgreSQL (syntax provided in the attached file.txt)
2. Pull the dataset from PostgreSQL, clean the data, and post the dataset to Elasticsearch-Kibana via DAG.py
3. Create the dashboard report via Kibana
'''


from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from elasticsearch import Elasticsearch
import datetime as dt
from datetime import datetime, timedelta
import pandas as pd
import re


def fetch_clean_data(**kwargs):
    '''
    Cleaning and normalized the dataset.
    Including: drop duplicate, create new column, normalize column name,
    convert data type, handling missing value.
    '''
    # 1. Fetch data from PostgreSQL
    hook = PostgresHook(postgres_conn_id="postgres_conn")
    conn = hook.get_conn()
    df = pd.read_sql("SELECT * FROM table_m3", conn)

    # 2. Normalize column name
    df.columns = df.columns.str.lower() # lowercasing column
    df.columns = df.columns.str.strip() # remove whitespace
    df.columns = df.columns.str.replace(' ','_') # replace space with underscore
    df.columns = df.columns.str.replace(r'[^a-zA-Z0-9\s]', '', regex=True) # replace unnecessary chars

    # 3. Convert date column to to_datetime (support with Elastic and Kibana)
    df['date'] = pd.to_datetime(df['date'], format='%d/%m/%Y', errors='coerce')
    df['date'] = df['date'].fillna(pd.Timestamp('1970-01-01'))
    df['date'] = df['date'].dt.strftime('%Y-%m-%d')

    # Handling Missing Value
    # 4. Handling missing value on numerical cols by context
    numeric_cols = ["distance", "propertycount"]

    for col in numeric_cols:
        df[col] = df[col].fillna(df.groupby('suburb')[col].transform('median'))
        df[col].fillna(df[col].median(), inplace=True)

    # 5. Handling missing value on categorical cols by context
    
    cat_cols = ['postcode', 'councilarea', 'regionname']

    for col in cat_cols:
        df[col] = df.groupby("suburb")[col].transform(
        lambda x: x.fillna(x.mode().iloc[0] if not x.mode().empty else df[col].mode().iloc[0]))
    
    # 4. Convert postcode to int
    df["postcode"] = df["postcode"].astype(int)

    # 6. Handling missing value in room
    df['bedroom2'] = df['bedroom2'].fillna(df['rooms'])
    df['bathroom'] = df['bathroom'].fillna((df['rooms'] * 0.5).astype(int))
    df['car'] = df['car'].fillna(1)

    # 7. Handling missing value in buildingarea and landsize column
    # fillna with median from similar type and suburb
    df['buildingarea'] = df.groupby(['type', 'suburb'])['buildingarea'].transform(
    lambda x: x.fillna(x.median())) 
    # If there is no median in type and suburb group, fill with global median
    df['buildingarea'].fillna(df['buildingarea'].median(), inplace=True)

    df['landsize'] = df.groupby(['type', 'suburb'])['landsize'].transform(
    lambda x: x.fillna(x.median()))
    # If there is no median in type and suburb group, fill with global median
    df['landsize'].fillna(df['landsize'].median(), inplace=True)

    # 8. Handling missing value in Longtitude and Lattitude
    df['longtitude'] = df.groupby('suburb')['longtitude'].transform(
    lambda x: x.fillna(x.mode()[0]) if not x.mode().empty else 0)

    df['lattitude'] = df.groupby('suburb')['lattitude'].transform(
    lambda x: x.fillna(x.mode()[0]) if not x.mode().empty else 0)

    # 9. Handling missing value in yearbuilt
    df['yearbuilt'] = df.groupby(['type', 'suburb'])['yearbuilt'].transform(
    lambda x: x.fillna(x.mode()[0]) if not x.mode().empty else x)

    df['yearbuilt'].fillna(df['yearbuilt'].mode().iloc[0], inplace=True)

    # 10. Create new columns for extra bedroom
    df["extrabedroompotential"] = df["bedroom2"] - df["rooms"]

    # 11. Create new column for unique id
    df['sellerg'] = df['sellerg'].fillna('Unknown')
    df['address'] = df['address'].fillna('Unknown')
    df['suburb'] = df['suburb'].fillna('Unknown')

    df['propertyid'] = df['suburb'] + '-' + \
                    df['address'].str.replace(' ', '') + '-' + \
                    df['date'] + '-' + \
                    df['sellerg'].str.replace(' ', '')
    
     # 12. Drop duplicate value based on propertyid
    df.drop_duplicates(subset=["propertyid"], inplace=True)


    # 13. Save clean data
    output_path = "/opt/airflow/data/p2m3_data_clean.csv"
    df.to_csv(output_path, index=False)
    print("Data is cleaned & saved")

# Read and Post cleaned data to Elastic Search
def post_to_elasticsearch(**kwargs):
    '''
    Post cleaned data to Elasticsearch.
    '''
     
    es = Elasticsearch("http://elasticsearch:9200")
    df = pd.read_csv("/opt/airflow/data/p2m3_data_clean.csv")

    for i, r in df.iterrows():
        doc=r.to_dict()
        res=es.index(index="frompostgresql", body=doc)


default_args = {
    'owner': 'bagus_palguna',
    'start_date': dt.datetime(2024, 11, 1, 9, 10, 0) - timedelta(hours=8),
    'retries': 1,
    'retry_delay': dt.timedelta(minutes=1),
}

with DAG(dag_id='project_m3',
         default_args=default_args,
         description = 'Postgres to Elastic',
         schedule_interval = "10-30/10 9 * * 6",
         catchup = False  # Every Saturday (day 6) at 09:10 AM
         ) as dag:
    
     fetch_task = PythonOperator(
        task_id ="fetch_clean_data",
        python_callable = fetch_clean_data # run function fetch_celan_data
    )
     
     post_task = PythonOperator(
        task_id = "post_to_elasticsearch",
        python_callable = post_to_elasticsearch
     )

fetch_task >> post_task