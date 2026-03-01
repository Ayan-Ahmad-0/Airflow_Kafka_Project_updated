from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator


from airflow.utils.dates import days_ago
from datetime import timedelta
import pandas as pd
import os
import psycopg2

# Get DAG directory path
dag_path = os.getcwd()

# Transform data
def transform_data():
    booking = pd.read_csv("/opt/airflow/data/booking.csv", low_memory=False)
    client = pd.read_csv("/opt/airflow/data/client.csv", low_memory=False)
    hotel = pd.read_csv("/opt/airflow/data/hotel.csv", low_memory=False)

    data = pd.merge(booking, client, on='client_id')
    data.rename(columns={'name': 'client_name', 'type': 'client_type'}, inplace=True)

    data = pd.merge(data, hotel, on='hotel_id')
    data.rename(columns={'name': 'hotel_name'}, inplace=True)

    data.booking_date = pd.to_datetime(data.booking_date, infer_datetime_format=True)

    data.loc[data.currency == 'EUR', ['booking_cost']] = data.booking_cost * 327
    data.currency.replace("EUR", "PKR", inplace=True)

    data.loc[data.currency == 'GBP', ['booking_cost']] = data.booking_cost * 378
    data.currency.replace("GBP", "PKR", inplace=True)

    if 'age' in data.columns:
      data.drop(columns=['age'], inplace=True)

    # Drop unnecessary column
    data = data.drop('address', axis=1)
    data.to_csv("/opt/airflow/processed_data/clean_data.csv", index=False)


# Load data into PostgreSQL using COPY
def load_data():
    hook = PostgresHook(postgres_conn_id="112233")
    conn = hook.get_conn() 
    cur = conn.cursor()

    cur.execute("DROP TABLE IF EXISTS booking_record;")


    # Create table
    cur.execute("""
        CREATE TABLE IF NOT EXISTS booking_record (
            client_id INTEGER,
            booking_date TEXT,
            room_type TEXT,
            hotel_id INTEGER,
            booking_cost NUMERIC,
            currency TEXT,
            client_name TEXT,
            client_type TEXT,
            hotel_name TEXT
        );
    """)

    with open('/opt/airflow/processed_data/clean_data.csv', 'r') as f:
        header = f.readline().strip().split(',')
        print("CSV Headers:", header)  # Debug output
        
        
        f.seek(0)
        next(f)  
        
       
        cur.copy_expert(
            "COPY booking_record (client_id, booking_date, room_type, hotel_id, "
            "booking_cost, currency, client_name, client_type, hotel_name) "
            "FROM STDIN WITH CSV",
            f
        )

    conn.commit()
    cur.close()
    conn.close()


default_args = {
    'owner': 'airflow',
    'start_date': days_ago(5)
}

with DAG(
    'booking_ingestion_postgres',
    default_args=default_args,
    description='Load processed booking data into PostgreSQL',
    schedule_interval=timedelta(days=1),
    catchup=False
) as dag:

    transform_task = PythonOperator(
        task_id='transform_data',
        python_callable=transform_data,
    )

    load_task = PythonOperator(
        task_id='load_data',
        python_callable=load_data,
    )

    transform_task >> load_task
