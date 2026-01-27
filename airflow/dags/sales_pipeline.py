from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import pandas as pd
import psycopg2
import os

# Default DAG arguments
default_args = {
    'owner': 'data_engineer',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define DAG
dag = DAG(
    'sales_data_pipeline',
    default_args=default_args,
    description='Basic ETL pipeline with dbt transformation',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 15),
    catchup=False,
)

# Task 1: Load CSV to PostgreSQL
def load_csv_to_postgres():
    """Load CSV file to raw.sales_data table"""
    # Change this path to your actual CSV location
    csv_path = '/opt/airflow/project/sales_sample.csv'

    # csv_path = r'C:\Users\YourName\data-engineering-project\sales_sample.csv'
    df = pd.read_csv(csv_path)
    
    conn = psycopg2.connect(
        host='postgres',
        database='data_engineering_exercise',
        user='airflow',
        password='airflow',  # Change this to your PostgreSQL password
        port=5432
    )
    
    cursor = conn.cursor()
    
    for _, row in df.iterrows():
        insert_query = """
        INSERT INTO raw.sales_data 
        (product_name, category, price, quantity_sold, sale_date, region)
        VALUES (%s, %s, %s, %s, %s, %s)
        """
        cursor.execute(insert_query, tuple(row))
    
    conn.commit()
    cursor.close()
    conn.close()
    print(f"Loaded {len(df)} rows to PostgreSQL")

# Define Tasks
load_task = PythonOperator(
    task_id='load_csv_to_postgres',
    python_callable=load_csv_to_postgres,
    dag=dag,
)

# Task 2: Run dbt models
dbt_project_path = '/opt/airflow/project/sales_analytics'
dbt_run_task = BashOperator(
    task_id='run_dbt_models',
    # bash_command='cd C:\\Users\\YourName\\data-engineering-project\\sales_analytics && dbt run --profiles-dir .',
    bash_command=f'cd {dbt_project_path} && dbt run --profiles-dir .',
    dag=dag,
)

# Task 3: Run dbt tests (optional)
dbt_test_task = BashOperator(
    task_id='run_dbt_tests',
    bash_command=f'cd {dbt_project_path} && dbt test --profiles-dir .',
    dag=dag,
)

# Set task dependencies
load_task >> dbt_run_task >> dbt_test_task