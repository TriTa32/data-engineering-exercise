from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.utils.log.logging_mixin import LoggingMixin
import pandas as pd
import psycopg2
import os

logger = LoggingMixin().log

default_args = {
    'owner': 'data_engineer',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': lambda context: logger.error(
        f"Task Failed: {context['task_instance'].task_id}"
    ),
}

dag = DAG(
    'sales_data_pipeline',
    default_args=default_args,
    description='Basic ETL pipeline with dbt transformation',
    schedule='@daily',
    start_date=datetime(2024, 1, 15),
    catchup=False,
)

def load_csv_to_postgres():
    try:
        logger.info("Starting to load CSV data into PostgreSQL")

        csv_path = '/opt/airflow/data/sales_sample-2.csv'
        
        df = pd.read_csv(csv_path)
        
        logger.info(f"Read {len(df)} rows from CSV")
        
        conn = psycopg2.connect(
            host='postgres',            
            database='data_engineering_exercise',          
            user='airflow',
            password='airflow',          
            port=5432
        )
        
        cursor = conn.cursor()
        
        cursor.execute("SELECT COALESCE(MAX(sale_date),'1900-01-01') FROM raw.sales_data")
        last_loaded_date = cursor.fetchone()[0]
        
        df['sale_date'] = pd.to_datetime(df['sale_date'])
        new_df = df[df['sale_date'] > pd.to_datetime(last_loaded_date)]

        if new_df.empty:
            logger.info("No new records found")
            return

        logger.info(f"Found {len(new_df)} new rows")
        
        insert_query = """
            INSERT INTO raw.sales_data 
            (product_name, category, price, quantity_sold, sale_date, region)
            VALUES (%s, %s, %s, %s, %s, %s)
            """

        for _, row in new_df.iterrows():
            cursor.execute(insert_query, tuple(row))
        
        conn.commit()
        
        logger.info("Data loaded successfully into PostgreSQL")
        
    except Exception as e:
        logger.error(f"Error loading data to PostgreSQL: {e}")
        raise e
    
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()
    print(f"Loaded {len(df)} rows to PostgreSQL")
    
def data_quality_check():
    try:
        logger.info("Starting data quality check")

        conn = psycopg2.connect(
            host='postgres',            
            database='data_engineering_exercise',          
            user='airflow',
            password='airflow',          
            port=5432
        )
        
        cursor = conn.cursor()
        
        count_row_validation_query = """SELECT COUNT(*) FROM raw.sales_data"""
        cursor.execute(count_row_validation_query)
        
        total_count = cursor.fetchone()[0]
        
        if total_count == 0:
            raise ValueError("Data quality check failed: No records found in sales_data table")
        
        logger.info(f"Total records in sales_data: {total_count}")
        
        null_count_query = """SELECT COUNT(*) FROM raw.sales_data WHERE product_name IS NULL 
        OR sale_date IS NULL OR price IS NULL"""
        
        cursor.execute(null_count_query)
        null_count = cursor.fetchone()[0]
        
        if null_count > 0:
            raise ValueError(f"Data quality check failed: {null_count} records with NULL product_name")
        
        logger.info("Data quality check passed")
        
        logger.info("Data quality check completed successfully")
        
    except Exception as e:
        logger.error(f"Data quality check error: {e}")
        raise e
    
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()

# Load data Tasks
load_task = PythonOperator(
    task_id='load_csv_to_postgres',
    python_callable=load_csv_to_postgres,
    dag=dag,
)

# data quality check task
data_quality_check = PythonOperator(
    task_id='data_quality_check',
    python_callable=data_quality_check,
    dag=dag,
)

# Task 2: Run dbt models    
dbt_run_task = BashOperator(
    task_id='run_dbt_models',
    bash_command="""set -e && cd /opt/airflow/dbt/sales_analytics && dbt run""",
    dag=dag,
)

# Task 3: Run dbt tests (optional)
dbt_test_task = BashOperator(
    task_id='run_dbt_tests',
    bash_command="""set -e && cd /opt/airflow/dbt/sales_analytics && dbt test""",
    dag=dag,
)

# Set task dependencies
load_task >>  data_quality_check >> dbt_run_task >> dbt_test_task