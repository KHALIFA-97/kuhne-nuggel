from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.email import EmailOperator
from airflow.utils.task_group import TaskGroup 

import pandas as pd
from datetime import datetime,timedelta,timezone

from src.logger import Logger
from src.clean_data import CleanData
from src.extract_data import RequestClientAPI
from src.sql_queries import SqlQueriesManager



default_args={
    "owner":"kuehne nagel",
    "start_date":datetime(2024,1,1),
    "retries":2,
    "depends_on_past":False,
    "email_on_failure":EmailOperator(to="saidi.khalifaa@gmail.com"),
    "retry_delay":timedelta(minutes=1),
    "execution_timeout":timedelta(minutes=30)
}


def extract_data_task(**context):
    
    request_manager= RequestClientAPI(
        base_url=Variable('BASE_URL'),
        auth_url=Variable('AUTH_API'),
        with_auth=True,
        timeout=20,
        api_key=Variable('API_KEY')
    )
    
    try:
        transactions= request_manager.get_req(limit=1000)
        context['ti'].xcom.push(key='extract_data_key',value=transactions)
    except ValueError as e:
        Logger(f"Something went wrong with the get request({Variable('BASE_URL')+Variable('AUTH_API')}):{e}")
    
def clean_data_task(**context):
    
    transactions= context['ti'].pull(task_ids='extract_data_task',key='extract_data_key')
    
    required_columns=['transaction_id','resource_id','operation_date','amount','currency']
    
    data_cleaner=CleanData(
        data=transactions,
        required_columns=required_columns
    )
    
    try:
        cleaned_data= data_cleaner.clean_data() 
        context['ti'].xcom.push(key='clean_data_key',value=cleaned_data)
    except ValueError as e:
        Logger(f"Something went wrong with the data cleaning:{e}")
        

def load_data_task(**context):
    
    cleaned_data= context['ti'].pull(task_ids='clean_data_task',key='clean_data_key')
    
    df =pd.DataFrame(cleaned_data)
    
    query_manager= SqlQueriesManager(
        data=df,
        connection_id='postgres_connection_id'
    )
    try:
        table_flag= query_manager.create_table_ifnot_exists()
        if table_flag:
            total_upserted_lines=query_manager.upsert_data_lines()
            Logger.info(f"The upserted data count:{total_upserted_lines}")
            metrics=query_manager.data_metrics() 
            context['ti'].xcom.push(key='load_data_key',value=metrics)
            print(f"metrics:{metrics}")
    except ValueError as e:
        Logger(f"Something went wrong with the data loading:{e}")

with DAG(
    'data_pipline_dag',
    default_args=default_args,
    schedule='0 2 * * *',
    max_active_runs=1
) as dag:
    start= EmptyOperator(task_id='start')
    end= EmptyOperator(task_id='end')
    
    with TaskGroup('data_group') as sub_pipeline:
        
        extract_data_task_=PythonOperator(
            task_id='extract_data_task',
            python_callable=extract_data_task,
            provide_context=True
        )
        clean_data_task_=PythonOperator(
            task_id='clean_data_task',
            python_callable=clean_data_task,
            provide_context=True
        )
        load_data_task_=PythonOperator(
            task_id='load_data_task',
            python_callable=load_data_task,
            provide_context=True
        )
        extract_data_task_>>clean_data_task_>>load_data_task_
        
start>>sub_pipeline>>end   

