from airflow.decorators import task_group
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from to_bronze.tasks.components.extract import Extract
from dags.to_bronze.tasks.components.load_test import Load
from airflow.datasets import Dataset

@task_group
def extract(incremental):            
    table_to_extract = eval(Variable.get('list_table_to_extract'))

    for table_name in table_to_extract:
        current_task = PythonOperator(
            task_id = f'{table_name}',
            python_callable = Extract._extract_source,
            trigger_rule = 'none_failed',
            op_kwargs = {
                'table_name': f'{table_name}',
                'incremental': incremental
            }
        )

        current_task

@task_group
def load(incremental):
    table_to_load = eval(Variable.get('list_table_to_extract'))
    table_pkey = eval(Variable.get('list_PK_to_extract'))
    previous_task = None
    
    for table_name in table_to_load:
        current_task = PythonOperator(
            task_id = f'{table_name}',
            python_callable = Load._load_data,
            trigger_rule = 'none_failed',
            outlets = [Dataset(f'postgres://warehouse-db:5432/warehouse.brz.{table_name}')],
            op_kwargs = {
                'table_name': table_name,
                'table_pkey': table_pkey,
                'incremental': incremental
            },
        )

        if previous_task:
            previous_task >> current_task

        previous_task = current_task