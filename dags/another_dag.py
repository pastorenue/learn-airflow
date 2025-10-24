# How Airflow discovers DAGs

# 1. DAGs folder location (configured in airflow.cfg)
# [core]
# dags_folder = /path/to/dags

# 2. Airflow scans for .py files in this folder
# It looks for files that contain DAG objects

# Example DAG that will be discovered:
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# This creates a DAG object - Airflow will find this
my_dag = DAG(
    'example_dag',
    default_args={
        'owner': 'data-team',
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    },
    description='Example DAG',
    schedule=timedelta(days=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['emmanuel'],
)

def my_task():
    print("Hello from Airflow!")

task1 = PythonOperator(
    task_id='hello_task',
    python_callable=my_task,
    dag=my_dag,
)

# 3. Discovery rules:

# ✅ DISCOVERED - DAG object at module level
dag_will_be_found = DAG('found_dag', start_date=datetime(2024, 1, 1))

# ❌ NOT DISCOVERED - DAG inside function
def create_dag():
    return DAG('hidden_dag', start_date=datetime(2024, 1, 1))

# ❌ NOT DISCOVERED - DAG inside if __name__ == '__main__'
if __name__ == '__main__':
    hidden_dag = DAG('main_dag', start_date=datetime(2024, 1, 1))

# ✅ DISCOVERED - Using globals() to make it module-level
def create_dynamic_dag():
    dag = DAG('dynamic_dag', start_date=datetime(2024, 1, 1))
    globals()[dag.dag_id] = dag  # Makes it discoverable
    return dag

dynamic_dag = create_dynamic_dag()

# 4. DAG factory pattern (common for multiple similar DAGs)
def create_dag_for_env(env_name):
    return DAG(
        f'process_{env_name}_data',
        start_date=datetime(2024, 1, 1),
        schedule='@daily',
    )

# These will all be discovered
prod_dag = create_dag_for_env('prod')
staging_dag = create_dag_for_env('staging')
dev_dag = create_dag_for_env('dev')

# 5. Configuration that affects discovery
# In airflow.cfg:

# [core]
# dags_folder = /opt/airflow/dags
# dag_file_processor_timeout = 50  # Timeout for parsing DAG files
# dagbag_import_timeout = 30      # Timeout for importing DAG files
# 
# [scheduler]
# dag_dir_list_interval = 300     # How often to scan for new files (seconds)
# min_file_process_interval = 30  # Min time between processing same file

# 6. Subdirectories and packages
# Airflow scans subdirectories too:
# dags/
#   ├── daily_jobs/
#   │   ├── __init__.py
#   │   └── etl_dag.py        # ✅ Will be discovered
#   ├── hourly_jobs/
#   │   └── api_sync.py       # ✅ Will be discovered
#   └── my_dag.py             # ✅ Will be discovered

# 7. Common issues and solutions

# Issue: DAG not showing up
# Check 1: Is it in the dags_folder?
# Check 2: Is there a DAG object at module level?
# Check 3: Any Python syntax errors? (Check airflow logs)
# Check 4: File permissions readable by airflow user?

# Issue: DAG appears broken
# Usually means Python import/execution error
# Check: airflow dags list-import-errors

# Issue: Changes not reflected
# Airflow caches DAG parsing - wait or restart scheduler

# 8. Useful commands for debugging
# airflow dags list                    # List all discovered DAGs
# airflow dags list-import-errors      # Show DAGs with import errors  
# airflow dags show my_dag             # Show DAG structure
# airflow dags test my_dag 2024-01-01  # Test DAG execution