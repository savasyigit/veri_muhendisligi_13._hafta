## Start docker environment
- All the commands are run in the folder of `docker-compose.yaml` (the parent of this `notes` folder).
- First time setup is in [01_setup_airflow.md](../01_setup_airflow.md).
```commandline
docker compose up -d

docker compose ps --format "table {{.Name}}\t{{.Status}}"
```
- Output
```
NAME                                        STATUS
airflow3-big-data-airflow-apiserver-1       Up 2 minutes (healthy)
airflow3-big-data-airflow-dag-processor-1   Up 2 minutes (healthy)
airflow3-big-data-airflow-scheduler-1       Up 2 minutes (healthy)
airflow3-big-data-airflow-triggerer-1       Up 2 minutes (healthy)
airflow3-big-data-postgres-1                Up 2 minutes (healthy)
rustfs                                      Up 2 minutes
spark_client                                Up 2 minutes
```

## What is different from Airflow 2
| Airflow 2 | Airflow 3 |
|:---|:---|
| `airflow-webserver` container | `airflow-apiserver` (UI + REST API) |
| The scheduler parses the DAG files | A separate `airflow-dag-processor` parses the DAG files |
| `from airflow import DAG` | `from airflow.sdk import DAG` |
| `from airflow.operators.bash import BashOperator` | `from airflow.providers.standard.operators.bash import BashOperator` |
| `schedule_interval='@daily'` | `schedule='@daily'` |

## Explore files
- `docker-compose.yaml`: services, environment variables, volumes
- `dags/`: mounted to `/opt/airflow/dags` in the Airflow containers. A DAG file saved here is seen by Airflow, no copy is needed.
- `logs/`, `config/`, `plugins/`

## dags/01_my_dag.py
```python
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

start_date = datetime(2025, 10, 11)

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}

with DAG('my_dag', default_args=default_args, schedule='@daily', catchup=False) as dag:
    t0 = BashOperator(task_id='ls_data', bash_command='ls -l /tmp', retries=2, retry_delay=timedelta(seconds=15))

    t1 = BashOperator(task_id='download_data',
                      bash_command='curl -L -o /tmp/dirty_store_transactions.csv https://github.com/erkansirin78/datasets/raw/master/dirty_store_transactions.csv',
                      retries=2, retry_delay=timedelta(seconds=15))

    t2 = BashOperator(task_id='check_file_exists', bash_command='sha256sum /tmp/dirty_store_transactions.csv',
                      retries=2, retry_delay=timedelta(seconds=15))

    t0 >> t1 >> t2
```

## List dags
- The dag-processor looks for new files every 30 seconds (`AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL` in `docker-compose.yaml`).
```commandline
docker compose exec airflow-scheduler airflow dags list

dag_id | fileloc                        | owners  | is_paused | bundle_name | bundle_version
=======+================================+=========+===========+=============+===============
my_dag | /opt/airflow/dags/01_my_dag.py | airflow | True      | dags-folder | None
```
- If the DAG is not in the list there may be a syntax error in the file:
```commandline
docker compose exec airflow-scheduler airflow dags list-import-errors
```

## Airflow dag test
- Runs all the tasks of the DAG once in the terminal, without the scheduler.
```commandline
docker compose exec airflow-scheduler airflow dags test my_dag 2025-10-15
```
