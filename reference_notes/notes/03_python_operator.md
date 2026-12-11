## dags/03_calculations_dag.py
- In Airflow 3 `PythonOperator` is imported from the standard provider: `airflow.providers.standard.operators.python`
```python
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

start_date = datetime(2025, 10, 11)

default_args = {
    'owner': 'airflow',
    'start_date': start_date,
    'retries': 1,
    'retry_delay': timedelta(seconds=5)
}


def add(**kwargs):
    x = kwargs['x']
    y = kwargs['y']
    return x + y


def multiply(**kwargs):
    x = kwargs['x']
    y = kwargs['y']
    return x * y


with DAG('calculations', default_args=default_args, schedule='*/5 * * * *', catchup=False) as dag:

    t1 = PythonOperator(task_id='add', python_callable=add,
                        op_kwargs={'x': 20, 'y': 30})

    t2 = PythonOperator(task_id='multiply', python_callable=multiply,
                        op_kwargs={'x': 20, 'y': 5})
    t1 >> t2
```

## Run and see the results
- Unpause `calculations` in the UI.
- The return value of a python callable is pushed to XCom: click the `add` task, then the **XCom** tab. `return_value` is `50`, for `multiply` it is `100`.
